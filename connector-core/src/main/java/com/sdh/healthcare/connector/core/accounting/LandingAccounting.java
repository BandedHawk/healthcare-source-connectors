/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import com.sdh.healthcare.connector.core.audit.AuditTables;
import com.sdh.healthcare.connector.core.landing.LandingTables;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;

/**
 * The landing node's count of its point, B (docs/PIPELINE-ACCOUNTING.md §2,
 * §10.2), in items, from its own stores: the ledger, the item IDs in
 * {@code landed_items} (never their content), its audit journal and its
 * purges. Item IDs, counts and event names only: no keys, no PHI.
 *
 * <p>An arrival of the period is:
 * <ul>
 * <li><b>passed on</b> once its ledger row is written, which is after its
 *     bytes are committed; the out digest holds its item ID, and whether
 *     the split stage heard of it is the link between the two. Its bytes
 *     must still be in {@code landed_items}, or have been purged by an
 *     operator's request; a ledger row with neither is unbalanced;</li>
 * <li><b>in progress</b> while its bytes are committed but its ledger row
 *     not yet written: recovery writes it, so one that stays shows as late,
 *     then stuck;</li>
 * <li><b>refused</b> if landing gave it up part way
 *     ({@code item.abandoned}: it left its source before it was read
 *     whole), or, with no item ID to name, if a push was refused or a
 *     table's rewrite passed over ({@link #REFUSALS}), counted by when
 *     that happened.</li>
 * </ul>
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class LandingAccounting
{
    /** The stage's name in the accounting. */
    public static final String STAGE = "landing";

    /**
     * The audit events of an arrival refused before it was given an item
     * ID: its producer was answered with the refusal, or the table's
     * change passed over is reported.
     */
    public static final List<String> REFUSALS = List.of("push.too_large",
            "push.broken", "push.unknown_replaces", "intake.table_rewrite");

    /** The audit event of an item landing gave up part way. */
    private static final String ABANDONED = "item.abandoned";

    /** How long the slices of a period read at a time are. */
    private static final Duration SLICE = Duration.ofHours(1);

    /**
     * How far from an item's ID time its bytes' commit may be, to prune
     * {@code landed_items}' daily partitions: a push is given its ID when
     * it starts, and a long upload or a recovery commits later.
     */
    private static final Duration COMMIT_MARGIN = Duration.ofDays(1);

    /** A schema name: a plain identifier, as it is put in the SQL. */
    private static final Pattern IDENTIFIER =
            Pattern.compile("[a-z_][a-z0-9_]{0,62}");

    /** How long a query may run, in seconds. */
    private static final int TIMEOUT_SECONDS = 600;

    /** The ledger table. */
    private final Table ledger;

    /** The {@code landed_items} table. */
    private final Table landedItems;

    /** The landing node's database. */
    private final DataSource dataSource;

    /** The landing node's schema, with its audit journal and purges. */
    private final String schema;

    /** The time. */
    private final Clock clock;

    /** How long an item may be open before it is late. */
    private final Duration grace;

    /** How long before it is stuck. */
    private final Duration stuckAfter;

    /**
     * Counts the landing node.
     *
     * @param ledger      the ledger table
     * @param landedItems the {@code landed_items} table
     * @param dataSource  the landing node's database
     * @param schema      its schema; null where its lease table names none,
     *                    so its tables are found on the search path, as
     *                    {@link AuditTables} finds them (the sandbox's
     *                    demo pipelines: a null here stopped every landing
     *                    count, found 2026-12-20)
     * @param clock       the time
     * @param grace       how long an item may be open before it is late
     * @param stuckAfter  how long before it is stuck
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier
     */
    public LandingAccounting(Table ledger, Table landedItems,
            DataSource dataSource, String schema, Clock clock,
            Duration grace, Duration stuckAfter)
    {
        if (schema != null && !IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException("Invalid schema name");
        }
        this.ledger = Objects.requireNonNull(ledger, "ledger");
        this.landedItems = Objects.requireNonNull(landedItems, "landedItems");
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.schema = schema;
        this.clock = Objects.requireNonNull(clock, "clock");
        this.grace = Objects.requireNonNull(grace, "grace");
        this.stuckAfter = Objects.requireNonNull(stuckAfter, "stuckAfter");
    }

    /**
     * Counts a period, an hour of it at a time.
     *
     * @param span the period
     * @return the count
     * @throws IllegalStateException if the stores can't be read
     */
    public PointCount count(AccountingPeriod.Span span)
    {
        return count(span, new HashMap<>());
    }

    /**
     * Counts a period, and the producer's point beside it, from the same
     * items (PIPELINE-ACCOUNTING.md §14).
     *
     * @param span     the period
     * @param producer counts the producer's point
     * @return landing's count, then the producer's
     * @throws IllegalStateException if the stores can't be read
     */
    public List<PointCount> countWithProducer(AccountingPeriod.Span span,
            ProducerAccounting producer)
    {
        Map<UUID, String> items = new HashMap<>();
        PointCount landing = count(span, items);
        return List.of(landing, producer.count(span, items));
    }

    /**
     * Counts a period, an hour of it at a time, noting each item's intake.
     *
     * @param span    the period
     * @param intakes takes each item counted, with its intake; null where
     *                it isn't known
     * @return the count
     * @throws IllegalStateException if the stores can't be read
     */
    private PointCount count(AccountingPeriod.Span span,
            Map<UUID, String> intakes)
    {
        Instant now = clock.instant();
        PointTally tally = new PointTally(span.name(), STAGE, now, grace,
                stuckAfter);
        UUID[] range = AccountingPeriod.idRange(span);
        Set<UUID> abandoned = auditedItems(span, now);
        Set<UUID> purged = purged(range);
        ledger.refresh();
        landedItems.refresh();
        for (Instant start = span.start(); start.isBefore(span.end());
                start = start.plus(SLICE))
        {
            Instant end = start.plus(SLICE).isBefore(span.end())
                    ? start.plus(SLICE) : span.end();
            AccountingPeriod.Span slice = new AccountingPeriod.Span(start,
                    end);
            UUID[] ids = AccountingPeriod.idRange(slice);
            Map<UUID, String> written = itemIds(ledger, ids, null);
            Map<UUID, String> committed = itemIds(landedItems, ids, slice);
            Set<UUID> all = new TreeSet<>(written.keySet());
            all.addAll(committed.keySet());
            abandoned.stream().filter(slice::containsItem).forEach(all::add);
            for (UUID itemId : all)
            {
                tally.add(item(itemId, written.containsKey(itemId),
                        committed.containsKey(itemId)
                                || purged.contains(itemId),
                        abandoned.contains(itemId)));
                intakes.put(itemId, written.getOrDefault(itemId,
                        committed.get(itemId)));
            }
        }
        tally.addRefused(refusals(span));
        return tally.count();
    }

    /**
     * What one arrival is at the landing node.
     *
     * @param itemId    the item
     * @param inLedger  whether its ledger row is written
     * @param hasBytes  whether its bytes are in {@code landed_items}, or
     *                  were purged by request
     * @param abandoned whether landing gave it up part way
     * @return its units
     */
    static PointTally.Item item(UUID itemId, boolean inLedger,
            boolean hasBytes, boolean abandoned)
    {
        String id = itemId.toString();
        if (inLedger)
        {
            // A ledger row whose bytes are gone with no purge: unbalanced.
            return new PointTally.Item(itemId, 1L, id, hasBytes ? 1 : 0, 0,
                    id, 0, 0, 0, 0);
        }
        if (abandoned)
        {
            return new PointTally.Item(itemId, 1L, id, 0, 1, null, 0, 0, 0,
                    0);
        }
        return new PointTally.Item(itemId, 1L, id, 0, 0, null, 0, 0, 0, 1);
    }

    /**
     * The item IDs of a slice in a table, reading the ID column only.
     *
     * @param table the table
     * @param ids   the slice's lowest and highest item IDs
     * @param slice the slice, to prune a table partitioned by when items
     *              were committed; null for a table that isn't
     * @return the IDs, each with its intake; null where the row has none
     */
    private static Map<UUID, String> itemIds(Table table, UUID[] ids,
            AccountingPeriod.Span slice)
    {
        // Bounds one beyond the range in their high half, whose top bit is
        // clear, so files are pruned alike whether Iceberg compares UUIDs
        // signed or unsigned; the rows are checked exactly below.
        Expression filter = Expressions.and(
                Expressions.greaterThan(LandingTables.ITEM_ID, new UUID(
                        ids[0].getMostSignificantBits() - 1, 0L)),
                Expressions.lessThan(LandingTables.ITEM_ID, new UUID(
                        ids[1].getMostSignificantBits() + 1, 0L)));
        if (slice != null)
        {
            filter = Expressions.and(filter,
                    Expressions.greaterThanOrEqual(LandingTables.LANDED_AT,
                            micros(slice.start().minus(COMMIT_MARGIN))),
                    Expressions.lessThan(LandingTables.LANDED_AT,
                            micros(slice.end().plus(COMMIT_MARGIN))));
        }
        Map<UUID, String> found = new HashMap<>();
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table)
                .select(LandingTables.ITEM_ID, LandingTables.INTAKE)
                .where(filter).build())
        {
            for (Record row : rows)
            {
                UUID itemId = (UUID) row.getField(LandingTables.ITEM_ID);
                // The filter prunes files; rows are checked here too.
                if (between(itemId, ids))
                {
                    String intake = (String) row.getField(
                            LandingTables.INTAKE);
                    if (intake != null || !found.containsKey(itemId))
                    {
                        found.put(itemId, intake);
                    }
                }
            }
        }
        catch (IOException failure)
        {
            throw new UncheckedIOException(failure);
        }
        return found;
    }

    /**
     * Whether an item ID is in a range, compared as Postgres and the
     * ranges do, byte by byte.
     *
     * @param itemId the ID
     * @param ids    the lowest and highest
     * @return true if it is within them
     */
    private static boolean between(UUID itemId, UUID[] ids)
    {
        return compare(itemId, ids[0]) >= 0 && compare(itemId, ids[1]) <= 0;
    }

    /**
     * Compares two UUIDs byte by byte.
     *
     * @param left  one
     * @param right the other
     * @return below, at or above zero as the first sorts before, with or
     *         after the second
     */
    private static int compare(UUID left, UUID right)
    {
        int high = Long.compareUnsigned(left.getMostSignificantBits(),
                right.getMostSignificantBits());
        return high != 0 ? high : Long.compareUnsigned(
                left.getLeastSignificantBits(),
                right.getLeastSignificantBits());
    }

    /**
     * An instant as Iceberg's timestamp literal, in microseconds.
     *
     * @param instant the instant
     * @return its microseconds since the epoch
     */
    private static long micros(Instant instant)
    {
        OffsetDateTime at = instant.atOffset(ZoneOffset.UTC);
        return at.toEpochSecond() * 1_000_000L + at.getNano() / 1_000;
    }

    /**
     * The items of a period landing gave up, from its audit journal: each
     * was audited after its ID was given, so from the period's start until
     * now.
     *
     * @param span the period
     * @param now  the time
     * @return their IDs
     * @throws IllegalStateException if the journal can't be read
     */
    private Set<UUID> auditedItems(AccountingPeriod.Span span, Instant now)
    {
        String sql = "SELECT attributes::jsonb ->> 'sdh.item_id' FROM "
                + new AuditTables(schema).events()
                + " WHERE name = ? AND at >= ? AND at <= ?";
        Set<UUID> found = new HashSet<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setString(1, ABANDONED);
            statement.setTimestamp(2, Timestamp.from(span.start()));
            statement.setTimestamp(3, Timestamp.from(now));
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    String itemId = rows.getString(1);
                    if (itemId != null)
                    {
                        UUID parsed = UUID.fromString(itemId);
                        if (parsed.version() == 7 && span.containsItem(parsed))
                        {
                            found.add(parsed);
                        }
                    }
                }
            }
        }
        catch (SQLException failure)
        {
            throw unreadable("audit journal", failure);
        }
        return found;
    }

    /**
     * The arrivals of a period refused before they were given an item ID,
     * from the audit journal, by when they were refused.
     *
     * @param span the period
     * @return how many
     * @throws IllegalStateException if the journal can't be read
     */
    private long refusals(AccountingPeriod.Span span)
    {
        String sql = "SELECT count(*) FROM "
                + new AuditTables(schema).events()
                + " WHERE name = ANY (?) AND at >= ? AND at < ?";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setArray(1, connection.createArrayOf("text",
                    REFUSALS.toArray()));
            statement.setTimestamp(2, Timestamp.from(span.start()));
            statement.setTimestamp(3, Timestamp.from(span.end()));
            try (ResultSet rows = statement.executeQuery())
            {
                rows.next();
                return rows.getLong(1);
            }
        }
        catch (SQLException failure)
        {
            throw unreadable("audit journal", failure);
        }
    }

    /**
     * The items of a period whose bytes an operator's request purged; none
     * if no purge was ever asked for here.
     *
     * @param range the period's lowest and highest item IDs
     * @return their IDs
     * @throws IllegalStateException if the purges can't be read
     */
    private Set<UUID> purged(UUID[] range)
    {
        String table = schema == null ? "sdh_control_purges"
                : schema + ".sdh_control_purges";
        Set<UUID> found = new HashSet<>();
        try (Connection connection = dataSource.getConnection())
        {
            try (PreparedStatement exists = connection.prepareStatement(
                    "SELECT to_regclass(?) IS NOT NULL"))
            {
                exists.setString(1, table);
                try (ResultSet rows = exists.executeQuery())
                {
                    rows.next();
                    if (!rows.getBoolean(1))
                    {
                        return found;
                    }
                }
            }
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT item_id FROM " + table + " WHERE state = 'DONE'"
                            + " AND item_id BETWEEN ? AND ?"))
            {
                statement.setQueryTimeout(TIMEOUT_SECONDS);
                statement.setObject(1, range[0]);
                statement.setObject(2, range[1]);
                try (ResultSet rows = statement.executeQuery())
                {
                    while (rows.next())
                    {
                        found.add(rows.getObject(1, UUID.class));
                    }
                }
            }
        }
        catch (SQLException failure)
        {
            throw unreadable("purges", failure);
        }
        return found;
    }

    /**
     * The failure for a store that can't be read.
     *
     * @param what    the store
     * @param failure what went wrong
     * @return the exception to throw
     */
    private static IllegalStateException unreadable(String what,
            SQLException failure)
    {
        return new IllegalStateException("Can't count the landing node: its "
                + what + " can't be read (" + failure.getSQLState() + ")",
                failure);
    }
}
