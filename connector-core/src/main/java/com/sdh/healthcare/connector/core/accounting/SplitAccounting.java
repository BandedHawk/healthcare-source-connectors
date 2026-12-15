/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import com.sdh.healthcare.connector.core.failure.FailureStore;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * The split stage's count of its point, C (docs/PIPELINE-ACCOUNTING.md §2,
 * §10.2), in items, from its own schema: {@code split_landed} (each item
 * landing announced), {@code split_item} (each item's state, and what its
 * final {@code item.split} passed on) and its fail store. Plain columns
 * only, so it needs no keys and reads no PHI.
 *
 * <p>An item of the period is:
 * <ul>
 * <li><b>passed on</b> once a final {@code item.split} was sent for it,
 *     as {@code <item>:<records passed on>} in the out digest;</li>
 * <li><b>superseded</b> if an operator closed it to be landed again
 *     ({@code CLOSED}): the new landing is an item of its own;</li>
 * <li><b>failed and open</b> if it has an open failure, or it failed or
 *     was abandoned whole without one being declined;</li>
 * <li><b>open</b> otherwise: not yet split, splitting, held, or its end
 *     still to be sent, sorted by age into in progress, late and
 *     stuck.</li>
 * </ul>
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class SplitAccounting
{
    /** The stage's name in the accounting. */
    public static final String STAGE = "split";

    /** A schema name: a plain identifier, as it is put in the SQL. */
    private static final Pattern IDENTIFIER =
            Pattern.compile("[a-z_][a-z0-9_]{0,62}");

    /** How long the count may run, in seconds. */
    private static final int TIMEOUT_SECONDS = 600;

    /** The database. */
    private final DataSource dataSource;

    /** The split stage's schema. */
    private final String schema;

    /** The fail store's name for the split stage. */
    private final String failStage;

    /** The time. */
    private final Clock clock;

    /** How long an item may be open before it is late. */
    private final Duration grace;

    /** How long before it is stuck. */
    private final Duration stuckAfter;

    /**
     * The shared control schema holding the documents producers declared
     * (PIPELINE-ACCOUNTING.md §14); null to check none.
     */
    private final String declaredSchema;

    /**
     * Counts the split stage.
     *
     * @param dataSource the split stage's database
     * @param schema     its schema
     * @param failStage  the fail store's name for the stage
     * @param clock      the time
     * @param grace      how long an item may be open before it is late
     * @param stuckAfter how long before it is stuck
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier
     */
    public SplitAccounting(DataSource dataSource, String schema,
            String failStage, Clock clock,
            Duration grace, Duration stuckAfter)
    {
        this(dataSource, schema, failStage, clock, grace, stuckAfter, null);
    }

    /**
     * Counts the split stage, checking each item's documents against those
     * its producer declared (PIPELINE-ACCOUNTING.md §14).
     *
     * @param dataSource     the split stage's database
     * @param schema         its schema
     * @param failStage      the fail store's name for the stage
     * @param clock          the time
     * @param grace          how long an item may be open before it is late
     * @param stuckAfter     how long before it is stuck
     * @param declaredSchema the shared control schema, where the landing
     *                       node keeps what producers declared; null to
     *                       check nothing
     * @throws IllegalArgumentException if a schema isn't a plain
     *                                  identifier
     */
    public SplitAccounting(DataSource dataSource, String schema,
            String failStage, Clock clock, Duration grace,
            Duration stuckAfter, String declaredSchema)
    {
        if (declaredSchema != null
                && !IDENTIFIER.matcher(declaredSchema).matches())
        {
            throw new IllegalArgumentException("Invalid schema name");
        }
        this.declaredSchema = declaredSchema;
        if (!IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException("Invalid schema name");
        }
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.schema = schema;
        this.failStage = Objects.requireNonNull(failStage, "failStage");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.grace = Objects.requireNonNull(grace, "grace");
        this.stuckAfter = Objects.requireNonNull(stuckAfter, "stuckAfter");
    }

    /**
     * Counts a period.
     *
     * @param span the period
     * @return the count
     * @throws IllegalStateException if the rows can't be read
     */
    public PointCount count(AccountingPeriod.Span span)
    {
        UUID[] range = AccountingPeriod.idRange(span);
        String sql = """
                WITH ids AS (
                  SELECT item_id FROM %1$s.split_landed
                   WHERE item_id BETWEEN ? AND ?
                  UNION
                  SELECT item_id FROM %1$s.split_item
                   WHERE item_id BETWEEN ? AND ?),
                fails AS (
                  SELECT item_id,
                         count(*) FILTER (WHERE state IN %2$s) AS open,
                         count(*) FILTER (WHERE state = 'DECLINED')
                             AS declined
                    FROM %3$s
                   WHERE stage = ? AND item_id BETWEEN ? AND ?
                   GROUP BY item_id)
                SELECT ids.item_id, s.state, s.completed, s.passed,
                       COALESCE(f.open, 0), COALESCE(f.declined, 0)
                  FROM ids
                  LEFT JOIN %1$s.split_item s USING (item_id)
                  LEFT JOIN fails f USING (item_id)
                """.formatted(schema, FailureStore.State.OPEN_SQL,
                        FailureStore.table(schema));
        PointTally tally = new PointTally(span.name(), STAGE,
                clock.instant(), grace, stuckAfter);
        Map<UUID, Long> declared = declared(range);
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setObject(1, range[0]);
            statement.setObject(2, range[1]);
            statement.setObject(3, range[0]);
            statement.setObject(4, range[1]);
            statement.setString(5, failStage);
            statement.setObject(6, range[0]);
            statement.setObject(7, range[1]);
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    UUID itemId = rows.getObject(1, UUID.class);
                    boolean completed = rows.getBoolean(3);
                    Long passed = (Long) rows.getObject(4);
                    tally.add(item(itemId, rows.getString(2), completed,
                            passed, rows.getLong(5), rows.getLong(6)));
                    Long documents = declared.get(itemId);
                    if (completed && passed != null && documents != null
                            && documents.longValue() != passed.longValue())
                    {
                        tally.addMismatched(1);
                    }
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't count the split stage ("
                    + failure.getSQLState() + ")", failure);
        }
        tally.addMismatched(batchesUnlike(span));
        return tally.count();
    }

    /**
     * The push batches closed in the period whose producer declared their
     * documents only on the close, and whose items, all split, hold
     * another number (PIPELINE-ACCOUNTING.md §14).
     *
     * @param span the period
     * @return how many
     * @throws IllegalStateException if they can't be read
     */
    private long batchesUnlike(AccountingPeriod.Span span)
    {
        if (declaredSchema == null)
        {
            return 0;
        }
        String sql = """
                SELECT count(*) FROM (
                  SELECT b.documents,
                         count(u.unit) AS units,
                         count(s.item_id) FILTER (WHERE s.completed
                             AND s.passed IS NOT NULL) AS split,
                         COALESCE(sum(s.passed) FILTER (WHERE s.completed),
                             0) AS found
                    FROM %1$s.sdh_accounting_batch b
                    JOIN %1$s.sdh_accounting_declared u
                      USING (intake, batch)
                    LEFT JOIN %2$s.split_item s ON s.item_id = u.item_id
                   WHERE b.form = 'PUSH' AND b.documents IS NOT NULL
                     AND b.closed_at >= ? AND b.closed_at < ?
                   GROUP BY b.intake, b.batch, b.documents
                  HAVING count(u.documents) = 0) batches
                 WHERE units = split AND units > 0 AND found <> documents
                """.formatted(declaredSchema, schema);
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setTimestamp(1, Timestamp.from(span.start()));
            statement.setTimestamp(2, Timestamp.from(span.end()));
            try (ResultSet rows = statement.executeQuery())
            {
                rows.next();
                return rows.getLong(1);
            }
        }
        catch (SQLException failure)
        {
            if ("42P01".equals(failure.getSQLState()))
            {
                return 0;
            }
            throw new IllegalStateException("Can't read the batches"
                    + " declared (" + failure.getSQLState() + ")", failure);
        }
    }

    /**
     * The documents producers declared for the period's items, as the
     * landing node keeps them; none if it keeps none yet.
     *
     * @param range the period's item IDs
     * @return the documents declared, by item
     * @throws IllegalStateException if they can't be read
     */
    private Map<UUID, Long> declared(UUID[] range)
    {
        Map<UUID, Long> found = new HashMap<>();
        if (declaredSchema == null)
        {
            return found;
        }
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT item_id, documents FROM " + declaredSchema
                                + ".sdh_accounting_declared WHERE item_id"
                                + " BETWEEN ? AND ? AND documents IS NOT"
                                + " NULL"))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setObject(1, range[0]);
            statement.setObject(2, range[1]);
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    found.put(rows.getObject(1, UUID.class), rows.getLong(2));
                }
            }
        }
        catch (SQLException failure)
        {
            if ("42P01".equals(failure.getSQLState()))
            {
                // No table yet: the landing node has kept no declaration.
                return found;
            }
            throw new IllegalStateException("Can't read the documents"
                    + " declared (" + failure.getSQLState() + ")", failure);
        }
        return found;
    }

    /**
     * What one item is at the split stage.
     *
     * @param itemId    the item
     * @param state     its checkpoint's state; null if not yet started
     * @param completed whether its last end sent was a final
     *                  {@code item.split}
     * @param passed    the records that end passed on; null if none
     * @param open      its open failures
     * @param declined  its declined failures
     * @return its units
     */
    static PointTally.Item item(UUID itemId, String state,
            boolean completed, Long passed, long open, long declined)
    {
        String id = itemId.toString();
        if (completed && passed != null)
        {
            return new PointTally.Item(itemId, 1L, id, 1, 0,
                    id + ":" + passed, 0, 0, 0, 0);
        }
        if ("CLOSED".equals(state))
        {
            return new PointTally.Item(itemId, 1L, id, 0, 0, null, 0, 0, 1,
                    0);
        }
        boolean failedWhole = "FAILED".equals(state)
                || "ABANDONED".equals(state);
        if (open > 0 || (failedWhole && declined == 0))
        {
            return new PointTally.Item(itemId, 1L, id, 0, 0, null, 1, 0, 0,
                    0);
        }
        return new PointTally.Item(itemId, 1L, id, 0, 0, null, 0, 0, 0, 1);
    }
}
