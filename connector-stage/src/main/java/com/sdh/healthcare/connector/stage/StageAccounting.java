/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import com.sdh.healthcare.connector.core.accounting.PointCount;
import com.sdh.healthcare.connector.core.accounting.PointTally;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * A record stage's count of its point, D (docs/PIPELINE-ACCOUNTING.md §2,
 * §10.2), in records, from its own registry: {@code stage_item} (what each
 * item's total from the stage before says to expect, what the stage has
 * handled, and what its item-complete message passed on), the records of
 * items whose total hasn't come, and its fail store. Plain columns only, so
 * it needs no keys and reads no PHI. The convert and transform stages each
 * count their own.
 *
 * <p>An item whose total is final comes in as {@code <item>:<expected>}.
 * Once complete, it is passed on as {@code <item>:<passed>}, and every
 * expected record must have been handled; the rest of what it expected
 * failed, declined or superseded. Before then, its records are passed,
 * failed by their state, or in progress: the rest. An item that has records
 * but no total yet is a total to come. One whose total isn't final, because
 * the stage before holds it with open failures, is held: its records so far
 * are counted the same way, but its total isn't awaited, since that stage's
 * own count names the failures and the period closes with them as
 * exceptions.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class StageAccounting
{
    /** A schema name: a plain identifier, as it is put in the SQL. */
    private static final Pattern IDENTIFIER =
            Pattern.compile("[a-z_][a-z0-9_]{0,62}");

    /** How long the count may run, in seconds. */
    private static final int TIMEOUT_SECONDS = 600;

    /** The database. */
    private final DataSource dataSource;

    /** The stage's registry schema. */
    private final String schema;

    /** The stage's name, as its registry and fail store know it. */
    private final String stage;

    /** The time. */
    private final Clock clock;

    /** How long an item may be open before it is late. */
    private final Duration grace;

    /** How long before it is stuck. */
    private final Duration stuckAfter;

    /**
     * Counts a record stage.
     *
     * @param dataSource the stage's database
     * @param schema     its registry schema
     * @param stage      its name: {@code convert} or {@code transform}
     * @param clock      the time
     * @param grace      how long an item may be open before it is late
     * @param stuckAfter how long before it is stuck
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier
     */
    public StageAccounting(DataSource dataSource, String schema,
            String stage, Clock clock, Duration grace, Duration stuckAfter)
    {
        if (!IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException("Invalid schema name");
        }
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.schema = schema;
        this.stage = Objects.requireNonNull(stage, "stage");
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
                  SELECT item_id FROM %1$s.stage_item
                   WHERE stage = ? AND item_id BETWEEN ? AND ?
                  UNION
                  SELECT DISTINCT item_id FROM %1$s.stage_record
                   WHERE stage = ? AND item_id BETWEEN ? AND ?),
                fails AS (
                  SELECT item_id,
                         count(*) FILTER (WHERE state IN %2$s) AS open,
                         count(*) FILTER (WHERE state = 'DECLINED')
                             AS declined,
                         count(*) FILTER (WHERE state = 'SUPERSEDED')
                             AS superseded
                    FROM %3$s
                   WHERE stage = ? AND item_id BETWEEN ? AND ?
                   GROUP BY item_id)
                SELECT ids.item_id, i.expected,
                       COALESCE(i.upstream_open, false),
                       i.completed_at IS NOT NULL, i.passed,
                       COALESCE(i.done, 0), COALESCE(i.failed, 0),
                       COALESCE(f.open, 0), COALESCE(f.declined, 0),
                       COALESCE(f.superseded, 0)
                  FROM ids
                  LEFT JOIN %1$s.stage_item i
                    ON i.stage = ? AND i.item_id = ids.item_id
                  LEFT JOIN fails f ON f.item_id = ids.item_id
                """.formatted(schema, FailureStore.State.OPEN_SQL,
                        FailureStore.table(schema));
        PointTally tally = new PointTally(span.name(), stage,
                clock.instant(), grace, stuckAfter);
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            int column = 1;
            // The stage and ID range, for each of the three parts.
            for (int part = 0; part < 3; part++)
            {
                statement.setString(column++, stage);
                statement.setObject(column++, range[0]);
                statement.setObject(column++, range[1]);
            }
            statement.setString(column, stage);
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    tally.add(item(rows.getObject(1, UUID.class),
                            (Long) rows.getObject(2), rows.getBoolean(3),
                            rows.getBoolean(4), (Long) rows.getObject(5),
                            rows.getLong(6), rows.getLong(7),
                            new Fails(rows.getLong(8), rows.getLong(9),
                                    rows.getLong(10))));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't count the " + stage
                    + " stage (" + failure.getSQLState() + ")", failure);
        }
        return tally.count();
    }

    /**
     * An item's failures in the fail store, by state.
     *
     * @param open       open
     * @param declined   declined
     * @param superseded superseded
     */
    record Fails(long open, long declined, long superseded)
    {
    }

    /**
     * What one item is at the stage, in records.
     *
     * @param itemId       the item
     * @param expected     what its total says to expect; null if none yet
     * @param upstreamOpen whether that total isn't final: the stage before
     *                     has open failures of the item
     * @param completed    whether its item-complete message was sent
     * @param passed       the records that message passed on; null if
     *                     none, or sent before they were noted
     * @param done         the records handled here, failed ones included
     * @param failed       the records failed here
     * @param fails        its failures in the fail store
     * @return its units
     */
    static PointTally.Item item(UUID itemId, Long expected,
            boolean upstreamOpen, boolean completed, Long passed, long done,
            long failed, Fails fails)
    {
        if (expected == null)
        {
            return new PointTally.Item(itemId, null, null, 0, 0,
                    completed && passed != null
                            ? itemId + ":" + passed : null,
                    0, 0, 0, 0);
        }
        // Of a total that isn't final, what has come so far, which may be
        // more than it says: then a newer total is on its way, and awaited.
        boolean held = upstreamOpen && done <= expected;
        long units = upstreamOpen ? Math.max(expected, done) : expected;
        String in = upstreamOpen ? null : itemId + ":" + expected;
        if (!upstreamOpen && completed && passed != null)
        {
            long rest = expected - passed;
            long declined = Math.min(fails.declined(), Math.max(0, rest));
            // Every expected record handled, or the rows don't add up.
            long handled = done == expected ? rest : done - passed;
            return new PointTally.Item(itemId, expected, in, passed, 0,
                    itemId + ":" + passed, 0, declined, handled - declined,
                    0);
        }
        long sent = done - failed;
        long superseded = fails.superseded();
        long rest = units - sent - fails.open() - fails.declined()
                - superseded;
        if (rest < 0)
        {
            // A superseded failure whose correction passed is in sent too.
            long counted = Math.min(superseded, -rest);
            superseded -= counted;
            rest += counted;
        }
        // Still below zero, more ended than was expected: that doesn't add
        // up, so none is counted open and the item shows as unbalanced.
        return new PointTally.Item(itemId, units, in, sent, 0, null,
                fails.open(), fails.declined(), superseded,
                Math.max(0, rest), held);
    }
}
