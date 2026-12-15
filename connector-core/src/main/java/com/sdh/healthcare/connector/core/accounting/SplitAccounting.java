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
import java.time.Clock;
import java.time.Duration;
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
                    tally.add(item(rows.getObject(1, UUID.class),
                            rows.getString(2), rows.getBoolean(3),
                            (Long) rows.getObject(4), rows.getLong(5),
                            rows.getLong(6)));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't count the split stage ("
                    + failure.getSQLState() + ")", failure);
        }
        return tally.count();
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
