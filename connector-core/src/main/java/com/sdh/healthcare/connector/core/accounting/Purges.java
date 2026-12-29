/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;

/**
 * The item purges operators asked for at a stage, as its accounting needs
 * them (docs/PIPELINE-ACCOUNTING.md §10.2): what a purge took out of a
 * table is purged, not lost. Read from the stage's {@code
 * sdh_control_purges}, whose states connector-stage's {@code PurgeRequests}
 * writes in lower case. Item IDs, states and times only: no PHI.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class Purges
{
    /**
     * Where an item's purges stand.
     *
     * @param doneAt when the last one done was done; null if none is
     * @param active whether one is asked for or under way
     */
    public record Purge(Instant doneAt, boolean active)
    {
        /**
         * Whether a purge done took a row out.
         *
         * @param storedAt when the row was stored; null if it isn't known
         * @return true if it was stored before the last purge was done; one
         *         stored since, as by a reprocess, wasn't in it
         */
        public boolean took(Instant storedAt)
        {
            return doneAt != null
                    && (storedAt == null || !storedAt.isAfter(doneAt));
        }
    }

    /** Not made: its method is static. */
    private Purges()
    {
    }

    /**
     * The purges of the items in a range that are done or to finish; none
     * if no purge was ever asked for at the stage. A purge given up isn't
     * among them: what it took out stays unexplained until the purge is
     * asked for again and done.
     *
     * @param dataSource     the stage's database
     * @param schema         the stage's schema; null for the search path's
     * @param range          the lowest and highest item IDs
     * @param timeoutSeconds how long the query may run
     * @return the purges, by item
     * @throws SQLException if they can't be read
     */
    public static Map<UUID, Purge> of(DataSource dataSource, String schema,
            UUID[] range, int timeoutSeconds) throws SQLException
    {
        String table = schema == null ? "sdh_control_purges"
                : schema + ".sdh_control_purges";
        Map<UUID, Purge> found = new HashMap<>();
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
                    "SELECT item_id, max(updated_at) FILTER (WHERE state ="
                            + " 'done'), bool_or(state <> 'done') FROM "
                            + table + " WHERE state IN ('requested',"
                            + " 'running', 'done')"
                            + " AND item_id BETWEEN ? AND ?"
                            + " GROUP BY item_id"))
            {
                statement.setQueryTimeout(timeoutSeconds);
                statement.setObject(1, range[0]);
                statement.setObject(2, range[1]);
                try (ResultSet rows = statement.executeQuery())
                {
                    while (rows.next())
                    {
                        Timestamp done = rows.getTimestamp(2);
                        found.put(rows.getObject(1, UUID.class),
                                new Purge(done == null ? null
                                        : done.toInstant(),
                                        rows.getBoolean(3)));
                    }
                }
            }
        }
        return found;
    }
}
