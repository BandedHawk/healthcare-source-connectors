/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import com.sdh.healthcare.connector.core.failure.FailureStore;
import com.sdh.healthcare.connector.core.storage.SchemaChanges;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import javax.sql.DataSource;

/**
 * The failures of a closed period that changed after it closed, for its
 * amendments (docs/PIPELINE-ACCOUNTING.md §4.3, §13). Each stage with a
 * fail store reads its own failures' events and keeps those of each period
 * closed with exceptions in the shared control schema, as
 * {@code sdh_accounting_change}, with the failures it has open in the
 * period now, as {@code sdh_accounting_open}, in one transaction; the
 * landing node reads both at once, signs the changes into the period's
 * amendments and notes which amendment took each. Item IDs, failure
 * numbers and states only: no PHI.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccountingChanges
{
    /** How long a statement may run, in seconds. */
    private static final int TIMEOUT_SECONDS = 60;

    /**
     * A failure's change of state, or a gold record's delivery
     * (PIPELINE-ACCOUNTING.md §15): then the stage is
     * {@value PointCount#DELIVERED}, the item is {@link #deliveryKey} of
     * the record, the number 0 and the event the receipt's number.
     *
     * @param period   the period its item landed in
     * @param stage    the stage whose failure it is
     * @param itemId   the item
     * @param seq      the failure's number within the item
     * @param event    the event's number within the failure
     * @param at       when
     * @param from     the state before
     * @param to       the state after
     * @param recordId the gold record a delivery change is of; null for a
     *                 failure's
     */
    public record Change(String period, String stage, UUID itemId, long seq,
            int event, Instant at, String from, String to, String recordId)
    {

        /**
         * A failure's change of state.
         *
         * @param period the period its item landed in
         * @param stage  the stage whose failure it is
         * @param itemId the item
         * @param seq    the failure's number within the item
         * @param event  the event's number within the failure
         * @param at     when
         * @param from   the state before
         * @param to     the state after
         */
        public Change(String period, String stage, UUID itemId, long seq,
                int event, Instant at, String from, String to)
        {
            this(period, stage, itemId, seq, event, at, from, to, null);
        }

        /**
         * How the change moves the open failures: -1 if it closed one, +1
         * if it opened one (a decline reopened), else 0.
         *
         * @return the change
         */
        public int openDelta()
        {
            return (open(to) ? 1 : 0) - (open(from) ? 1 : 0);
        }

        /**
         * Whether a state is open.
         *
         * @param state the state's name
         * @return true for {@code FAILED} or {@code REVISION_PENDING}, and
         *         for a gold record rejected or not delivered
         */
        private static boolean open(String state)
        {
            if (AccountingReceipts.REJECTED.equals(state)
                    || AccountingReceipts.MISSING.equals(state))
            {
                return true;
            }
            try
            {
                return FailureStore.State.valueOf(state).open();
            }
            catch (IllegalArgumentException unknown)
            {
                return false;
            }
        }
    }

    /**
     * What a stage saw of a period: its failures' changes since the close,
     * and how many of its failures in the period are open now.
     *
     * @param changes the changes, oldest first
     * @param open    the failures open now
     */
    public record Seen(List<Change> changes, long open)
    {
    }

    /**
     * What the stages have reported of a period, read at once.
     *
     * @param pending the changes not yet in an amendment, oldest first
     * @param open    each stage's failures open in the period, as it last
     *                reported them
     */
    public record Snapshot(List<Change> pending, Map<String, Long> open)
    {
    }

    /** The database holding the shared schema. */
    private final DataSource dataSource;

    /**
     * The key a gold record's delivery changes are kept under, as their
     * item: a name-based UUID of the record's ID, so the record ID, a keyed
     * hash, stays the only thing that names it.
     *
     * @param recordId the gold record's ID
     * @return the key
     */
    public static UUID deliveryKey(String recordId)
    {
        return UUID.nameUUIDFromBytes(("delivered:" + recordId)
                .getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    /** The changes' table, with its schema. */
    private final String table;

    /** The open failures' table, with its schema. */
    private final String openTable;

    /**
     * Keeps the changes in a schema.
     *
     * @param dataSource the database
     * @param schema     the pipeline's shared control schema
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier
     */
    public AccountingChanges(DataSource dataSource, String schema)
    {
        AccountingCounts.table(schema);
        this.dataSource = dataSource;
        this.table = schema + ".sdh_accounting_change";
        this.openTable = schema + ".sdh_accounting_open";
    }

    /**
     * The tables' DDL, as the reference layout makes them.
     *
     * @param schema the shared control schema
     * @return the statements
     */
    public static List<String> ddl(String schema)
    {
        AccountingCounts.table(schema);
        return List.of("""
                CREATE TABLE IF NOT EXISTS %s.sdh_accounting_change (
                  period     text        NOT NULL,
                  stage      text        NOT NULL,
                  item_id    uuid        NOT NULL,
                  seq        bigint      NOT NULL,
                  event      integer     NOT NULL,
                  at         timestamptz NOT NULL,
                  from_state text        NOT NULL,
                  to_state   text        NOT NULL,
                  amendment  integer,
                  record_id  text,
                  PRIMARY KEY (period, stage, item_id, seq, event)
                )""".formatted(schema), """
                CREATE TABLE IF NOT EXISTS %s.sdh_accounting_open (
                  period     text        NOT NULL,
                  stage      text        NOT NULL,
                  open       bigint      NOT NULL,
                  checked_at timestamptz NOT NULL,
                  PRIMARY KEY (period, stage)
                )""".formatted(schema));
    }

    /**
     * What a table made before AC6 lacks (PIPELINE-ACCOUNTING.md §15).
     *
     * @param schema the shared control schema
     * @return the statements, each harmless where it was done before
     */
    public static List<String> upgrades(String schema)
    {
        AccountingCounts.table(schema);
        return List.of("ALTER TABLE " + schema + ".sdh_accounting_change"
                + " ADD COLUMN IF NOT EXISTS record_id text");
    }

    /**
     * Makes the table if it isn't there and this login may.
     *
     * @throws IllegalStateException if it is missing and can't be made
     */
    public void createIfMissing()
    {
        String schema = table.substring(0, table.indexOf('.'));
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement())
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            SchemaChanges.apply(statement,
                    "CREATE SCHEMA IF NOT EXISTS " + schema);
            for (String create : ddl(schema))
            {
                SchemaChanges.apply(statement, create);
            }
            for (String upgrade : upgrades(schema))
            {
                SchemaChanges.apply(statement, upgrade);
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't make the changes table ("
                    + failure.getSQLState() + ")", failure);
        }
    }

    /**
     * A stage's failure events, of items landed in a period, after a time:
     * read from its fail store's events.
     *
     * @param dataSource the stage's database
     * @param schema     the stage's registry schema, holding its fail store
     * @param stage      the stage, as its failures name it
     * @param span       the period
     * @param after      only events after this: the period's close
     * @return the events, oldest first, and the failures open now
     * @throws IllegalStateException if they can't be read
     */
    public static Seen since(DataSource dataSource, String schema,
            String stage, AccountingPeriod.Span span, Instant after)
    {
        UUID[] range = AccountingPeriod.idRange(span);
        String sql = "SELECT item_id, seq, event, at, from_state, to_state"
                + " FROM " + FailureStore.table(schema) + "_event"
                + " WHERE stage = ? AND item_id BETWEEN ? AND ? AND at > ?"
                + " ORDER BY at, item_id, seq, event";
        List<Change> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(TIMEOUT_SECONDS);
            select.setString(1, stage);
            select.setObject(2, range[0]);
            select.setObject(3, range[1]);
            select.setTimestamp(4, Timestamp.from(after));
            try (ResultSet rows = select.executeQuery())
            {
                while (rows.next())
                {
                    UUID itemId = rows.getObject(1, UUID.class);
                    // The range is by bytes; the period by the ID's time.
                    if (!span.contains(AccountingPeriod.landedAt(itemId)))
                    {
                        continue;
                    }
                    found.add(new Change(span.name(), stage, itemId,
                            rows.getLong(2), rows.getInt(3),
                            rows.getTimestamp(4).toInstant(),
                            rows.getString(5), rows.getString(6)));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't read the failures'"
                    + " events (" + failure.getSQLState() + ")", failure);
        }
        String count = "SELECT count(*) FROM " + FailureStore.table(schema)
                + " WHERE stage = ? AND item_id BETWEEN ? AND ? AND state IN "
                + FailureStore.State.OPEN_SQL;
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(count))
        {
            select.setQueryTimeout(TIMEOUT_SECONDS);
            select.setString(1, stage);
            select.setObject(2, range[0]);
            select.setObject(3, range[1]);
            try (ResultSet rows = select.executeQuery())
            {
                rows.next();
                return new Seen(found, rows.getLong(1));
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't count the open failures ("
                    + failure.getSQLState() + ")", failure);
        }
    }

    /**
     * Keeps what a stage saw of a period, in one transaction: its changes,
     * each once, and its failures open now, in place of the last.
     *
     * @param period the period
     * @param stage  the stage
     * @param seen   what it saw
     * @param at     when
     * @return how many changes were new
     * @throws IllegalStateException if it can't be kept
     */
    public int record(String period, String stage, Seen seen, Instant at)
    {
        String insert = "INSERT INTO " + table + " (period, stage, item_id,"
                + " seq, event, at, from_state, to_state, record_id) VALUES"
                + " (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING";
        String open = "INSERT INTO " + openTable + " (period, stage, open,"
                + " checked_at) VALUES (?, ?, ?, ?) ON CONFLICT (period, stage)"
                + " DO UPDATE SET open = EXCLUDED.open, checked_at ="
                + " EXCLUDED.checked_at";
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try
            {
                int added = 0;
                if (!seen.changes().isEmpty())
                {
                    try (PreparedStatement statement =
                            connection.prepareStatement(insert))
                    {
                        statement.setQueryTimeout(TIMEOUT_SECONDS);
                        for (Change change : seen.changes())
                        {
                            statement.setString(1, period);
                            statement.setString(2, stage);
                            statement.setObject(3, change.itemId());
                            statement.setLong(4, change.seq());
                            statement.setInt(5, change.event());
                            statement.setTimestamp(6,
                                    Timestamp.from(change.at()));
                            statement.setString(7, change.from());
                            statement.setString(8, change.to());
                            statement.setString(9, change.recordId());
                            statement.addBatch();
                        }
                        for (int count : statement.executeBatch())
                        {
                            added += Math.max(0, count);
                        }
                    }
                }
                try (PreparedStatement statement =
                        connection.prepareStatement(open))
                {
                    statement.setQueryTimeout(TIMEOUT_SECONDS);
                    statement.setString(1, period);
                    statement.setString(2, stage);
                    statement.setLong(3, seen.open());
                    statement.setTimestamp(4, Timestamp.from(at));
                    statement.executeUpdate();
                }
                connection.commit();
                return added;
            }
            catch (SQLException | RuntimeException failure)
            {
                connection.rollback();
                throw failure;
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't keep the changes ("
                    + failure.getSQLState() + ")", failure);
        }
    }

    /**
     * What the stages have reported of a period, read in one snapshot, so
     * that the open failures are those after the changes pending.
     *
     * @param period the period
     * @return the changes pending and each stage's open failures
     * @throws IllegalStateException if they can't be read
     */
    public Snapshot snapshot(String period)
    {
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            connection.setTransactionIsolation(
                    Connection.TRANSACTION_REPEATABLE_READ);
            try
            {
                List<Change> pending = pending(connection, period);
                Map<String, Long> open = new TreeMap<>();
                try (PreparedStatement select = connection.prepareStatement(
                        "SELECT stage, open FROM " + openTable
                                + " WHERE period = ?"))
                {
                    select.setQueryTimeout(TIMEOUT_SECONDS);
                    select.setString(1, period);
                    try (ResultSet rows = select.executeQuery())
                    {
                        while (rows.next())
                        {
                            open.put(rows.getString(1), rows.getLong(2));
                        }
                    }
                }
                connection.commit();
                return new Snapshot(pending, open);
            }
            catch (SQLException | RuntimeException failure)
            {
                connection.rollback();
                throw failure;
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't read the changes ("
                    + failure.getSQLState() + ")", failure);
        }
    }

    /**
     * A period's changes not yet in an amendment, oldest first.
     *
     * @param connection the connection, in its transaction
     * @param period     the period
     * @return them
     * @throws SQLException if they can't be read
     */
    private List<Change> pending(Connection connection, String period)
            throws SQLException
    {
        String sql = "SELECT stage, item_id, seq, event, at, from_state,"
                + " to_state, record_id FROM " + table + " WHERE period = ? AND"
                + " amendment IS NULL ORDER BY at, stage, item_id, seq, event";
        List<Change> found = new ArrayList<>();
        try (PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(TIMEOUT_SECONDS);
            select.setString(1, period);
            try (ResultSet rows = select.executeQuery())
            {
                while (rows.next())
                {
                    found.add(new Change(period, rows.getString(1),
                            rows.getObject(2, UUID.class), rows.getLong(3),
                            rows.getInt(4), rows.getTimestamp(5).toInstant(),
                            rows.getString(6), rows.getString(7),
                            rows.getString(8)));
                }
            }
        }
        return found;
    }

    /**
     * Notes the amendment that took changes.
     *
     * @param amendment the amendment's number
     * @param changes   the changes it took
     * @throws IllegalStateException if they can't be noted
     */
    public void markAmended(int amendment, List<Change> changes)
    {
        String sql = "UPDATE " + table + " SET amendment = ? WHERE period = ?"
                + " AND stage = ? AND item_id = ? AND seq = ? AND event = ?"
                + " AND amendment IS NULL";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement update = connection.prepareStatement(sql))
        {
            update.setQueryTimeout(TIMEOUT_SECONDS);
            for (Change change : changes)
            {
                update.setInt(1, amendment);
                update.setString(2, change.period());
                update.setString(3, change.stage());
                update.setObject(4, change.itemId());
                update.setLong(5, change.seq());
                update.setInt(6, change.event());
                update.addBatch();
            }
            update.executeBatch();
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't note the amendment ("
                    + failure.getSQLState() + ")", failure);
        }
    }
}
