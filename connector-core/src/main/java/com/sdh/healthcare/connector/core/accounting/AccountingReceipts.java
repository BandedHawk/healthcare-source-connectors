/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import com.sdh.healthcare.connector.core.storage.SchemaChanges;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * The buyer's delivery receipts, for point F (docs/PIPELINE-ACCOUNTING.md
 * §6, §15): what the buyer's loader reports its FHIR server did with each
 * of gold's records, by the record's ID. The transform stage takes them
 * through its control API and keeps them in the pipeline's shared control
 * schema, in {@code sdh_accounting_receipt}, one row a change of a
 * record's outcome; it counts point F from them beside gold.
 *
 * <p>No PHI: a record is named by its ID, a keyed hash, and an outcome by
 * accepted or rejected and the server's HTTP status, never its message.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccountingReceipts
{
    /** A record accepted by the buyer's server. */
    public static final String ACCEPTED = "ACCEPTED";

    /** A record rejected by the buyer's server. */
    public static final String REJECTED = "REJECTED";

    /**
     * A record not reported where receipts were sent, once the wait is
     * over: not delivered, an exception.
     */
    public static final String MISSING = "MISSING";

    /** A record not reported where no receipt is asked for. */
    public static final String NOT_REPORTED = "NOT_REPORTED";

    /** The most receipts a request may report. */
    public static final int MAX_RECEIPTS = 10_000;

    /** A record's ID: a token, as gold's record IDs are. */
    public static final Pattern RECORD_ID =
            Pattern.compile("[A-Za-z0-9._:/+=-]{1,200}");

    /** How many record IDs a query looks up at once. */
    private static final int LOOKUP = 10_000;

    /** How long a statement may run, in seconds. */
    private static final int TIMEOUT_SECONDS = 120;

    /**
     * A record's outcome, as a loader reports it.
     *
     * @param recordId the gold record's ID
     * @param accepted whether the buyer's server accepted it
     * @param status   the server's HTTP status, 100 to 599
     */
    public record Receipt(String recordId, boolean accepted, int status)
    {

        /**
         * Checks the receipt.
         *
         * @throws IllegalArgumentException if the record ID or status
         *                                  isn't one
         */
        public Receipt
        {
            if (recordId == null || !RECORD_ID.matcher(recordId).matches())
            {
                throw new IllegalArgumentException("A record ID is 1 to 200"
                        + " letters, digits or . _ : / + = -");
            }
            if (status < 100 || status > 599)
            {
                throw new IllegalArgumentException("A status is an HTTP"
                        + " status, 100 to 599");
            }
        }

        /**
         * The outcome's name, as kept.
         *
         * @return {@value #ACCEPTED} or {@value #REJECTED}
         */
        public String outcome()
        {
            return accepted ? ACCEPTED : REJECTED;
        }
    }

    /**
     * A change of a record's outcome, as kept.
     *
     * @param recordId the record
     * @param number   the change's number for the record, from 1
     * @param outcome  the outcome after
     * @param status   the server's status
     * @param at       when it was reported
     * @param previous the outcome before; null for the first
     */
    public record Entry(String recordId, int number, String outcome,
            int status, Instant at, String previous)
    {
    }

    /**
     * What a request's receipts did.
     *
     * @param changed   the records whose outcome is new or changed
     * @param unchanged the records reported as they were
     */
    public record Taken(int changed, int unchanged)
    {
    }

    /** The database holding the shared schema. */
    private final DataSource dataSource;

    /** The shared schema. */
    private final String schema;

    /** The receipts' table, with its schema. */
    private final String table;

    /**
     * Keeps the receipts in a schema.
     *
     * @param dataSource the database
     * @param schema     the pipeline's shared control schema
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier
     */
    public AccountingReceipts(DataSource dataSource, String schema)
    {
        AccountingCounts.table(schema);
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.schema = schema;
        this.table = schema + ".sdh_accounting_receipt";
    }

    /**
     * The statements that make the table, as
     * deploy/reference/postgres-layout.sql also does.
     *
     * @param schema the shared control schema
     * @return the statements
     */
    public static List<String> ddl(String schema)
    {
        AccountingCounts.table(schema);
        return List.of("""
                CREATE TABLE IF NOT EXISTS %s.sdh_accounting_receipt (
                  period    text        NOT NULL,
                  record_id text        NOT NULL,
                  n         integer     NOT NULL,
                  outcome   text        NOT NULL,
                  status    integer     NOT NULL,
                  at        timestamptz NOT NULL,
                  PRIMARY KEY (period, record_id, n)
                )""".formatted(schema),
                "CREATE INDEX IF NOT EXISTS sdh_accounting_receipt_at ON "
                        + schema + ".sdh_accounting_receipt (period, at)");
    }

    /**
     * Makes the table if it isn't there and this login may.
     *
     * @throws IllegalStateException if it is missing and can't be made
     */
    public void createIfMissing()
    {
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
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't make the receipts table ("
                    + failure.getSQLState() + ")", failure);
        }
    }

    /**
     * Keeps a request's receipts, in one transaction: a record reported as
     * it was is left alone, so a loader may send a receipt again.
     *
     * @param period   the period the records are of
     * @param receipts the receipts; a record reported twice keeps the last
     * @param at       when
     * @return what was kept
     * @throws IllegalArgumentException if there are more than
     *                                  {@value #MAX_RECEIPTS}
     * @throws IllegalStateException    if they can't be kept, as when
     *                                  another request reports a record at
     *                                  once: send it again
     */
    public Taken take(String period, List<Receipt> receipts, Instant at)
    {
        if (receipts.size() > MAX_RECEIPTS)
        {
            throw new IllegalArgumentException("At most " + MAX_RECEIPTS
                    + " receipts a request");
        }
        Map<String, Receipt> last = new LinkedHashMap<>();
        for (Receipt receipt : receipts)
        {
            last.put(receipt.recordId(), receipt);
        }
        String insert = "INSERT INTO " + table + " (period, record_id, n,"
                + " outcome, status, at) VALUES (?, ?, ?, ?, ?, ?)";
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try
            {
                Map<String, Entry> latest = latest(connection, period,
                        last.keySet());
                int changed = 0;
                try (PreparedStatement statement =
                        connection.prepareStatement(insert))
                {
                    statement.setQueryTimeout(TIMEOUT_SECONDS);
                    for (Receipt receipt : last.values())
                    {
                        Entry before = latest.get(receipt.recordId());
                        if (before != null
                                && before.outcome().equals(receipt.outcome())
                                && before.status() == receipt.status())
                        {
                            continue;
                        }
                        statement.setString(1, period);
                        statement.setString(2, receipt.recordId());
                        statement.setInt(3, before == null ? 1
                                : before.number() + 1);
                        statement.setString(4, receipt.outcome());
                        statement.setInt(5, receipt.status());
                        statement.setTimestamp(6, Timestamp.from(at));
                        statement.addBatch();
                        changed++;
                    }
                    statement.executeBatch();
                }
                connection.commit();
                return new Taken(changed, last.size() - changed);
            }
            catch (SQLException | RuntimeException failure)
            {
                connection.rollback();
                throw failure;
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't keep the receipts ("
                    + failure.getSQLState() + ")", failure);
        }
    }

    /**
     * Whether any receipt was reported for a period.
     *
     * @param period the period
     * @return true if one was
     * @throws IllegalStateException if they can't be read
     */
    public boolean any(String period)
    {
        return number("SELECT EXISTS (SELECT 1 FROM " + table
                + " WHERE period = ?)", period) > 0;
    }

    /**
     * How many records were reported for a period.
     *
     * @param period the period
     * @return the records, each once
     * @throws IllegalStateException if they can't be read
     */
    public long reported(String period)
    {
        return number("SELECT count(DISTINCT record_id) FROM " + table
                + " WHERE period = ?", period);
    }

    /**
     * The latest outcome of each of some records of a period.
     *
     * @param period    the period
     * @param recordIds the records
     * @return the outcomes of those reported, by record
     * @throws IllegalStateException if they can't be read
     */
    public Map<String, String> outcomes(String period,
            Collection<String> recordIds)
    {
        try (Connection connection = dataSource.getConnection())
        {
            Map<String, String> found = new HashMap<>();
            latest(connection, period, recordIds).forEach((id, entry) ->
                    found.put(id, entry.outcome()));
            return found;
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't read the receipts ("
                    + failure.getSQLState() + ")", failure);
        }
    }

    /**
     * The changes reported for a period after a time, oldest first, each
     * with the outcome before it.
     *
     * @param period the period
     * @param after  only after this
     * @return the changes
     * @throws IllegalStateException if they can't be read
     */
    public List<Entry> since(String period, Instant after)
    {
        String sql = "SELECT r.record_id, r.n, r.outcome, r.status, r.at,"
                + " p.outcome FROM " + table + " r LEFT JOIN " + table
                + " p ON p.period = r.period AND p.record_id = r.record_id"
                + " AND p.n = r.n - 1 WHERE r.period = ? AND r.at > ?"
                + " ORDER BY r.at, r.record_id, r.n";
        List<Entry> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(TIMEOUT_SECONDS);
            select.setString(1, period);
            select.setTimestamp(2, Timestamp.from(after));
            try (ResultSet rows = select.executeQuery())
            {
                while (rows.next())
                {
                    found.add(new Entry(rows.getString(1), rows.getInt(2),
                            rows.getString(3), rows.getInt(4),
                            rows.getTimestamp(5).toInstant(),
                            rows.getString(6)));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't read the receipts ("
                    + failure.getSQLState() + ")", failure);
        }
        return found;
    }

    /**
     * The closed periods with receipts taken after their close that the
     * transform stage hasn't checked since (§15): their amendments wait on
     * it. A period's last check is its delivered row in
     * {@code sdh_accounting_open}.
     *
     * @return each period's name and close, oldest first
     * @throws IllegalStateException if they can't be read
     */
    public Map<String, Instant> closedWithNewReceipts()
    {
        String sql = "SELECT p.period, p.closed_at FROM " + schema
                + ".sdh_accounting_period p WHERE p.closed_at IS NOT NULL"
                + " AND EXISTS (SELECT 1 FROM " + table + " r WHERE"
                + " r.period = p.period AND r.at > p.closed_at AND r.at >="
                + " COALESCE((SELECT o.checked_at FROM " + schema
                + ".sdh_accounting_open o WHERE o.period = p.period AND"
                + " o.stage = '" + PointCount.DELIVERED + "'), p.closed_at))"
                + " ORDER BY p.period";
        Map<String, Instant> found = new LinkedHashMap<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(TIMEOUT_SECONDS);
            try (ResultSet rows = select.executeQuery())
            {
                while (rows.next())
                {
                    found.put(rows.getString(1),
                            rows.getTimestamp(2).toInstant());
                }
            }
        }
        catch (SQLException failure)
        {
            if ("42P01".equals(failure.getSQLState()))
            {
                // A table not made yet: nothing closed, or no receipt.
                return found;
            }
            throw new IllegalStateException("Can't read the receipts ("
                    + failure.getSQLState() + ")", failure);
        }
        return found;
    }

    /**
     * The latest change of each of some records of a period.
     *
     * @param connection the connection
     * @param period     the period
     * @param recordIds  the records
     * @return the changes of those reported, by record
     * @throws SQLException if they can't be read
     */
    private Map<String, Entry> latest(Connection connection, String period,
            Collection<String> recordIds) throws SQLException
    {
        String sql = "SELECT DISTINCT ON (record_id) record_id, n, outcome,"
                + " status, at FROM " + table + " WHERE period = ? AND"
                + " record_id = ANY (?) ORDER BY record_id, n DESC";
        Map<String, Entry> found = new HashMap<>();
        List<String> all = new ArrayList<>(recordIds);
        for (int from = 0; from < all.size(); from += LOOKUP)
        {
            List<String> part = all.subList(from,
                    Math.min(all.size(), from + LOOKUP));
            try (PreparedStatement select = connection.prepareStatement(sql))
            {
                select.setQueryTimeout(TIMEOUT_SECONDS);
                select.setString(1, period);
                Array ids = connection.createArrayOf("text",
                        part.toArray(String[]::new));
                select.setArray(2, ids);
                try (ResultSet rows = select.executeQuery())
                {
                    while (rows.next())
                    {
                        found.put(rows.getString(1), new Entry(
                                rows.getString(1), rows.getInt(2),
                                rows.getString(3), rows.getInt(4),
                                rows.getTimestamp(5).toInstant(), null));
                    }
                }
                ids.free();
            }
        }
        return found;
    }

    /**
     * A number a query gives, of a period.
     *
     * @param sql    the query, with the period its one parameter
     * @param period the period
     * @return the number; a boolean as 1 or 0; 0 where the table isn't
     *         made yet
     * @throws IllegalStateException if it can't be read
     */
    private long number(String sql, String period)
    {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(TIMEOUT_SECONDS);
            select.setString(1, period);
            try (ResultSet rows = select.executeQuery())
            {
                rows.next();
                Object value = rows.getObject(1);
                return value instanceof Boolean yes ? (yes ? 1 : 0)
                        : ((Number) value).longValue();
            }
        }
        catch (SQLException failure)
        {
            if ("42P01".equals(failure.getSQLState()))
            {
                return 0;
            }
            throw new IllegalStateException("Can't read the receipts ("
                    + failure.getSQLState() + ")", failure);
        }
    }
}
