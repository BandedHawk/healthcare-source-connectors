/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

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
import java.util.Optional;
import javax.sql.DataSource;

/**
 * Each accounting period's standing once it is late or closed
 * (docs/PIPELINE-ACCOUNTING.md §4, §12), kept in the pipeline's shared
 * control schema beside the counts, as {@code sdh_accounting_period}: one
 * row a period, written by the landing node, which closes periods, and
 * read by every stage, which stops counting a closed period and holds its
 * registry's rows for one that isn't. A period with no row is open and
 * not late. A period closed with exceptions also keeps its open failures,
 * whether it had an unexplained line, its amendments (§13) and its
 * acknowledgement: written at the landing node, by its closer or its
 * control API.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccountingCloses
{
    /** How long a statement may run, in seconds. */
    private static final int TIMEOUT_SECONDS = 30;

    /** A period's standing. */
    public enum Standing
    {
        /** Past its deadline and not closed. */
        LATE,
        /** Closed: everything delivered or refused, and balanced. */
        CLOSED,
        /**
         * Closed with an open failure or an unexplained line, for
         * acknowledgement.
         */
        CLOSED_WITH_EXCEPTIONS;

        /**
         * Whether the period is closed.
         *
         * @return true for either closed standing
         */
        public boolean closed()
        {
            return this != LATE;
        }

        /**
         * As the report names it.
         *
         * @return {@code CLOSED WITH EXCEPTIONS} with spaces
         */
        public String label()
        {
            return name().replace('_', ' ');
        }
    }

    /**
     * A period's row.
     *
     * @param period   the period, by its start
     * @param standing late or closed
     * @param lateAt   when it was found late; null if it never was
     * @param closedAt when it closed; null if it hasn't
     * @param digest   the SHA-256 of the signed report, in hex; null if not
     *                 closed
     * @param location where the report is kept; null if not closed
     * @param openFailures   the failures open, at the close and after each
     *                       amendment
     * @param unexplained    whether it closed with an unexplained line
     * @param amendments     how many amendments it has
     * @param acknowledgedAt when it was acknowledged; null if it wasn't
     * @param acknowledgedBy who acknowledged it; null if nobody
     * @param ticket         the acknowledgement's ticket; null if none
     * @param approvedBy     the second person who approved it, where an
     *                       unexplained line needed one; null otherwise
     * @param acknowledgementDigest the signed acknowledgement's SHA-256;
     *                       null until the landing node signs it
     */
    public record Row(String period, Standing standing, Instant lateAt,
            Instant closedAt, String digest, String location,
            long openFailures, boolean unexplained, int amendments,
            Instant acknowledgedAt, String acknowledgedBy, String ticket,
            String approvedBy, String acknowledgementDigest)
    {
    }

    /** The columns a row is read from. */
    private static final String COLUMNS = "period, standing, late_at,"
            + " closed_at, digest, location, open_failures, unexplained,"
            + " amendments, acknowledged_at, acknowledged_by, ticket,"
            + " approved_by, acknowledgement_digest";

    /** The database holding the shared schema. */
    private final DataSource dataSource;

    /** The table, with its schema. */
    private final String table;

    /** The counts' table, with its schema. */
    private final String counts;

    /**
     * Keeps the periods' standing in a schema.
     *
     * @param dataSource the database
     * @param schema     the pipeline's shared control schema
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier
     */
    public AccountingCloses(DataSource dataSource, String schema)
    {
        this.dataSource = dataSource;
        this.counts = AccountingCounts.table(schema);
        this.table = schema + ".sdh_accounting_period";
    }

    /**
     * The table's DDL, as the reference layout makes it.
     *
     * @param schema the shared control schema
     * @return the statement
     */
    public static String ddl(String schema)
    {
        AccountingCounts.table(schema);
        return """
                CREATE TABLE IF NOT EXISTS %s.sdh_accounting_period (
                  period                 text        NOT NULL PRIMARY KEY,
                  standing               text        NOT NULL,
                  late_at                timestamptz,
                  closed_at              timestamptz,
                  digest                 text,
                  location               text,
                  open_failures          bigint      NOT NULL DEFAULT 0,
                  unexplained            boolean     NOT NULL DEFAULT false,
                  amendments             integer     NOT NULL DEFAULT 0,
                  acknowledged_at        timestamptz,
                  acknowledged_by        text,
                  ticket                 text,
                  approved_by            text,
                  acknowledgement_digest text
                )""".formatted(schema);
    }

    /**
     * The statements that bring a table from before AC4 up to date
     * (PIPELINE-ACCOUNTING.md §13).
     *
     * @param schema the shared control schema
     * @return them, each looked for first where the login can't make it
     */
    public static List<String> upgrades(String schema)
    {
        String table = AccountingCounts.table(schema).replace(
                "sdh_accounting_count", "sdh_accounting_period");
        List<String> statements = new ArrayList<>();
        for (String column : List.of(
                "open_failures bigint NOT NULL DEFAULT 0",
                "unexplained boolean NOT NULL DEFAULT false",
                "amendments integer NOT NULL DEFAULT 0",
                "acknowledged_at timestamptz", "acknowledged_by text",
                "ticket text", "approved_by text",
                "acknowledgement_digest text"))
        {
            statements.add("ALTER TABLE " + table + " ADD COLUMN IF NOT"
                    + " EXISTS " + column);
        }
        return statements;
    }

    /**
     * Makes the schema and the table if they aren't there and this login
     * may; where the reference layout made them, nothing is run.
     *
     * @throws IllegalStateException if they are missing and can't be made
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
            SchemaChanges.apply(statement, ddl(schema));
            for (String upgrade : upgrades(schema))
            {
                SchemaChanges.apply(statement, upgrade);
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't make the periods table ("
                    + failure.getSQLState() + ")", failure);
        }
    }

    /**
     * A period's row.
     *
     * @param period the period, by its start
     * @return its row; empty if it is open and not late
     * @throws IllegalStateException if it can't be read
     */
    public Optional<Row> of(String period)
    {
        List<Row> rows = select("WHERE period = ?", period);
        return rows.stream().findFirst();
    }

    /**
     * The periods counted that haven't closed, oldest first.
     *
     * @return their names
     * @throws IllegalStateException if they can't be read
     */
    public List<String> unclosed()
    {
        List<String> periods = new ArrayList<>();
        query("SELECT DISTINCT c.period FROM " + counts + " c"
                + " WHERE NOT EXISTS (SELECT 1 FROM " + table + " p"
                + " WHERE p.period = c.period AND p.standing <> 'LATE')"
                + " ORDER BY c.period", null, rows ->
                {
                    while (rows.next())
                    {
                        periods.add(rows.getString(1));
                    }
                });
        return periods;
    }

    /**
     * The periods closed, of those named.
     *
     * @param periods the periods
     * @return those closed
     * @throws IllegalStateException if they can't be read
     */
    public List<String> closedOf(List<String> periods)
    {
        List<String> closed = new ArrayList<>();
        for (String period : periods)
        {
            if (of(period).map(row -> row.standing().closed())
                    .orElse(false))
            {
                closed.add(period);
            }
        }
        return closed;
    }

    /**
     * The start of the oldest period of the pipeline's own counted and not
     * closed, before which a stage's registry may be pruned. A period
     * counted by hand with another zone or length is left out: it is never
     * closed, and would hold the registry for good.
     *
     * @param periods the pipeline's periods
     * @return its start; empty if every one counted is closed
     * @throws IllegalStateException if it can't be read
     */
    public Optional<Instant> oldestUnclosed(AccountingPeriod periods)
    {
        return unclosed().stream().map(Instant::parse)
                .filter(start -> periods.containing(start).name()
                        .equals(start.toString()))
                .findFirst();
    }

    /**
     * How many periods are late.
     *
     * @return the count
     * @throws IllegalStateException if it can't be read
     */
    public long lateCount()
    {
        long[] count = new long[1];
        query("SELECT count(*) FROM " + table + " WHERE standing = 'LATE'",
                null, rows ->
                {
                    rows.next();
                    count[0] = rows.getLong(1);
                });
        return count[0];
    }

    /**
     * Notes a period late, once.
     *
     * @param period the period
     * @param at     when it was found late
     * @return true if this noted it; false if it already was, or closed
     * @throws IllegalStateException if it can't be written
     */
    public boolean markLate(String period, Instant at)
    {
        return change("INSERT INTO " + table + " (period, standing, late_at)"
                + " VALUES (?, 'LATE', ?) ON CONFLICT (period) DO NOTHING",
                period, Timestamp.from(at)) == 1;
    }

    /**
     * Notes a period closed, once: a late period's row becomes closed.
     *
     * @param period       the period
     * @param standing     how it closed
     * @param at           when
     * @param digest       the signed report's SHA-256, in hex
     * @param location     where the report is kept
     * @param openFailures the failures open at the close
     * @param unexplained  whether it had an unexplained line
     * @return true if this closed it; false if it already was
     * @throws IllegalArgumentException if the standing isn't closed
     * @throws IllegalStateException    if it can't be written
     */
    public boolean close(String period, Standing standing, Instant at,
            String digest, String location, long openFailures,
            boolean unexplained)
    {
        if (!standing.closed())
        {
            throw new IllegalArgumentException("Not a closed standing");
        }
        return change("INSERT INTO " + table + " (period, standing,"
                + " closed_at, digest, location, open_failures, unexplained)"
                + " VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (period) DO"
                + " UPDATE SET standing = EXCLUDED.standing, closed_at ="
                + " EXCLUDED.closed_at, digest = EXCLUDED.digest, location ="
                + " EXCLUDED.location, open_failures ="
                + " EXCLUDED.open_failures, unexplained ="
                + " EXCLUDED.unexplained WHERE " + table + ".standing ="
                + " 'LATE'", period, standing.name(), Timestamp.from(at),
                digest, location, openFailures, unexplained) == 1;
    }

    /**
     * The periods closed with exceptions that still have failures open,
     * whose stages watch them for amendments (§13).
     *
     * @return their rows, oldest first
     * @throws IllegalStateException if they can't be read
     */
    public List<Row> watched()
    {
        return select("WHERE standing = 'CLOSED_WITH_EXCEPTIONS' AND"
                + " open_failures > 0 ORDER BY period", null);
    }

    /**
     * The periods the landing node may amend: those {@link #watched}, and
     * every closed period with changes not yet in an amendment, such as
     * a delivery receipt taken after the close (§15).
     *
     * @return their rows, oldest first
     * @throws IllegalStateException if they can't be read
     */
    public List<Row> amendable()
    {
        String schema = table.substring(0, table.indexOf('.'));
        return select("WHERE (standing = 'CLOSED_WITH_EXCEPTIONS' AND"
                + " open_failures > 0) OR (closed_at IS NOT NULL AND period"
                + " IN (SELECT period FROM " + schema
                + ".sdh_accounting_change WHERE amendment IS NULL))"
                + " ORDER BY period", null);
    }

    /**
     * Notes a period's amendment, once: the next in turn.
     *
     * @param period       the period
     * @param amendment    the amendment's number, from 1
     * @param openFailures the failures open after it
     * @param standing     the standing after it: {@code CLOSED} once no
     *                     exception is left
     * @return true if this noted it; false if another had
     * @throws IllegalStateException if it can't be written
     */
    public boolean amend(String period, int amendment, long openFailures,
            Standing standing)
    {
        return change("UPDATE " + table + " SET amendments = ?,"
                + " open_failures = ?, standing = ? WHERE period = ? AND"
                + " amendments = ?", amendment, openFailures,
                standing.name(), period, amendment - 1) == 1;
    }

    /**
     * Notes a period closed with exceptions acknowledged, once.
     *
     * @param period the period
     * @param by     who acknowledged it
     * @param ticket the ticket
     * @param approvedBy the second person who approved it; null if none
     * @param at     when
     * @return true if this acknowledged it; false if it isn't closed with
     *         exceptions or already was acknowledged
     * @throws IllegalStateException if it can't be written
     */
    public boolean acknowledge(String period, String by, String ticket,
            String approvedBy, Instant at)
    {
        return change("UPDATE " + table + " SET acknowledged_at = ?,"
                + " acknowledged_by = ?, ticket = ?, approved_by = ? WHERE"
                + " period = ? AND standing = 'CLOSED_WITH_EXCEPTIONS' AND"
                + " acknowledged_at IS NULL", Timestamp.from(at), by, ticket,
                approvedBy, period) == 1;
    }

    /**
     * The periods acknowledged whose acknowledgement isn't signed yet.
     *
     * @return their rows
     * @throws IllegalStateException if they can't be read
     */
    public List<Row> acknowledgementsToSign()
    {
        return select("WHERE acknowledged_at IS NOT NULL AND"
                + " acknowledgement_digest IS NULL ORDER BY period", null);
    }

    /**
     * Notes a period's acknowledgement signed.
     *
     * @param period the period
     * @param digest the signed acknowledgement's SHA-256, in hex
     * @throws IllegalStateException if it can't be written
     */
    public void signedAcknowledgement(String period, String digest)
    {
        change("UPDATE " + table + " SET acknowledgement_digest = ? WHERE"
                + " period = ? AND acknowledgement_digest IS NULL", digest,
                period);
    }

    /**
     * How many periods closed with exceptions before a time are still not
     * acknowledged, for the alert.
     *
     * @param before closed before this
     * @return the count
     * @throws IllegalStateException if it can't be read
     */
    public long unacknowledged(Instant before)
    {
        long[] count = new long[1];
        query("SELECT count(*) FROM " + table + " WHERE standing ="
                + " 'CLOSED_WITH_EXCEPTIONS' AND acknowledged_at IS NULL AND"
                + " closed_at < ?::timestamptz", before.toString(),
                rows ->
                {
                    rows.next();
                    count[0] = rows.getLong(1);
                });
        return count[0];
    }

    /**
     * Reads rows.
     *
     * @param where the condition
     * @param value its one value
     * @return the rows
     */
    private List<Row> select(String where, String value)
    {
        List<Row> found = new ArrayList<>();
        query("SELECT " + COLUMNS + " FROM " + table + " " + where, value,
                rows ->
                {
                    while (rows.next())
                    {
                        found.add(new Row(rows.getString(1),
                                Standing.valueOf(rows.getString(2)),
                                instant(rows.getTimestamp(3)),
                                instant(rows.getTimestamp(4)),
                                rows.getString(5), rows.getString(6),
                                rows.getLong(7), rows.getBoolean(8),
                                rows.getInt(9),
                                instant(rows.getTimestamp(10)),
                                rows.getString(11), rows.getString(12),
                                rows.getString(13), rows.getString(14)));
                    }
                });
        return found;
    }

    /**
     * Reads the rows of a query.
     *
     * @param sql   the query
     * @param value its one value; null if none
     * @param read  reads its rows
     * @throws IllegalStateException if it fails
     */
    private void query(String sql, String value, Read read)
    {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        sql))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            if (value != null)
            {
                statement.setString(1, value);
            }
            try (ResultSet rows = statement.executeQuery())
            {
                read.read(rows);
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't read the periods ("
                    + failure.getSQLState() + ")", failure);
        }
    }

    /**
     * Runs an insert or update.
     *
     * @param sql    the statement
     * @param values its values, in order
     * @return the rows changed
     * @throws IllegalStateException if it fails
     */
    private int change(String sql, Object... values)
    {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        sql))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            for (int i = 0; i < values.length; i++)
            {
                statement.setObject(i + 1, values[i]);
            }
            return statement.executeUpdate();
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't write the period ("
                    + failure.getSQLState() + ")", failure);
        }
    }

    /**
     * A time read, or null.
     *
     * @param at the timestamp; null if none
     * @return the instant; null if none
     */
    private static Instant instant(Timestamp at)
    {
        return at == null ? null : at.toInstant();
    }

    /** Reads a result's rows. */
    @FunctionalInterface
    private interface Read
    {

        /**
         * Reads.
         *
         * @param rows the rows
         * @throws SQLException if they can't be read
         */
        void read(ResultSet rows) throws SQLException;
    }
}
