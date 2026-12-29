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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * The stages' counts of their points, kept in the pipeline's shared control
 * schema, {@code <schema>.sdh_accounting_count}, one row a period and stage
 * (docs/PIPELINE-ACCOUNTING.md §10.2). Each stage writes only its own rows;
 * any stage, or the control API, reads them all to balance the period. A
 * count replaces the stage's last count of the period: the history of a
 * period is kept by its closed, signed report (§4), not here.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccountingCounts
{
    /** A schema name: a plain identifier, as it is put in the SQL. */
    private static final Pattern IDENTIFIER =
            Pattern.compile("[a-z_][a-z0-9_]{0,62}");

    /** How long a statement may run, in seconds. */
    private static final int TIMEOUT_SECONDS = 30;

    /** The columns, in the order written and read. */
    private static final String COLUMNS = "period, stage, counted_at, items,"
            + " in_units, passed, refused, failed_open, failed_declined,"
            + " failed_superseded, in_progress, late, stuck,"
            + " totals_pending, unbalanced, unsigned_set, undeclared,"
            + " mismatched, purged, unbalanced_items, in_digest, out_digest";

    /** The database holding the shared schema. */
    private final DataSource dataSource;

    /** The table, with its schema. */
    private final String table;

    /**
     * Keeps counts in a schema.
     *
     * @param dataSource the database
     * @param schema     the pipeline's shared control schema
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier
     */
    public AccountingCounts(DataSource dataSource, String schema)
    {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.table = table(schema);
    }

    /**
     * The table.
     *
     * @param schema the pipeline's shared control schema
     * @return the table, with its schema
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier
     */
    public static String table(String schema)
    {
        if (!IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException("Invalid schema name");
        }
        return schema + ".sdh_accounting_count";
    }

    /**
     * The statement that makes the table, as
     * deploy/reference/postgres-layout.sql also does.
     *
     * @param schema the pipeline's shared control schema
     * @return the statement
     */
    public static String ddl(String schema)
    {
        return """
                CREATE TABLE IF NOT EXISTS %s (
                  period            text        NOT NULL,
                  stage             text        NOT NULL,
                  counted_at        timestamptz NOT NULL,
                  items             bigint      NOT NULL,
                  in_units          bigint      NOT NULL,
                  passed            bigint      NOT NULL,
                  refused           bigint      NOT NULL,
                  failed_open       bigint      NOT NULL,
                  failed_declined   bigint      NOT NULL,
                  failed_superseded bigint      NOT NULL,
                  in_progress       bigint      NOT NULL,
                  late              bigint      NOT NULL,
                  stuck             bigint      NOT NULL,
                  totals_pending    bigint      NOT NULL,
                  unbalanced        bigint      NOT NULL,
                  unsigned_set      bigint      NOT NULL,
                  undeclared        bigint      NOT NULL DEFAULT 0,
                  mismatched        bigint      NOT NULL DEFAULT 0,
                  purged            bigint      NOT NULL DEFAULT 0,
                  unbalanced_items  uuid[]      NOT NULL,
                  in_digest         bytea       NOT NULL,
                  out_digest        bytea       NOT NULL,
                  PRIMARY KEY (period, stage)
                )""".formatted(table(schema));
    }

    /**
     * The statements that bring an older table up to date: from before AC5
     * (PIPELINE-ACCOUNTING.md §14), and from before purged units were
     * counted (§10.2).
     *
     * @param schema the shared control schema
     * @return them
     */
    public static List<String> upgrades(String schema)
    {
        String counts = table(schema);
        return List.of("ALTER TABLE " + counts + " ADD COLUMN IF NOT EXISTS"
                + " undeclared bigint NOT NULL DEFAULT 0",
                "ALTER TABLE " + counts + " ADD COLUMN IF NOT EXISTS"
                + " mismatched bigint NOT NULL DEFAULT 0",
                "ALTER TABLE " + counts + " ADD COLUMN IF NOT EXISTS"
                + " purged bigint NOT NULL DEFAULT 0");
    }

    /**
     * Makes the schema and the table if they aren't there and this login
     * may. Where they are made for the stages beforehand, as the reference
     * layout does, they are there already and nothing is run.
     *
     * @throws IllegalStateException if it is missing and can't be made
     */
    public void createIfMissing()
    {
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement())
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            String schema = table.substring(0, table.indexOf('.'));
            // Looked for first, so a stage that may not create in the
            // database finds the schema the layout made and runs nothing.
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
            throw new IllegalStateException("Can't make the accounting table ("
                    + failure.getSQLState() + ")", failure);
        }
    }

    /**
     * Keeps a stage's count of a period, in place of its last one.
     *
     * @param count the count
     * @throws IllegalStateException if it can't be written
     */
    public void put(PointCount count)
    {
        String sql = "INSERT INTO " + table + " (" + COLUMNS + ")"
                + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,"
                + " ?, ?, ?, ?, ?, ?)"
                + " ON CONFLICT (period, stage) DO UPDATE SET"
                + " counted_at = EXCLUDED.counted_at,"
                + " items = EXCLUDED.items,"
                + " in_units = EXCLUDED.in_units,"
                + " passed = EXCLUDED.passed,"
                + " refused = EXCLUDED.refused,"
                + " failed_open = EXCLUDED.failed_open,"
                + " failed_declined = EXCLUDED.failed_declined,"
                + " failed_superseded = EXCLUDED.failed_superseded,"
                + " in_progress = EXCLUDED.in_progress,"
                + " late = EXCLUDED.late, stuck = EXCLUDED.stuck,"
                + " totals_pending = EXCLUDED.totals_pending,"
                + " unbalanced = EXCLUDED.unbalanced,"
                + " unsigned_set = EXCLUDED.unsigned_set,"
                + " undeclared = EXCLUDED.undeclared,"
                + " mismatched = EXCLUDED.mismatched,"
                + " purged = EXCLUDED.purged,"
                + " unbalanced_items = EXCLUDED.unbalanced_items,"
                + " in_digest = EXCLUDED.in_digest,"
                + " out_digest = EXCLUDED.out_digest";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            Array listed = connection.createArrayOf("uuid",
                    count.unbalancedItems().toArray());
            int column = 1;
            statement.setString(column++, count.period());
            statement.setString(column++, count.stage());
            statement.setTimestamp(column++,
                    Timestamp.from(count.countedAt()));
            for (long value : new long[] {count.items(), count.in(),
                count.passed(), count.refused(), count.failedOpen(),
                count.failedDeclined(), count.failedSuperseded(),
                count.inProgress(), count.late(), count.stuck(),
                count.totalsPending(), count.unbalanced(),
                count.unsignedSet(), count.undeclared(),
                count.mismatched(), count.purged()})
            {
                statement.setLong(column++, value);
            }
            statement.setArray(column++, listed);
            statement.setBytes(column++, count.inDigest().toBytes());
            statement.setBytes(column, count.outDigest().toBytes());
            statement.executeUpdate();
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't keep the count ("
                    + failure.getSQLState() + ")", failure);
        }
    }

    /**
     * Every stage's count of a period.
     *
     * @param period the period's name
     * @return the counts, by stage name
     * @throws IllegalStateException if they can't be read
     */
    public List<PointCount> of(String period)
    {
        List<PointCount> counts = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT " + COLUMNS + " FROM " + table
                                + " WHERE period = ? ORDER BY stage"))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setString(1, period);
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    counts.add(read(rows));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't read the counts ("
                    + failure.getSQLState() + ")", failure);
        }
        return counts;
    }

    /**
     * The periods counted, latest first.
     *
     * @param limit how many at most
     * @return their names
     * @throws IllegalStateException if they can't be read
     */
    public List<String> periods(int limit)
    {
        List<String> periods = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT DISTINCT period FROM " + table
                                + " ORDER BY period DESC LIMIT ?"))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setInt(1, limit);
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    periods.add(rows.getString(1));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException("Can't read the periods ("
                    + failure.getSQLState() + ")", failure);
        }
        return periods;
    }

    /**
     * Reads a row.
     *
     * @param rows the rows, at the one to read
     * @return its count
     * @throws SQLException if it can't be read
     */
    private static PointCount read(ResultSet rows) throws SQLException
    {
        UUID[] listed = (UUID[]) rows.getArray(20).getArray();
        return new PointCount(rows.getString(1), rows.getString(2),
                rows.getTimestamp(3).toInstant(), rows.getLong(4),
                rows.getLong(5), rows.getLong(6), rows.getLong(7),
                rows.getLong(8), rows.getLong(9), rows.getLong(10),
                rows.getLong(11), rows.getLong(12), rows.getLong(13),
                rows.getLong(14), rows.getLong(15), rows.getLong(16),
                rows.getLong(17), rows.getLong(18), rows.getLong(19),
                Arrays.asList(listed),
                SetDigest.fromBytes(rows.getBytes(21)),
                SetDigest.fromBytes(rows.getBytes(22)));
    }
}
