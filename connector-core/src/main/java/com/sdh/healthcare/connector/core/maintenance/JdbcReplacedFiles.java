/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.maintenance;

import com.sdh.healthcare.connector.core.storage.SchemaChanges;
import java.sql.Array;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The held replaced files of a stage's tables (DESIGN.md (hk)), in
 * {@code <schema>.replaced_file} and the records in each in
 * {@code <schema>.replaced_record}, both in the stage's registry schema.
 * Times are the database's, so the pods' clocks don't matter.
 * <p>
 * A file can go once it has been held {@code hold} and either the stage
 * after has taken up every record in it, or it has been held
 * {@code maxHold}, the longest the queue keeps a message: by then the
 * messages naming it have gone, and the reconcilers rebuild them from the
 * table as it is, naming files still there. A record is taken up once the
 * stage after's registry has it in any state but {@code CLAIMED}: stored,
 * sent, declined or superseded, none read again by position. Where no
 * stage follows in the pipeline (gold) the hold is the floor alone.
 * <p>
 * It never logs an object key.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class JdbcReplacedFiles implements ReplacedFiles
{

    /** The longest-held files released by one call. */
    static final int LIMIT = 1000;

    /** The logger. */
    private static final Logger LOG =
            LoggerFactory.getLogger(JdbcReplacedFiles.class);

    /** A plain SQL identifier. */
    private static final Pattern IDENTIFIER =
            Pattern.compile("[a-z_][a-z0-9_]*");

    /** Postgres's code for a table that isn't there. */
    private static final String UNDEFINED_TABLE = "42P01";

    /**
     * Who reads the table next, for when a held file is taken up.
     *
     * @param registry the stage after's records registry, with its schema;
     *                 null if no stage follows
     * @param stage    the stage after's name
     */
    public record TakenUp(String registry, String stage)
    {

        /**
         * The columns of the stage after's records registry that are read
         * to know a file taken up, and all of it the stage after lets this
         * stage read: with a role per stage it grants {@code SELECT} on
         * these alone (IDENTITY.md §2.3).
         */
        public static final List<String> COLUMNS = List.of("stage",
                "item_id", "record_id", "state");

        /**
         * No stage follows: a file is held the floor alone.
         *
         * @return the rule
         */
        public static TakenUp none()
        {
            return new TakenUp(null, null);
        }

        /**
         * A record stage follows, whose registry is in a schema of the same
         * database (STAGES.md §13, as the item-end resend reads it).
         *
         * @param schema the stage after's registry schema
         * @param stage  the stage after's name
         * @return the rule
         * @throws IllegalArgumentException if the schema isn't a plain
         *                                  identifier
         */
        public static TakenUp records(String schema, String stage)
        {
            if (!IDENTIFIER.matcher(schema).matches())
            {
                throw new IllegalArgumentException(
                        "Invalid next stage's registry schema name");
            }
            return new TakenUp(schema + ".stage_record",
                    Objects.requireNonNull(stage, "stage"));
        }

        /**
         * Whether a stage follows.
         *
         * @return whether one does
         */
        boolean follows()
        {
            return registry != null;
        }
    }

    /** Connections to the database. */
    private final DataSource dataSource;

    /** The files table, with its schema. */
    private final String files;

    /** The records table, with its schema. */
    private final String records;

    /** Who reads the table next. */
    private final TakenUp next;

    /** The least a file is held, in milliseconds. */
    private final long holdMillis;

    /** The most a file is held, in milliseconds. */
    private final long maxHoldMillis;

    /** How long a statement may run, in seconds. */
    private final int timeout;

    /**
     * Creates the store; {@link #createTablesIfMissing} makes its tables.
     *
     * @param dataSource   connections to the database
     * @param schema       the stage's registry schema
     * @param next         who reads the table next
     * @param hold         the least a file is held
     * @param maxHold      the most a file is held: the queue's retention
     * @param queryTimeout how long a statement may run
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier, or the holds are
     *                                  negative or the wrong way round
     */
    public JdbcReplacedFiles(DataSource dataSource, String schema,
            TakenUp next, Duration hold, Duration maxHold,
            Duration queryTimeout)
    {
        if (!IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException("Invalid schema name");
        }
        if (hold.isNegative() || maxHold.compareTo(hold) < 0)
        {
            throw new IllegalArgumentException("A replaced file's hold must"
                    + " be at least zero and at most its longest hold");
        }
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.files = schema + ".replaced_file";
        this.records = schema + ".replaced_record";
        this.next = Objects.requireNonNull(next, "next");
        this.holdMillis = hold.toMillis();
        this.maxHoldMillis = maxHold.toMillis();
        this.timeout = (int) Math.max(1, queryTimeout.toSeconds());
    }

    /**
     * Creates the tables if they aren't there.
     *
     * @return this store
     * @throws IllegalStateException if they can't be created
     */
    public JdbcReplacedFiles createTablesIfMissing()
    {
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement())
        {
            statement.setQueryTimeout(timeout);
            SchemaChanges.apply(statement, "CREATE SCHEMA IF NOT EXISTS "
                    + files.substring(0, files.indexOf('.')));
            SchemaChanges.apply(statement, """
                    CREATE TABLE IF NOT EXISTS %s (
                      table_name text        NOT NULL,
                      location   text        NOT NULL,
                      day        date,
                      freed_at   timestamptz NOT NULL,
                      PRIMARY KEY (table_name, location)
                    )""".formatted(files));
            SchemaChanges.apply(statement, "CREATE INDEX IF NOT EXISTS"
                    + " replaced_file_freed ON " + files
                    + " (table_name, freed_at)");
            SchemaChanges.apply(statement, """
                    CREATE TABLE IF NOT EXISTS %s (
                      table_name text NOT NULL,
                      location   text NOT NULL,
                      item_id    uuid NOT NULL,
                      record_id  text,
                      FOREIGN KEY (table_name, location)
                        REFERENCES %s (table_name, location)
                        ON DELETE CASCADE
                    )""".formatted(records, files));
            SchemaChanges.apply(statement, "CREATE INDEX IF NOT EXISTS"
                    + " replaced_record_file ON " + records
                    + " (table_name, location)");
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not create the replaced files' tables", failure);
        }
        return this;
    }

    @Override
    public boolean wantsRecords()
    {
        return next.follows();
    }

    @Override
    public void hold(String table, List<Replaced> replaced)
    {
        if (replaced.isEmpty())
        {
            return;
        }
        String file = """
                INSERT INTO %s (table_name, location, day, freed_at)
                VALUES (?, ?, ?, clock_timestamp())
                ON CONFLICT DO NOTHING""".formatted(files);
        String record = """
                INSERT INTO %s (table_name, location, item_id, record_id)
                VALUES (?, ?, ?, ?)""".formatted(records);
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try (PreparedStatement fileInsert =
                    connection.prepareStatement(file);
                    PreparedStatement recordInsert =
                            connection.prepareStatement(record))
            {
                fileInsert.setQueryTimeout(timeout);
                recordInsert.setQueryTimeout(timeout);
                for (Replaced one : replaced)
                {
                    fileInsert.setString(1, table);
                    fileInsert.setString(2, one.location());
                    fileInsert.setDate(3, one.day() == null ? null
                            : Date.valueOf(one.day()));
                    fileInsert.addBatch();
                    for (RecordKey key : one.records())
                    {
                        recordInsert.setString(1, table);
                        recordInsert.setString(2, one.location());
                        recordInsert.setObject(3, key.itemId());
                        recordInsert.setString(4, key.recordId());
                        recordInsert.addBatch();
                    }
                }
                fileInsert.executeBatch();
                recordInsert.executeBatch();
                connection.commit();
            }
            catch (SQLException failure)
            {
                connection.rollback();
                throw failure;
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not note the files compaction replaced", failure);
        }
    }

    @Override
    public Set<String> held(String table, Collection<String> locations)
    {
        if (locations.isEmpty())
        {
            return Set.of();
        }
        String sql = "SELECT location FROM " + files
                + " WHERE table_name = ? AND location = ANY (?)";
        Set<String> found = new HashSet<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(timeout);
            select.setString(1, table);
            Array array = connection.createArrayOf("text",
                    locations.toArray());
            select.setArray(2, array);
            try (ResultSet rows = select.executeQuery())
            {
                while (rows.next())
                {
                    found.add(rows.getString(1));
                }
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not read the held replaced files", failure);
        }
        return found;
    }

    @Override
    public List<String> releasable(String table)
    {
        if (!next.follows())
        {
            return longest(table, holdMillis);
        }
        // Every record taken up by the stage after, or the queue's
        // retention passed.
        String sql = """
                SELECT f.location FROM %1$s f
                 WHERE f.table_name = ?
                   AND f.freed_at < clock_timestamp()
                                    - ? * interval '1 millisecond'
                   AND (f.freed_at < clock_timestamp()
                                     - ? * interval '1 millisecond'
                        OR NOT EXISTS (
                          SELECT 1 FROM %2$s r
                           WHERE r.table_name = f.table_name
                             AND r.location = f.location
                             AND NOT EXISTS (
                               SELECT 1 FROM %3$s n
                                WHERE n.stage = ? AND n.item_id = r.item_id
                                  AND n.record_id = r.record_id
                                  AND n.state <> 'CLAIMED')))
                 ORDER BY f.freed_at
                 LIMIT %4$d""".formatted(files, records, next.registry(),
                LIMIT);
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(timeout);
            select.setString(1, table);
            select.setLong(2, holdMillis);
            select.setLong(3, maxHoldMillis);
            select.setString(4, next.stage());
            return locations(select);
        }
        catch (SQLException failure)
        {
            if (UNDEFINED_TABLE.equals(failure.getSQLState()))
            {
                // The stage after hasn't made its registry yet: nothing it
                // took up, so only the longest hold releases.
                LOG.info("maintenance.replaced_next_registry_missing"
                        + " table={}", table);
                return longest(table, maxHoldMillis);
            }
            throw new IllegalStateException(
                    "Could not read the releasable replaced files", failure);
        }
    }

    /**
     * The files held at least a time, the longest-held first.
     *
     * @param table  the table's name
     * @param millis the time
     * @return their locations, up to {@link #LIMIT}
     */
    private List<String> longest(String table, long millis)
    {
        String sql = """
                SELECT location FROM %s
                 WHERE table_name = ?
                   AND freed_at < clock_timestamp()
                                  - ? * interval '1 millisecond'
                 ORDER BY freed_at
                 LIMIT %d""".formatted(files, LIMIT);
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(timeout);
            select.setString(1, table);
            select.setLong(2, millis);
            return locations(select);
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not read the releasable replaced files", failure);
        }
    }

    @Override
    public List<String> all(String table)
    {
        String sql = "SELECT location FROM " + files
                + " WHERE table_name = ?";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(timeout);
            select.setString(1, table);
            return locations(select);
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not read the held replaced files", failure);
        }
    }

    @Override
    public List<String> before(String table, LocalDate day)
    {
        String sql = "SELECT location FROM " + files
                + " WHERE table_name = ? AND day < ?";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement select = connection.prepareStatement(sql))
        {
            select.setQueryTimeout(timeout);
            select.setString(1, table);
            select.setDate(2, Date.valueOf(day));
            return locations(select);
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not read the held replaced files", failure);
        }
    }

    @Override
    public void released(String table, Collection<String> locations)
    {
        if (locations.isEmpty())
        {
            return;
        }
        String sql = "DELETE FROM " + files
                + " WHERE table_name = ? AND location = ANY (?)";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement delete = connection.prepareStatement(sql))
        {
            delete.setQueryTimeout(timeout);
            delete.setString(1, table);
            delete.setArray(2, connection.createArrayOf("text",
                    locations.toArray()));
            delete.executeUpdate();
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not forget the released replaced files", failure);
        }
    }

    /**
     * Reads a query's locations.
     *
     * @param select the query, ready
     * @return the locations
     * @throws SQLException if it fails
     */
    private static List<String> locations(PreparedStatement select)
            throws SQLException
    {
        List<String> found = new ArrayList<>();
        try (ResultSet rows = select.executeQuery())
        {
            while (rows.next())
            {
                found.add(rows.getString(1));
            }
        }
        return found;
    }
}
