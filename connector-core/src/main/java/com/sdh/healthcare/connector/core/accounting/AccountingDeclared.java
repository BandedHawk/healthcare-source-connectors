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
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * What producers declared they sent, for the producer's point, A
 * (docs/PIPELINE-ACCOUNTING.md §5, §14). The landing node keeps each batch
 * a producer declared, in {@code sdh_accounting_batch}, and each unit of
 * it, in {@code sdh_accounting_declared}: a file a manifest names, a
 * request pushed under the batch, or an item holding a queue's or table's
 * part of it. Each unit is matched to the item it landed as. The split
 * stage reads the documents declared to check what it found.
 *
 * <p>No PHI: a file is kept as the keyed hash of its reference, never its
 * name, and a batch by the ID its producer gave, which must be a plain
 * token ({@link #BATCH_ID}) and which the producer is told never to make
 * from patient details.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccountingDeclared
{
    /** The batches' table. */
    public static final String BATCHES = "sdh_accounting_batch";

    /** The units' table. */
    public static final String UNITS = "sdh_accounting_declared";

    /** What a producer's batch ID may be. */
    public static final Pattern BATCH_ID =
            Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:-]{0,127}");

    /** A plain SQL identifier: the only schema names allowed. */
    private static final Pattern IDENTIFIER =
            Pattern.compile("[a-z_][a-z0-9_]{0,62}");

    /** How long a statement may run, in seconds. */
    private static final int TIMEOUT_SECONDS = 30;

    /** How a batch was declared. */
    public enum Form
    {
        /** A manifest beside files or objects. */
        MANIFEST,
        /** Headers on pushed requests and a closing request. */
        PUSH,
        /** Headers on a queue's messages. */
        QUEUE,
        /** A table's committed snapshot, by its own record count. */
        TABLE
    }

    /** What became of a declared unit. */
    public enum Outcome
    {
        /** Declared, not yet arrived. */
        DECLARED,
        /** Arrived as declared. */
        MATCHED,
        /** Arrived with another size. */
        SIZE,
        /** Arrived with another SHA-256. */
        SHA256
    }

    /**
     * A unit a manifest names.
     *
     * @param unit      the keyed hash of the file's reference
     * @param size      its size, in bytes; -1 if not declared
     * @param sha256    its SHA-256, in lower-case hex; null if not declared
     * @param documents its documents; null if not declared
     */
    public record Unit(String unit, long size, String sha256, Long documents)
    {
        /**
         * Checks the unit.
         *
         * @throws NullPointerException if the unit is null
         */
        public Unit
        {
            Objects.requireNonNull(unit, "unit");
        }
    }

    /**
     * A file landed, to match against what was declared.
     *
     * @param unit   the keyed hash of its reference
     * @param itemId the item it landed as
     * @param size   its size, in bytes
     * @param sha256 its SHA-256, in lower-case hex; null if not known
     */
    public record Arrival(String unit, UUID itemId, long size, String sha256)
    {
    }

    /**
     * One declared unit, as the producer's count reads it.
     *
     * @param intake  the intake
     * @param batch   the batch
     * @param form    how the batch was declared
     * @param outcome what became of it
     */
    public record Declared(String intake, String batch, Form form,
            Outcome outcome)
    {
    }

    /**
     * A batch declared in a period, as the producer's count reads it.
     *
     * @param intake     the intake
     * @param batch      the batch
     * @param form       how it was declared
     * @param declaredAt when it was first declared, or its first unit came
     * @param units      the units declared; null until the producer says
     * @param arrived    for queues and tables, the units arrived
     * @param closedAt   when a push batch was closed; null if not yet
     * @param rows       the units kept for it
     * @param unarrived  of those, the units not yet arrived
     */
    public record Batch(String intake, String batch, Form form,
            Instant declaredAt, Long units, long arrived, Instant closedAt,
            long rows, long unarrived)
    {
    }

    /** The database holding the shared schema. */
    private final DataSource dataSource;

    /** The shared schema. */
    private final String schema;

    /**
     * Keeps declarations in a pipeline's shared control schema.
     *
     * @param dataSource the database
     * @param schema     the shared schema, such as {@code control_p1}
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier
     */
    public AccountingDeclared(DataSource dataSource, String schema)
    {
        if (!IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException("Invalid schema name");
        }
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.schema = schema;
    }

    /**
     * The statements making the tables.
     *
     * @param schema the shared schema
     * @return them, in order
     */
    public static List<String> ddl(String schema)
    {
        return List.of("""
                CREATE TABLE IF NOT EXISTS %1$s.%2$s (
                  intake      text        NOT NULL,
                  batch       text        NOT NULL,
                  form        text        NOT NULL,
                  declared_at timestamptz NOT NULL,
                  units       bigint,
                  documents   bigint,
                  arrived     bigint      NOT NULL DEFAULT 0,
                  closed_at   timestamptz,
                  PRIMARY KEY (intake, batch)
                )""".formatted(schema, BATCHES), """
                CREATE INDEX IF NOT EXISTS %2$s_declared_at
                  ON %1$s.%2$s (declared_at)""".formatted(schema, BATCHES),
                """
                CREATE TABLE IF NOT EXISTS %1$s.%2$s (
                  intake    text   NOT NULL,
                  batch     text   NOT NULL,
                  unit      text   NOT NULL,
                  item_id   uuid,
                  size      bigint,
                  sha256    text,
                  documents bigint,
                  outcome   text   NOT NULL,
                  PRIMARY KEY (intake, batch, unit)
                )""".formatted(schema, UNITS), """
                CREATE INDEX IF NOT EXISTS %2$s_item
                  ON %1$s.%2$s (item_id)""".formatted(schema, UNITS), """
                CREATE INDEX IF NOT EXISTS %2$s_unit
                  ON %1$s.%2$s (intake, unit)""".formatted(schema, UNITS));
    }

    /**
     * Makes the tables if they aren't there and this login may.
     *
     * @throws IllegalStateException if they can't be made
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
            throw failed("make the declarations' tables", failure);
        }
    }

    /**
     * Checks a producer's batch ID.
     *
     * @param batch the ID
     * @return it
     * @throws IllegalArgumentException if it isn't a plain token
     */
    public static String checkBatch(String batch)
    {
        if (batch == null || !BATCH_ID.matcher(batch).matches())
        {
            throw new IllegalArgumentException("A batch ID must be 1 to 128"
                    + " letters, digits, '.', '_', ':' or '-'");
        }
        return batch;
    }

    /**
     * Keeps a manifest's batch and its files, once: a manifest seen again
     * changes nothing, and one naming a batch kept already adds only files
     * not in it.
     *
     * @param intake     the intake
     * @param batch      the batch
     * @param declaredAt when the manifest landed
     * @param units      its files
     * @return the files added
     * @throws IllegalStateException if they can't be kept
     */
    public int declare(String intake, String batch, Instant declaredAt,
            List<Unit> units)
    {
        checkBatch(batch);
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try
            {
                insertBatch(connection, intake, batch, Form.MANIFEST,
                        declaredAt, (long) units.size(), null);
                int added = 0;
                try (PreparedStatement statement = connection.prepareStatement(
                        "INSERT INTO " + schema + "." + UNITS
                                + " (intake, batch, unit, size, sha256,"
                                + " documents, outcome)"
                                + " VALUES (?, ?, ?, ?, ?, ?, 'DECLARED')"
                                + " ON CONFLICT DO NOTHING"))
                {
                    statement.setQueryTimeout(TIMEOUT_SECONDS);
                    for (Unit unit : units)
                    {
                        statement.setString(1, intake);
                        statement.setString(2, batch);
                        statement.setString(3, unit.unit());
                        setLong(statement, 4,
                                unit.size() < 0 ? null : unit.size());
                        statement.setString(5, unit.sha256());
                        setLong(statement, 6, unit.documents());
                        statement.addBatch();
                    }
                    for (int count : statement.executeBatch())
                    {
                        added += Math.max(count, 0);
                    }
                }
                connection.commit();
                return added;
            }
            catch (SQLException failure)
            {
                connection.rollback();
                throw failure;
            }
        }
        catch (SQLException failure)
        {
            throw failed("keep a manifest", failure);
        }
    }

    /**
     * The units declared at an intake not yet matched to an item, so the
     * landing node checks only files it expects.
     *
     * @param intake the intake
     * @return the keyed hashes of their references
     * @throws IllegalStateException if they can't be read
     */
    public Set<String> unarrived(String intake)
    {
        Set<String> found = new HashSet<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT unit FROM " + schema + "." + UNITS
                                + " WHERE intake = ? AND item_id IS NULL"))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setString(1, intake);
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    found.add(rows.getString(1));
                }
            }
        }
        catch (SQLException failure)
        {
            throw failed("read the declarations", failure);
        }
        return found;
    }

    /**
     * Matches files landed to the units declared for them, noting whether
     * each arrived as declared. A unit matched already keeps its first
     * item: a later version of the same file is a new item, undeclared.
     *
     * @param intake   the intake
     * @param arrivals the files landed
     * @return the units matched
     * @throws IllegalStateException if they can't be kept
     */
    public int match(String intake, List<Arrival> arrivals)
    {
        if (arrivals.isEmpty())
        {
            return 0;
        }
        int matched = 0;
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "UPDATE " + schema + "." + UNITS
                                + " SET item_id = ?, outcome = CASE"
                                + " WHEN size IS NOT NULL AND size <> ?"
                                + " THEN 'SIZE'"
                                + " WHEN sha256 IS NOT NULL AND ? IS NOT NULL"
                                + " AND sha256 <> ? THEN 'SHA256'"
                                + " ELSE 'MATCHED' END"
                                + " WHERE intake = ? AND unit = ?"
                                + " AND item_id IS NULL"))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            for (Arrival arrival : arrivals)
            {
                statement.setObject(1, arrival.itemId());
                statement.setLong(2, arrival.size());
                statement.setString(3, arrival.sha256());
                statement.setString(4, arrival.sha256());
                statement.setString(5, intake);
                statement.setString(6, arrival.unit());
                statement.addBatch();
            }
            for (int count : statement.executeBatch())
            {
                matched += Math.max(count, 0);
            }
        }
        catch (SQLException failure)
        {
            throw failed("match the files landed", failure);
        }
        return matched;
    }

    /**
     * Keeps an item that arrived under a batch, as a push request or as
     * a queue's or table's part of it: the batch is kept if it isn't
     * already, with the units its producer declared, if it said; a queue's
     * or table's batch counts the units arriving.
     *
     * @param intake     the intake
     * @param batch      the batch
     * @param form       how it is declared
     * @param itemId     the item
     * @param at         when it landed
     * @param units      the batch's units, if its producer said here (a
     *                   queue's header, a table's record count); null if not
     * @param arrived    for a queue or table, the units this item holds;
     *                   none for a push request
     * @param documents  the item's documents, if its producer said; null
     *                   if not
     * @throws IllegalStateException if it can't be kept
     */
    public void arrived(String intake, String batch, Form form, UUID itemId,
            Instant at, Long units, long arrived, Long documents)
    {
        checkBatch(batch);
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try
            {
                insertBatch(connection, intake, batch, form, at, units, null);
                int added;
                try (PreparedStatement statement = connection.prepareStatement(
                        "INSERT INTO " + schema + "." + UNITS
                                + " (intake, batch, unit, item_id, documents,"
                                + " outcome) VALUES (?, ?, ?, ?, ?,"
                                + " 'MATCHED') ON CONFLICT DO NOTHING"))
                {
                    statement.setQueryTimeout(TIMEOUT_SECONDS);
                    statement.setString(1, intake);
                    statement.setString(2, batch);
                    statement.setString(3, itemId.toString());
                    statement.setObject(4, itemId);
                    setLong(statement, 5, documents);
                    added = statement.executeUpdate();
                }
                // Counted once an item, so landing it again adds nothing.
                if (added > 0 && (arrived > 0 || units != null))
                {
                    try (PreparedStatement statement =
                            connection.prepareStatement("UPDATE " + schema
                                    + "." + BATCHES + " SET arrived = arrived"
                                    + " + ?, units = COALESCE(units, ?)"
                                    + " WHERE intake = ? AND batch = ?"))
                    {
                        statement.setQueryTimeout(TIMEOUT_SECONDS);
                        statement.setLong(1, arrived);
                        setLong(statement, 2, units);
                        statement.setString(3, intake);
                        statement.setString(4, batch);
                        statement.executeUpdate();
                    }
                }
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
            throw failed("keep an item's batch", failure);
        }
    }

    /**
     * Closes a push batch with the requests and documents its producer
     * says it sent. A batch closed already keeps what it was closed with.
     *
     * @param intake    the intake
     * @param batch     the batch
     * @param units     the requests sent
     * @param documents the documents sent; null if not said
     * @param at        when
     * @return what the batch holds now: whether it was closed by this
     *         call, and the requests and documents it is closed with
     * @throws IllegalStateException if it can't be kept
     */
    public Closed close(String intake, String batch, long units,
            Long documents, Instant at)
    {
        checkBatch(batch);
        try (Connection connection = dataSource.getConnection())
        {
            connection.setAutoCommit(false);
            try
            {
                insertBatch(connection, intake, batch, Form.PUSH, at, null,
                        null);
                int changed;
                try (PreparedStatement statement = connection.prepareStatement(
                        "UPDATE " + schema + "." + BATCHES
                                + " SET units = ?, documents = ?,"
                                + " closed_at = ? WHERE intake = ?"
                                + " AND batch = ? AND form = 'PUSH'"
                                + " AND closed_at IS NULL"))
                {
                    statement.setQueryTimeout(TIMEOUT_SECONDS);
                    statement.setLong(1, units);
                    setLong(statement, 2, documents);
                    statement.setTimestamp(3, Timestamp.from(at));
                    statement.setString(4, intake);
                    statement.setString(5, batch);
                    changed = statement.executeUpdate();
                }
                Closed closed;
                try (PreparedStatement statement = connection.prepareStatement(
                        "SELECT form, units, documents, (SELECT count(*)"
                                + " FROM " + schema + "." + UNITS + " u"
                                + " WHERE u.intake = b.intake"
                                + " AND u.batch = b.batch) FROM " + schema
                                + "." + BATCHES + " b WHERE intake = ?"
                                + " AND batch = ?"))
                {
                    statement.setQueryTimeout(TIMEOUT_SECONDS);
                    statement.setString(1, intake);
                    statement.setString(2, batch);
                    try (ResultSet rows = statement.executeQuery())
                    {
                        rows.next();
                        closed = new Closed(changed > 0,
                                Form.valueOf(rows.getString(1)),
                                (Long) rows.getObject(2),
                                (Long) rows.getObject(3), rows.getLong(4));
                    }
                }
                connection.commit();
                return closed;
            }
            catch (SQLException failure)
            {
                connection.rollback();
                throw failure;
            }
        }
        catch (SQLException failure)
        {
            throw failed("close a batch", failure);
        }
    }

    /**
     * A push batch, as closing it left it.
     *
     * @param now       whether this call closed it
     * @param form      how the batch was declared
     * @param units     the requests it is closed with; null if it isn't a
     *                  push batch
     * @param documents the documents it is closed with; null if not said
     * @param arrived   the requests arrived under it so far
     */
    public record Closed(boolean now, Form form, Long units, Long documents,
            long arrived)
    {
    }

    /**
     * The declared units of a period's items.
     *
     * @param range the period's item IDs, lowest and highest
     * @return each item's units
     * @throws IllegalStateException if they can't be read
     */
    public Map<UUID, List<Declared>> ofItems(UUID[] range)
    {
        Map<UUID, List<Declared>> found = new HashMap<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT u.item_id, u.intake, u.batch, b.form,"
                                + " u.outcome FROM " + schema + "." + UNITS
                                + " u JOIN " + schema + "." + BATCHES
                                + " b USING (intake, batch)"
                                + " WHERE u.item_id BETWEEN ? AND ?"))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setObject(1, range[0]);
            statement.setObject(2, range[1]);
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    found.computeIfAbsent(rows.getObject(1, UUID.class),
                            key -> new ArrayList<>()).add(new Declared(
                                    rows.getString(2), rows.getString(3),
                                    Form.valueOf(rows.getString(4)),
                                    Outcome.valueOf(rows.getString(5))));
                }
            }
        }
        catch (SQLException failure)
        {
            throw failed("read the period's declarations", failure);
        }
        return found;
    }

    /**
     * An intake's batches first declared in a period.
     *
     * @param span   the period
     * @param intake the intake
     * @return them
     * @throws IllegalStateException if they can't be read
     */
    public List<Batch> batches(AccountingPeriod.Span span, String intake)
    {
        List<Batch> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT b.intake, b.batch, b.form, b.declared_at,"
                                + " b.units, b.arrived, b.closed_at,"
                                + " count(u.unit), count(u.unit) FILTER"
                                + " (WHERE u.item_id IS NULL) FROM " + schema
                                + "." + BATCHES + " b LEFT JOIN " + schema
                                + "." + UNITS + " u USING (intake, batch)"
                                + " WHERE b.intake = ? AND b.declared_at >= ?"
                                + " AND b.declared_at < ? GROUP BY b.intake,"
                                + " b.batch"))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setString(1, intake);
            statement.setTimestamp(2, Timestamp.from(span.start()));
            statement.setTimestamp(3, Timestamp.from(span.end()));
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    Timestamp closed = rows.getTimestamp(7);
                    found.add(new Batch(rows.getString(1), rows.getString(2),
                            Form.valueOf(rows.getString(3)),
                            rows.getTimestamp(4).toInstant(),
                            (Long) rows.getObject(5), rows.getLong(6),
                            closed == null ? null : closed.toInstant(),
                            rows.getLong(8), rows.getLong(9)));
                }
            }
        }
        catch (SQLException failure)
        {
            throw failed("read the period's batches", failure);
        }
        return found;
    }

    /**
     * Keeps a batch if it isn't already.
     *
     * @param connection the connection
     * @param intake     the intake
     * @param batch      the batch
     * @param form       how it is declared
     * @param at         when it was first declared
     * @param units      its units, if known
     * @param documents  its documents, if known
     * @throws SQLException if it can't be kept
     */
    private void insertBatch(Connection connection, String intake,
            String batch, Form form, Instant at, Long units, Long documents)
            throws SQLException
    {
        try (PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO " + schema + "." + BATCHES
                        + " (intake, batch, form, declared_at, units,"
                        + " documents) VALUES (?, ?, ?, ?, ?, ?)"
                        + " ON CONFLICT DO NOTHING"))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setString(1, intake);
            statement.setString(2, batch);
            statement.setString(3, form.name());
            statement.setTimestamp(4, Timestamp.from(at));
            setLong(statement, 5, units);
            setLong(statement, 6, documents);
            statement.executeUpdate();
        }
    }

    /**
     * Sets a parameter that may be null.
     *
     * @param statement the statement
     * @param index     the parameter
     * @param value     the value; null for SQL null
     * @throws SQLException if it can't be set
     */
    private static void setLong(PreparedStatement statement, int index,
            Long value) throws SQLException
    {
        if (value == null)
        {
            statement.setNull(index, Types.BIGINT);
        }
        else
        {
            statement.setLong(index, value);
        }
    }

    /**
     * An error saying what couldn't be done, with the SQL state only.
     *
     * @param what    what was being done
     * @param failure the error
     * @return the error to throw
     */
    private static IllegalStateException failed(String what,
            SQLException failure)
    {
        return new IllegalStateException("Can't " + what + " ("
                + failure.getSQLState() + ")", failure);
    }
}
