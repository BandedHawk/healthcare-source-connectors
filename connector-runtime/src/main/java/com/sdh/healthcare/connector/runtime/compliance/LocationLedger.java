/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.sdh.healthcare.connector.core.storage.SchemaChanges;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeSet;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * Where each of a pipeline's processes keeps its data, and the boundary it
 * runs under (docs/security/DATA-BOUNDARY.md, B1 and B6): one row a stage
 * and part in {@code <schema>.sdh_data_location}, in the pipeline's shared
 * control schema. A stage writes its own row; every stage reads them all,
 * to report where the pipeline's data is and to find stages whose
 * boundaries differ.
 *
 * <p>A row names hosts, buckets, keys, regions and settings: no PHI, and
 * never a setting's value.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class LocationLedger
{

    /** The setting that names the pipeline's shared control schema. */
    public static final String SCHEMA = "sdh.control.shared-schema";

    /**
     * How long after it was last seen a process still counts as running.
     */
    static final Duration CURRENT = Duration.ofHours(1);

    /** A schema name: a plain identifier, as it is put in the SQL. */
    private static final Pattern IDENTIFIER =
            Pattern.compile("[a-z_][a-z0-9_]{0,62}");

    /** How long a statement may run, in seconds. */
    private static final int TIMEOUT_SECONDS = 10;

    /** Writes and reads the destinations. */
    private static final JsonMapper JSON = JsonMapper.builder().build();

    /** The destinations' type, as read. */
    private static final TypeReference<List<Map<String, Object>>> LISTED =
            new TypeReference<>()
            {
            };

    /** The database holding the shared schema. */
    private final DataSource dataSource;

    /** The table, with its schema. */
    private final String table;

    /**
     * A process of a pipeline, as last seen.
     *
     * @param scope        the stage and its connector, such as
     *                     {@code convert/<connector ID>}
     * @param part         {@code worker} or {@code control}
     * @param boundary     the regions and countries allowed, sorted; empty
     *                     if no boundary is set
     * @param askedAt      when the cloud provider was last asked; null if
     *                     it wasn't
     * @param seenAt       when the process last wrote the row
     * @param current      whether that was within the hour
     * @param destinations where its data goes, as
     *                     {@link #describe(DataBoundary)} gives it
     */
    public record Row(String scope, String part, List<String> boundary,
            Instant askedAt, Instant seenAt, boolean current,
            List<Map<String, Object>> destinations)
    {
    }

    /**
     * Reads and writes the rows of a schema.
     *
     * @param dataSource the database
     * @param schema     the pipeline's shared control schema
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier
     */
    public LocationLedger(DataSource dataSource, String schema)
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
    private static String table(String schema)
    {
        if (!IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException(
                    SCHEMA + " must be a plain SQL name");
        }
        return schema + ".sdh_data_location";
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
                  scope        text        NOT NULL,
                  part         text        NOT NULL,
                  boundary     text        NOT NULL,
                  asked_at     timestamptz,
                  seen_at      timestamptz NOT NULL,
                  destinations text        NOT NULL,
                  PRIMARY KEY (scope, part)
                )""".formatted(table(schema));
    }

    /**
     * Makes the schema and the table if they aren't there and this login
     * may. Where the reference layout made them, nothing is run.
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
            SchemaChanges.apply(statement, ddl(schema));
        }
        catch (SQLException failure)
        {
            throw failed("make the locations table", failure);
        }
    }

    /**
     * Keeps a process's row, in place of its last, seen now by the
     * database's clock.
     *
     * @param scope    the stage and its connector
     * @param part     {@code worker} or {@code control}
     * @param boundary where its data goes, and the boundary
     * @param askedAt  when the provider was last asked; null if it wasn't
     * @throws IllegalStateException if it can't be written
     */
    public void put(String scope, String part, DataBoundary boundary,
            Instant askedAt)
    {
        String sql = "INSERT INTO " + table + " (scope, part, boundary,"
                + " asked_at, destinations, seen_at)"
                + " VALUES (?, ?, ?, ?, ?, now())"
                + " ON CONFLICT (scope, part) DO UPDATE SET"
                + " boundary = EXCLUDED.boundary,"
                + " asked_at = EXCLUDED.asked_at,"
                + " destinations = EXCLUDED.destinations,"
                + " seen_at = EXCLUDED.seen_at";
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setString(1, scope);
            statement.setString(2, part);
            statement.setString(3, String.join(",",
                    new TreeSet<>(boundary.allowed())));
            statement.setTimestamp(4, askedAt == null ? null
                    : Timestamp.from(askedAt));
            statement.setString(5, JSON.writeValueAsString(
                    describe(boundary)));
            statement.executeUpdate();
        }
        catch (SQLException failure)
        {
            throw failed("keep the locations", failure);
        }
        catch (JsonProcessingException failure)
        {
            throw new IllegalStateException("Can't write the locations",
                    failure);
        }
    }

    /**
     * Every process's row.
     *
     * @return them, by stage and part
     * @throws IllegalStateException if they can't be read
     */
    public List<Row> all()
    {
        List<Row> rows = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT scope, part, boundary, asked_at, seen_at,"
                                + " seen_at > now() - make_interval(secs"
                                + " => ?), destinations FROM " + table
                                + " ORDER BY scope, part"))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setDouble(1, CURRENT.toSeconds());
            try (ResultSet found = statement.executeQuery())
            {
                while (found.next())
                {
                    String boundary = found.getString(3);
                    Timestamp asked = found.getTimestamp(4);
                    rows.add(new Row(found.getString(1), found.getString(2),
                            boundary.isEmpty() ? List.of()
                                    : List.of(boundary.split(",")),
                            asked == null ? null : asked.toInstant(),
                            found.getTimestamp(5).toInstant(),
                            found.getBoolean(6),
                            JSON.readValue(found.getString(7), LISTED)));
                }
            }
        }
        catch (SQLException failure)
        {
            throw failed("read the locations", failure);
        }
        catch (JsonProcessingException failure)
        {
            throw new IllegalStateException("Can't read the locations",
                    failure);
        }
        return rows;
    }

    /**
     * How many boundaries the processes now running have between them: one
     * if all have the same, or none has any.
     *
     * @param rows the processes
     * @return how many; none set counts as one
     */
    public static int boundaries(List<Row> rows)
    {
        return (int) rows.stream().filter(Row::current).map(Row::boundary)
                .distinct().count();
    }

    /**
     * Where a process's data goes: each destination, where it is, how that
     * is known, how it stands to the boundary, what goes there, and the
     * settings that name it.
     *
     * @param boundary the boundary and destinations
     * @return the destinations, by name and location
     */
    public static List<Map<String, Object>> describe(DataBoundary boundary)
    {
        return boundary.destinations().stream()
                .sorted(Comparator.comparing(DataBoundary.Destination::id)
                        .thenComparing(each -> each.location() == null ? ""
                                : each.location().name()))
                .map(each ->
                {
                    Map<String, Object> told = new LinkedHashMap<>();
                    told.put("destination", each.id());
                    told.put("location", each.location() == null ? null
                            : each.location().name());
                    told.put("country", each.location() == null ? null
                            : each.location().country());
                    told.put("known", each.source().name()
                            .toLowerCase(Locale.ROOT));
                    told.put("standing", boundary.standing(each));
                    told.put("data", each.data());
                    told.put("basis", each.crossing() == null ? null
                            : each.crossing().basis());
                    told.put("copiesTold", !boundary.unanswered(each.id()));
                    told.put("settings", each.settings());
                    return told;
                }).toList();
    }

    /**
     * The failure to throw for a statement's.
     *
     * @param what    what couldn't be done
     * @param failure why
     * @return the failure, naming the SQL state only
     */
    private static IllegalStateException failed(String what,
            SQLException failure)
    {
        return new IllegalStateException("Can't " + what + " ("
                + failure.getSQLState() + ")", failure);
    }
}
