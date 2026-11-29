/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.sdh.healthcare.connector.core.storage.SchemaChanges;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.runtime.config.SettingsView;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * Records, at each start, what a stage's settings are, so a change made
 * outside a release leaves a trace in the audit trail (UPGRADES.md §3.5).
 *
 * <p>The settings are those the compliance profile reads, with the
 * values {@code GET /settings} hides removed first ({@link SettingsView}):
 * a secret's change isn't seen, which is the secret store's to audit. Each
 * setting's hash is kept in {@code sdh_settings_seen}, in the stage's own
 * schema, by scope and name. At each start the process audits
 * {@code settings.checked} with a digest of them all; when one differs
 * from the last start's, {@code settings.changed} names it (added,
 * changed or removed), never its value; and when one of those is a landing
 * intake's ({@code sdh.landing.}), {@code intake.changed} marks it for
 * review.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class SettingsLedger
{

    /** The settings that make a landing intake's identity. */
    static final String INTAKE_PREFIX = "sdh.landing.";

    /** A plain SQL identifier, for the schema. */
    private static final Pattern IDENTIFIER =
            Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,62}");

    /** How long a statement may run, in seconds. */
    private static final int TIMEOUT_SECONDS = 10;

    /**
     * The settings read at startup, with hidden values removed; null until
     * the compliance guard has run.
     */
    private static volatile SortedMap<String, String> started;

    /** Not instantiated: this class only has static methods. */
    private SettingsLedger()
    {
    }

    /**
     * What a start found.
     *
     * @param first   whether the scope had no settings recorded before
     * @param digest  the digest of every setting's hash, in hex
     * @param count   how many settings there are
     * @param changed the settings that differ from the last start's, by
     *                name, each {@code added}, {@code changed} or
     *                {@code removed}; empty on a first start
     */
    public record Changes(boolean first, String digest, int count,
            SortedMap<String, String> changed)
    {

        /**
         * Whether a landing intake's setting changed.
         *
         * @return true if one did
         */
        public boolean intake()
        {
            return changed.keySet().stream()
                    .anyMatch(name -> name.startsWith(INTAKE_PREFIX));
        }
    }

    /**
     * Keeps the settings read at startup, as the compliance guard read
     * them, with the values {@code GET /settings} hides removed.
     *
     * @param settings the settings, by name
     */
    static void remember(Map<String, String> settings)
    {
        started = new TreeMap<>(SettingsView.redacted(settings));
    }

    /**
     * Compares the settings read at startup with the last start's, records
     * them in their place, and audits what it found. Does nothing if the
     * compliance guard didn't run in this process.
     *
     * @param dataSource connections to the stage's database
     * @param schema     the stage's schema, as its audit journal's; null
     *                   for none
     * @param scope      the scope, such as {@code convert/<connector ID>}
     * @return what was found; null if the guard didn't run
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier
     * @throws IllegalStateException    if the database can't be read or
     *                                  written
     */
    public static Changes record(DataSource dataSource, String schema,
            String scope)
    {
        SortedMap<String, String> settings = started;
        if (settings == null)
        {
            return null;
        }
        Changes changes = record(dataSource, schema, scope, settings,
                Instant.now());
        audit(changes);
        return changes;
    }

    /**
     * Compares settings with the last start's, and records them in their
     * place.
     *
     * @param dataSource connections to the stage's database
     * @param schema     the stage's schema; null for none
     * @param scope      the scope
     * @param settings   the settings, hidden values removed
     * @param now        the time now
     * @return what was found
     * @throws IllegalArgumentException if the schema isn't a plain
     *                                  identifier
     * @throws IllegalStateException    if the database can't be read or
     *                                  written
     */
    public static Changes record(DataSource dataSource, String schema,
            String scope, SortedMap<String, String> settings, Instant now)
    {
        if (schema != null && !IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException("Invalid schema name");
        }
        String table = (schema == null ? "" : schema + ".")
                + "sdh_settings_seen";
        SortedMap<String, byte[]> hashes = new TreeMap<>();
        settings.forEach((name, value) -> hashes.put(name,
                sha256(name + "\0" + value)));
        try (Connection connection = dataSource.getConnection())
        {
            createIfMissing(connection, schema, table);
            connection.setAutoCommit(false);
            try
            {
                Map<String, byte[]> before = seen(connection, table, scope);
                SortedMap<String, String> changed = new TreeMap<>();
                hashes.forEach((name, hash) ->
                {
                    byte[] was = before.get(name);
                    if (was == null)
                    {
                        changed.put(name, "added");
                    }
                    else if (!MessageDigest.isEqual(was, hash))
                    {
                        changed.put(name, "changed");
                    }
                });
                before.keySet().stream()
                        .filter(name -> !hashes.containsKey(name))
                        .forEach(name -> changed.put(name, "removed"));
                write(connection, table, scope, hashes, changed, now);
                connection.commit();
                boolean first = before.isEmpty();
                return new Changes(first, digest(hashes), hashes.size(),
                        first ? new TreeMap<>() : changed);
            }
            catch (SQLException | RuntimeException failure)
            {
                connection.rollback();
                throw failure;
            }
            finally
            {
                connection.setAutoCommit(true);
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "The settings ledger can't be read or written", failure);
        }
    }

    /**
     * Audits what a start found.
     *
     * @param changes what was found
     */
    static void audit(Changes changes)
    {
        Telemetry telemetry = Telemetry.get();
        telemetry.audit("settings.checked",
                Fields.of(Attr.SETTINGS_DIGEST, changes.digest())
                        .with(Attr.COUNT, changes.count())
                        .with(Attr.OUTCOME, changes.first() ? "first"
                                : changes.changed().isEmpty() ? "same"
                                        : "changed"));
        changes.changed().forEach((name, how) ->
                telemetry.auditWarn("settings.changed",
                        Fields.of(Attr.SETTING, name)
                                .with(Attr.OUTCOME, how)));
        if (changes.intake())
        {
            telemetry.auditWarn("intake.changed", Fields.of(Attr.COUNT,
                    changes.changed().keySet().stream().filter(
                            name -> name.startsWith(INTAKE_PREFIX)).count()));
        }
    }

    /**
     * Creates the schema and table if they aren't there.
     *
     * @param connection the connection
     * @param schema     the schema; null for none
     * @param table      the table, qualified
     * @throws SQLException if they can't be made
     */
    private static void createIfMissing(Connection connection, String schema,
            String table) throws SQLException
    {
        try (Statement statement = connection.createStatement())
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            if (schema != null)
            {
                SchemaChanges.apply(statement,
                        "CREATE SCHEMA IF NOT EXISTS " + schema);
            }
            statement.execute("""
                    CREATE TABLE IF NOT EXISTS %s (
                      scope   text        NOT NULL,
                      name    text        NOT NULL,
                      hash    bytea       NOT NULL,
                      seen_at timestamptz NOT NULL,
                      PRIMARY KEY (scope, name)
                    )""".formatted(table));
        }
    }

    /**
     * The hashes the last start recorded.
     *
     * @param connection the connection, in a transaction
     * @param table      the table
     * @param scope      the scope
     * @return them, by name
     * @throws SQLException if they can't be read
     */
    private static Map<String, byte[]> seen(Connection connection,
            String table, String scope) throws SQLException
    {
        Map<String, byte[]> seen = new HashMap<>();
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT name, hash FROM " + table + " WHERE scope = ?"))
        {
            statement.setQueryTimeout(TIMEOUT_SECONDS);
            statement.setString(1, scope);
            try (ResultSet rows = statement.executeQuery())
            {
                while (rows.next())
                {
                    seen.put(rows.getString(1), rows.getBytes(2));
                }
            }
        }
        return seen;
    }

    /**
     * Records the hashes in place of the last start's: those changed or
     * added written, those removed deleted.
     *
     * @param connection the connection, in a transaction
     * @param table      the table
     * @param scope      the scope
     * @param hashes     the hashes now, by name
     * @param changed    what changed, by name
     * @param now        the time now
     * @throws SQLException if they can't be written
     */
    private static void write(Connection connection, String table,
            String scope, SortedMap<String, byte[]> hashes,
            SortedMap<String, String> changed, Instant now)
            throws SQLException
    {
        try (PreparedStatement delete = connection.prepareStatement(
                "DELETE FROM " + table + " WHERE scope = ? AND name = ?");
                PreparedStatement insert = connection.prepareStatement(
                        "INSERT INTO " + table + " (scope, name, hash,"
                                + " seen_at) VALUES (?, ?, ?, ?)"))
        {
            delete.setQueryTimeout(TIMEOUT_SECONDS);
            insert.setQueryTimeout(TIMEOUT_SECONDS);
            for (String name : changed.keySet())
            {
                delete.setString(1, scope);
                delete.setString(2, name);
                delete.addBatch();
                byte[] hash = hashes.get(name);
                if (hash != null)
                {
                    insert.setString(1, scope);
                    insert.setString(2, name);
                    insert.setBytes(3, hash);
                    insert.setTimestamp(4, Timestamp.from(now));
                    insert.addBatch();
                }
            }
            delete.executeBatch();
            insert.executeBatch();
        }
    }

    /**
     * The digest of every setting's hash, in name order.
     *
     * @param hashes the hashes, by name
     * @return the digest, in hex
     */
    private static String digest(SortedMap<String, byte[]> hashes)
    {
        MessageDigest digest = sha256();
        hashes.forEach((name, hash) ->
        {
            digest.update(name.getBytes(UTF_8));
            digest.update((byte) 0);
            digest.update(hash);
        });
        return HexFormat.of().formatHex(digest.digest());
    }

    /**
     * The SHA-256 of a text.
     *
     * @param text the text
     * @return its hash
     */
    private static byte[] sha256(String text)
    {
        return sha256().digest(text.getBytes(UTF_8));
    }

    /**
     * A SHA-256 digest.
     *
     * @return it
     */
    private static MessageDigest sha256()
    {
        try
        {
            return MessageDigest.getInstance("SHA-256");
        }
        catch (NoSuchAlgorithmException missing)
        {
            throw new IllegalStateException(missing);
        }
    }
}
