/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.audit;

import com.sdh.healthcare.connector.core.storage.SchemaChanges;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import javax.sql.DataSource;

/**
 * The audit journal's tables (HIPAA.md §3.1, audit controls), in a stage's
 * schema of the lease database, or in the lease table's when the stage has
 * none of its own:
 * <ul>
 * <li>{@code sdh_audit_chain}: one row per chain, a process's events, with
 *     the number and hash of its last entry written, and when it closed;
 * <li>{@code sdh_audit_event}: the entries;
 * <li>{@code sdh_audit_seal}: the stage's signatures over chain heads.
 * </ul>
 * Nothing in them is PHI: event names, allow-listed attributes, hashes and
 * signatures.
 *
 * @param schema the schema; null for the connection's default
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record AuditTables(String schema)
{

    /** The comment marking a role as the audit journals' reader. */
    public static final String AUDIT_READER = "sdh:audit-reader";

    /** A plain SQL identifier. */
    private static final Pattern IDENTIFIER =
            Pattern.compile("[a-z_][a-z0-9_]*");

    /**
     * Checks the schema's name.
     *
     * @throws IllegalArgumentException if it isn't a plain identifier
     */
    public AuditTables
    {
        if (schema != null && !IDENTIFIER.matcher(schema).matches())
        {
            throw new IllegalArgumentException("Invalid schema name");
        }
    }

    /**
     * The tables beside a lease table: in its schema, if its name has one.
     *
     * @param leaseTable the lease table's name, such as {@code sdh_lease}
     *                   or {@code landing.sdh_lease}
     * @return the tables
     */
    public static AuditTables besideLeaseTable(String leaseTable)
    {
        int dot = leaseTable.indexOf('.');
        return new AuditTables(dot < 0 ? null : leaseTable.substring(0, dot));
    }

    /**
     * The chains table, with its schema.
     *
     * @return its name
     */
    public String chains()
    {
        return qualified("sdh_audit_chain");
    }

    /**
     * The entries table, with its schema.
     *
     * @return its name
     */
    public String events()
    {
        return qualified("sdh_audit_event");
    }

    /**
     * The seals table, with its schema.
     *
     * @return its name
     */
    public String seals()
    {
        return qualified("sdh_audit_seal");
    }

    /**
     * The table of how far each chain is archived (DESIGN.md §12.3,
     * revision (jc)): apart from the chains', so archiving never holds up
     * the journal's writes.
     *
     * @return its qualified name
     */
    public String archived()
    {
        return qualified("sdh_audit_archived");
    }

    /**
     * The scope of the journal's archive: its schema.
     *
     * @return the schema; {@code public} if it has none
     */
    public String archiveScope()
    {
        return schema == null ? "public" : schema;
    }

    /**
     * Creates the tables if they aren't there.
     *
     * @param dataSource connections to the database
     * @param timeout    how long a statement may run, in seconds
     * @throws IllegalStateException if they can't be created
     */
    public void createIfMissing(DataSource dataSource, int timeout)
    {
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement())
        {
            statement.setQueryTimeout(timeout);
            if (schema != null)
            {
                SchemaChanges.apply(statement,
                        "CREATE SCHEMA IF NOT EXISTS " + schema);
            }
            statement.execute("""
                    CREATE TABLE IF NOT EXISTS %s (
                      chain_id   uuid        NOT NULL PRIMARY KEY,
                      source     text        NOT NULL,
                      pod        text        NOT NULL,
                      started_at timestamptz NOT NULL,
                      last_seq   bigint      NOT NULL,
                      last_hash  bytea       NOT NULL,
                      updated_at timestamptz NOT NULL,
                      closed_at  timestamptz
                    )""".formatted(chains()));
            statement.execute("""
                    CREATE TABLE IF NOT EXISTS %s (
                      chain_id   uuid        NOT NULL,
                      seq        bigint      NOT NULL,
                      at         timestamptz NOT NULL,
                      name       text        NOT NULL,
                      severity   text        NOT NULL,
                      attributes text        NOT NULL,
                      hash       bytea       NOT NULL,
                      PRIMARY KEY (chain_id, seq)
                    )""".formatted(events()));
            statement.execute("""
                    CREATE TABLE IF NOT EXISTS %s (
                      chain_id  uuid        NOT NULL,
                      seq       bigint      NOT NULL,
                      sealed_at timestamptz NOT NULL,
                      seal      text        NOT NULL,
                      PRIMARY KEY (chain_id, seq)
                    )""".formatted(seals()));
            statement.execute("""
                    CREATE TABLE IF NOT EXISTS %s (
                      chain_id     uuid        NOT NULL PRIMARY KEY,
                      archived_seq bigint      NOT NULL,
                      archived_at  timestamptz NOT NULL
                    )""".formatted(archived()));
            SchemaChanges.apply(statement,
                    "CREATE INDEX IF NOT EXISTS sdh_audit_event_at"
                    + " ON " + events() + " (at)");
            SchemaChanges.apply(statement, "CREATE INDEX IF NOT EXISTS"
                    + " sdh_audit_chain_updated ON " + chains()
                    + " (updated_at)");
            if (schema != null)
            {
                grantReaders(connection, statement, timeout);
            }
        }
        catch (SQLException failure)
        {
            throw new IllegalStateException(
                    "Could not create the audit tables", failure);
        }
    }

    /**
     * Lets the journal's readers read the events and their chains: each
     * role given the schema and marked {@value #AUDIT_READER} (by
     * {@code COMMENT ON ROLE}), which {@code postgres-layout.sql} makes for
     * the transform stage's access log, which reads every stage's journal
     * (ACCESS-LOG.md §6.1). No other role given the schema, such as the
     * stage before reading the registry, is let in. Never the seals or the
     * archive's marks, and never more than reading. Run at each start, so a
     * role given the schema later is let in at the next.
     *
     * @param connection the connection
     * @param statement  a statement on it
     * @param timeout    how long a statement may run, in seconds
     * @throws SQLException if the grants can't be made
     */
    private void grantReaders(Connection connection, Statement statement,
            int timeout) throws SQLException
    {
        for (String table : List.of(events(), chains()))
        {
            List<String> readers = new ArrayList<>();
            try (PreparedStatement query = connection.prepareStatement("""
                    SELECT r.rolname
                      FROM pg_namespace n
                     CROSS JOIN LATERAL aclexplode(n.nspacl) a
                      JOIN pg_roles r ON r.oid = a.grantee
                     WHERE n.nspname = ? AND a.privilege_type = 'USAGE'
                       AND a.grantee <> n.nspowner
                       AND shobj_description(r.oid, 'pg_authid') = ?
                       AND NOT has_table_privilege(a.grantee, ?, 'SELECT')"""))
            {
                query.setQueryTimeout(timeout);
                query.setString(1, schema);
                query.setString(2, AUDIT_READER);
                query.setString(3, table);
                try (ResultSet rows = query.executeQuery())
                {
                    while (rows.next())
                    {
                        readers.add(rows.getString(1));
                    }
                }
            }
            for (String reader : readers)
            {
                statement.execute("GRANT SELECT ON " + table + " TO \""
                        + reader.replace("\"", "\"\"") + "\"");
            }
        }
    }

    /**
     * A table's name, with the schema.
     *
     * @param table the table
     * @return {@code schema.table}, or the table alone
     */
    private String qualified(String table)
    {
        return schema == null ? table : schema + "." + table;
    }
}
