/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import com.sdh.healthcare.connector.core.audit.AuditTables;
import com.sdh.healthcare.connector.core.restrictions.RestrictionRegister;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Lets the roles given {@code USAGE} on a stage's schema read one of its
 * tables, or some of a table's columns (deploy/reference/postgres.sql,
 * IDENTITY.md §2.3). With a role per stage, the database's administrator
 * says which other stage may look into a schema by giving it {@code USAGE};
 * the stage, which owns its tables, grants {@code SELECT} on those meant to
 * be read when it makes them, and nothing else. A role marked as the audit
 * journals' reader ({@link AuditTables#AUDIT_READER}) is given the schema
 * for the journal alone, and one marked as the restrictions register's
 * ({@link RestrictionRegister#READER}) for the register alone: neither gets
 * anything here. Where the roles all act as
 * one, there is no such role and nothing is granted.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class SchemaReaders
{

    /**
     * The roles with {@code USAGE} on a schema, other than its owner, that
     * can't yet read a table.
     */
    private static final String READERS = """
            SELECT r.rolname
              FROM pg_namespace n
             CROSS JOIN LATERAL aclexplode(n.nspacl) a
              JOIN pg_roles r ON r.oid = a.grantee
             WHERE n.nspname = ? AND a.privilege_type = 'USAGE'
               AND a.grantee <> n.nspowner
               AND coalesce(shobj_description(r.oid, 'pg_authid'), '')
                   NOT IN ('""" + AuditTables.AUDIT_READER + "', '"
            + RestrictionRegister.READER + "')\n"
            + """
               AND NOT has_table_privilege(a.grantee, ?, 'SELECT')""";

    /**
     * The roles with {@code USAGE} on a schema, other than its owner, that
     * can't yet read one of a table's columns.
     */
    private static final String COLUMN_READERS = """
            SELECT r.rolname
              FROM pg_namespace n
             CROSS JOIN LATERAL aclexplode(n.nspacl) a
              JOIN pg_roles r ON r.oid = a.grantee
             WHERE n.nspname = ? AND a.privilege_type = 'USAGE'
               AND a.grantee <> n.nspowner
               AND coalesce(shobj_description(r.oid, 'pg_authid'), '')
                   NOT IN ('""" + AuditTables.AUDIT_READER + "', '"
            + RestrictionRegister.READER + "')\n"
            + """
               AND EXISTS (
                 SELECT 1 FROM unnest(?::text[]) c (name)
                  WHERE NOT has_column_privilege(a.grantee, ?, c.name,
                                                 'SELECT'))""";

    /** A plain SQL identifier, as a column granted must be. */
    private static final Pattern IDENTIFIER =
            Pattern.compile("[a-z_][a-z0-9_]*");

    /** Not created: holds the step. */
    private SchemaReaders()
    {
    }

    /**
     * Grants {@code SELECT} on a table to each role with {@code USAGE} on
     * its schema that can't read it yet.
     *
     * @param connection the connection
     * @param statement  a statement on it, its query timeout set
     * @param schema     the table's schema
     * @param table      the table, with its schema
     * @param timeout    the query's timeout, in seconds
     * @throws SQLException if the roles can't be read or a grant fails
     */
    public static void grant(Connection connection, Statement statement,
            String schema, String table, int timeout) throws SQLException
    {
        List<String> readers = new ArrayList<>();
        try (PreparedStatement query = connection.prepareStatement(READERS))
        {
            query.setQueryTimeout(timeout);
            query.setString(1, schema);
            query.setString(2, table);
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
            statement.execute("GRANT SELECT ON " + table + " TO "
                    + quoted(reader));
        }
    }

    /**
     * Grants {@code SELECT} on some of a table's columns, and no other, to
     * each role with {@code USAGE} on its schema that can't read them all
     * yet. A column it may read already stays so.
     *
     * @param connection the connection
     * @param statement  a statement on it, its query timeout set
     * @param schema     the table's schema
     * @param table      the table, with its schema
     * @param columns    the columns, each a plain identifier
     * @param timeout    the query's timeout, in seconds
     * @throws SQLException             if the roles can't be read or a
     *                                  grant fails
     * @throws IllegalArgumentException if there are no columns, or one
     *                                  isn't a plain identifier
     */
    public static void grant(Connection connection, Statement statement,
            String schema, String table, List<String> columns, int timeout)
            throws SQLException
    {
        if (columns.isEmpty())
        {
            throw new IllegalArgumentException("No columns to grant");
        }
        for (String column : columns)
        {
            if (!IDENTIFIER.matcher(column).matches())
            {
                throw new IllegalArgumentException("Invalid column name");
            }
        }
        List<String> readers = new ArrayList<>();
        try (PreparedStatement query = connection.prepareStatement(
                COLUMN_READERS))
        {
            query.setQueryTimeout(timeout);
            query.setString(1, schema);
            query.setArray(2, connection.createArrayOf("text",
                    columns.toArray()));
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
            statement.execute("GRANT SELECT (" + String.join(", ", columns)
                    + ") ON " + table + " TO " + quoted(reader));
        }
    }

    /**
     * A role's name, quoted as an identifier.
     *
     * @param role the name
     * @return it, quoted
     */
    private static String quoted(String role)
    {
        return "\"" + role.replace("\"", "\"\"") + "\"";
    }
}
