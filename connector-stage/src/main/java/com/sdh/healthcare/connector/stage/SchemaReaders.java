/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/**
 * Lets the roles given {@code USAGE} on a stage's schema read one of its
 * tables (deploy/reference/postgres.sql, IDENTITY.md §2.3). With a role per
 * stage, the database's administrator says which other stage may look into
 * a schema by giving it {@code USAGE}; the stage, which owns its tables,
 * grants {@code SELECT} on those meant to be read when it makes them, and
 * nothing else. Where the roles all act as one, there is no such role and
 * nothing is granted.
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
               AND NOT has_table_privilege(a.grantee, ?, 'SELECT')""";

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
            statement.execute("GRANT SELECT ON " + table + " TO \""
                    + reader.replace("\"", "\"\"") + "\"");
        }
    }
}
