/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.core.audit.AuditTables;
import com.sdh.healthcare.connector.core.restrictions.RestrictionRegister;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link SchemaReaders}: the stage before, given the schema, reads
 * what it is meant to; a role marked as the audit journals' reader or the
 * restrictions register's, given the schema for that alone, reads none of
 * it (IDENTITY.md §2.3; LOCKBOX.md §6.1).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class SchemaReadersTest
{

    /** How many schemas have been handed out. */
    static final AtomicInteger SCHEMAS = new AtomicInteger();

    /** The database. */
    final DataSource database = StageTestSupport.POSTGRES
            .getPostgresDatabase();

    /** Creates the tests. */
    SchemaReadersTest()
    {
    }

    /** Only the unmarked role is let in, to the table and to the columns. */
    @Test
    void letsInTheStageBeforeAndNotTheMarkedReaders() throws SQLException
    {
        String schema = "schema_readers_" + SCHEMAS.incrementAndGet();
        String before = schema + "_before";
        String audit = schema + "_audit";
        String restrictions = schema + "_restrictions";
        String items = schema + ".stage_item";
        String records = schema + ".stage_record";
        try (Connection connection = database.getConnection();
             Statement statement = connection.createStatement())
        {
            statement.execute("CREATE SCHEMA " + schema);
            statement.execute("CREATE TABLE " + items + " (item_id uuid)");
            statement.execute("CREATE TABLE " + records
                    + " (stage text, item_id uuid, body bytea)");
            for (String role : List.of(before, audit, restrictions))
            {
                statement.execute("CREATE ROLE " + role + " NOLOGIN");
                statement.execute("GRANT USAGE ON SCHEMA " + schema + " TO "
                        + role);
            }
            statement.execute("COMMENT ON ROLE " + audit + " IS '"
                    + AuditTables.AUDIT_READER + "'");
            statement.execute("COMMENT ON ROLE " + restrictions + " IS '"
                    + RestrictionRegister.READER + "'");

            SchemaReaders.grant(connection, statement, schema, items, 10);
            SchemaReaders.grant(connection, statement, schema, records,
                    List.of("stage", "item_id"), 10);

            assertThat(ask(statement, "has_table_privilege('" + before
                    + "', '" + items + "', 'SELECT')")).isTrue();
            assertThat(ask(statement, "has_column_privilege('" + before
                    + "', '" + records + "', 'item_id', 'SELECT')"))
                    .isTrue();
            for (String marked : List.of(audit, restrictions))
            {
                assertThat(ask(statement, "has_table_privilege('" + marked
                        + "', '" + items + "', 'SELECT')")).as(marked)
                        .isFalse();
                assertThat(ask(statement, "has_column_privilege('" + marked
                        + "', '" + records + "', 'item_id', 'SELECT')"))
                        .as(marked).isFalse();
            }
        }
    }

    /**
     * Asks the database a yes-or-no question.
     *
     * @param statement  a statement
     * @param expression the expression
     * @return its answer
     * @throws SQLException if it can't be asked
     */
    static boolean ask(Statement statement, String expression)
            throws SQLException
    {
        try (ResultSet row = statement.executeQuery("SELECT " + expression))
        {
            row.next();
            return row.getBoolean(1);
        }
    }
}
