/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.core.accounting.AccountingCounts;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * Checks that deploy/reference/postgres-layout.sql makes the accounting
 * counts' table as the stages do, and brings one made by an earlier release
 * up to date (UPGRADES.md §3.20): a stage in the reference layout may not
 * add a column itself.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class AccountingLayoutTest
{
    /** The layout's statements that make the table and add its columns. */
    private static final Pattern STATEMENTS = Pattern.compile(
            "(?:CREATE TABLE IF NOT EXISTS|ALTER TABLE)"
                    + " :\"control_schema\"\\.sdh_accounting_count"
                    + "\\s+(?:\\(|ADD COLUMN)[^;]*;");

    /** Creates the tests; JUnit runs each test on a new instance. */
    AccountingLayoutTest()
    {
    }

    /**
     * A table without the columns added since gets them, and is then the
     * same as the one the code makes.
     *
     * @throws Exception if the layout can't be read or run
     */
    @Test
    void theLayoutMakesAndUpgradesTheCountsAsTheCodeDoes() throws Exception
    {
        String layout = Files.readString(Path.of("..", "deploy",
                "reference", "postgres-layout.sql"), StandardCharsets.UTF_8);
        String made = StageTestSupport.freshSchema();
        String laidOut = StageTestSupport.freshSchema();
        new AccountingCounts(StageTestSupport.database(), made)
                .createIfMissing();
        try (Connection connection = StageTestSupport.database()
                .getConnection();
                Statement statement = connection.createStatement())
        {
            statement.execute("CREATE SCHEMA IF NOT EXISTS " + laidOut);
            assertThat(run(statement, layout, laidOut)).isEqualTo(2);
            assertThat(columns(statement, laidOut))
                    .isEqualTo(columns(statement, made));
            statement.execute("ALTER TABLE " + AccountingCounts.table(laidOut)
                    + " DROP COLUMN undeclared, DROP COLUMN mismatched,"
                    + " DROP COLUMN purged");
            run(statement, layout, laidOut);
            assertThat(columns(statement, laidOut))
                    .isEqualTo(columns(statement, made));
        }
    }

    /**
     * Runs the layout's statements on the table.
     *
     * @param statement runs them
     * @param layout    the layout
     * @param schema    the schema to run them in
     * @return how many there were
     * @throws Exception if one fails
     */
    private static int run(Statement statement, String layout, String schema)
            throws Exception
    {
        int ran = 0;
        Matcher found = STATEMENTS.matcher(layout);
        while (found.find())
        {
            statement.execute(found.group().replace(":\"control_schema\"",
                    schema));
            ran++;
        }
        return ran;
    }

    /**
     * The table's columns, with their types and defaults.
     *
     * @param statement reads them
     * @param schema    its schema
     * @return them, by name
     * @throws Exception if they can't be read
     */
    private static Map<String, String> columns(Statement statement,
            String schema) throws Exception
    {
        Map<String, String> columns = new TreeMap<>();
        try (ResultSet rows = statement.executeQuery("SELECT column_name,"
                + " udt_name, is_nullable, column_default FROM"
                + " information_schema.columns WHERE table_schema = '"
                + schema + "' AND table_name = 'sdh_accounting_count'"))
        {
            while (rows.next())
            {
                columns.put(rows.getString(1), rows.getString(2) + " "
                        + rows.getString(3) + " " + rows.getString(4));
            }
        }
        return columns;
    }
}
