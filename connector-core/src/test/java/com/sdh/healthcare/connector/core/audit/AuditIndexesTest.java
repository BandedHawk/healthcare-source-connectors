/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.audit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.core.TestPostgres;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests the journal's indexes by item and record: that the lookup uses
 * them, and that a journal made without them is given them.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class AuditIndexesTest
{

    /** How many entries the tests' journals hold. */
    private static final int ENTRIES = 200_000;

    /** How many items, and records, a patient's lookup may name. */
    private static final int NAMED = 400;

    /** The database. */
    private final DataSource dataSource = TestPostgres.dataSource();

    /** A schema of each test's own. */
    private AuditTables tables;

    /** Creates the tests; JUnit runs each test on a new instance. */
    AuditIndexesTest()
    {
    }

    /** Picks a fresh schema, with the journal's tables. */
    @BeforeEach
    void setUp()
    {
        tables = new AuditTables("audit_"
                + UUID.randomUUID().toString().replace("-", "")
                        .substring(0, 12));
        tables.createIfMissing(dataSource, 30);
    }

    /**
     * A new journal has the indexes from the start, and the lookup's query
     * reads them, not the whole span.
     *
     * @throws SQLException if the database can't be read
     */
    @Test
    void theLookupUsesTheIndexesOfANewJournal() throws SQLException
    {
        fill();
        sql("ANALYZE " + tables.events());

        assertThat(valid()).containsExactly("sdh_audit_event_item",
                "sdh_audit_event_record");
        assertThat(plan()).contains("sdh_audit_event_item",
                "sdh_audit_event_record").doesNotContain("Seq Scan");
        assertThat(find()).isEqualTo(11);
    }

    /**
     * A journal with entries but no indexes, as after an upgrade, isn't
     * indexed by the start, which would hold up its writers, but after it.
     *
     * @throws SQLException if the database can't be read
     */
    @Test
    void indexesAJournalThatHasEntries() throws SQLException
    {
        withoutIndexes();
        tables.createIfMissing(dataSource, 30);
        assertThat(valid()).isEmpty();
        long before = find();

        assertThat(indexes().build()).isTrue();

        assertThat(valid()).hasSize(2);
        assertThat(plan()).contains("sdh_audit_event_item")
                .doesNotContain("Seq Scan");
        assertThat(find()).isEqualTo(before).isEqualTo(11);
        assertThat(indexes().build()).isTrue();
    }

    /**
     * What a build cut short left is dropped and built again.
     *
     * @throws SQLException if the database can't be read
     */
    @Test
    void replacesAnIndexLeftInvalid() throws SQLException
    {
        withoutIndexes();
        // A unique build fails on the entries that share an item, and
        // leaves its index invalid, as one whose connection is lost does.
        assertThatThrownBy(() -> sql("CREATE UNIQUE INDEX CONCURRENTLY"
                + " sdh_audit_event_item ON " + tables.events() + " (("
                + AuditTables.value("sdh.item_id") + "))"))
                .isInstanceOf(SQLException.class);
        assertThat(valid()).isEmpty();

        assertThat(indexes().build()).isTrue();

        assertThat(valid()).hasSize(2);
        assertThat(find()).isEqualTo(11);
    }

    /**
     * While another process is building, this one leaves it be, and
     * entries can still be written.
     *
     * @throws SQLException if the database can't be read
     */
    @Test
    void leavesABuildUnderWayAlone() throws SQLException
    {
        withoutIndexes();
        try (Connection other = dataSource.getConnection();
                Statement statement = other.createStatement())
        {
            other.setAutoCommit(false);
            statement.execute("LOCK TABLE " + tables.events()
                    + " IN SHARE UPDATE EXCLUSIVE MODE");

            assertThat(indexes().build()).isFalse();
            sql("INSERT INTO " + tables.events() + " VALUES ('"
                    + UUID.randomUUID() + "', 1, now(), 'n', 'INFO', '{}',"
                    + " '')");

            other.rollback();
            other.setAutoCommit(true);
        }
        assertThat(valid()).isEmpty();
        assertThat(indexes().build()).isTrue();
    }

    /**
     * Started, it builds them and lets its connections go, once; closing it
     * afterwards does no harm.
     *
     * @throws Exception if they aren't built in time
     */
    @Test
    void buildsThemInTheBackground() throws Exception
    {
        withoutIndexes();
        CompletableFuture<Void> released = new CompletableFuture<>();
        AtomicInteger times = new AtomicInteger();
        try (AuditIndexes indexes = new AuditIndexes(dataSource, tables, () ->
        {
            times.incrementAndGet();
            released.complete(null);
        }).start())
        {
            released.get(30, TimeUnit.SECONDS);
            assertThat(valid()).hasSize(2);
            assertThat(times).hasValue(1);
        }
    }

    /**
     * A builder on the tests' database.
     *
     * @return it
     */
    private AuditIndexes indexes()
    {
        return new AuditIndexes(dataSource, tables, () ->
        {
        });
    }

    /**
     * Fills the journal: ten entries an item, each but the item's first
     * naming a record of its own.
     *
     * @throws SQLException if it can't be written
     */
    private void fill() throws SQLException
    {
        sql("INSERT INTO " + tables.events() + " SELECT '"
                + UUID.randomUUID() + "', g, now(), 'sdh.audit.test',"
                + " 'INFO', CASE WHEN g % 10 = 0 THEN"
                + " '{\"sdh.item_id\":\"i' || g / 10 || '\"}' ELSE"
                + " '{\"sdh.item_id\":\"i' || g / 10"
                + " || '\",\"sdh.record_id\":\"r' || g || '\"}' END,"
                + " ''::bytea FROM generate_series(1, " + ENTRIES + ") g");
    }

    /**
     * A journal as a release without the indexes left it.
     *
     * @throws SQLException if it can't be made
     */
    private void withoutIndexes() throws SQLException
    {
        for (AuditTables.Index index : tables.lookups())
        {
            sql("DROP INDEX " + index.qualified());
        }
        fill();
    }

    /**
     * Looks for the entries about one item, of ten entries, and a record of
     * another.
     *
     * @return how many are found
     * @throws SQLException if the journal can't be read
     */
    private long find() throws SQLException
    {
        Instant now = Instant.now();
        return new AuditTrail(dataSource, tables, Duration.ofSeconds(30))
                .find(now.minusSeconds(3600), now.plusSeconds(3600),
                        Set.of("i7"), Set.of("r999"), found ->
                        {
                        });
    }

    /**
     * How the database would run the lookup's query for a patient of many
     * documents. One ID wouldn't do: without statistics on the IDs the
     * database uses the indexes for one, but takes hundreds to match most
     * of the journal, and reads it all.
     *
     * @return the plan
     * @throws SQLException if it can't be asked
     */
    private String plan() throws SQLException
    {
        String many = "ARRAY(SELECT '%s' || g FROM generate_series(1, "
                + NAMED + ") g)";
        String items = String.join(",", strings("SELECT unnest("
                + many.formatted("i") + ")"));
        String records = String.join(",", strings("SELECT unnest("
                + many.formatted("r") + ")"));
        return String.join("\n", strings("EXPLAIN "
                + AuditTrail.lookup(tables)
                        .replaceFirst("\\?", "now() - interval '1 hour'")
                        .replaceFirst("\\?", "now() + interval '1 hour'")
                        .replaceFirst("\\?", "'{" + items + "}'")
                        .replaceFirst("\\?", "'{" + records + "}'")));
    }

    /**
     * The lookup indexes that are there and valid.
     *
     * @return their names, sorted
     * @throws SQLException if the catalog can't be read
     */
    private Set<String> valid() throws SQLException
    {
        return new TreeSet<>(strings("""
                SELECT i.relname FROM pg_index x
                  JOIN pg_class i ON i.oid = x.indexrelid
                 WHERE x.indrelid = '%s'::regclass AND x.indisvalid
                   AND i.relname IN ('sdh_audit_event_item',
                                     'sdh_audit_event_record')"""
                .formatted(tables.events())));
    }

    /**
     * A query's first column.
     *
     * @param query the query
     * @return its values
     * @throws SQLException if it fails
     */
    private List<String> strings(String query) throws SQLException
    {
        List<String> found = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement();
                ResultSet rows = statement.executeQuery(query))
        {
            while (rows.next())
            {
                found.add(rows.getString(1));
            }
        }
        return found;
    }

    /**
     * Runs a statement.
     *
     * @param text the SQL
     * @throws SQLException if it fails
     */
    private void sql(String text) throws SQLException
    {
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement())
        {
            statement.execute(text);
        }
    }
}
