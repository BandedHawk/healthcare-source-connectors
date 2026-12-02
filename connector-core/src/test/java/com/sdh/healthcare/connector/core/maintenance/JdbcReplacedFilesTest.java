/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.maintenance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.core.TestPostgres;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDate;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link JdbcReplacedFiles}: when a held file can go
 * (DESIGN.md (hk)).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class JdbcReplacedFilesTest
{

    /** The table's name in the store. */
    static final String TABLE = "cat.ns.split_records";

    /** Connections to the test database. */
    DataSource dataSource;

    /** This test's schema. */
    String schema = "s_" + UUID.randomUUID().toString().replace("-", "");

    /** The stage after's registry schema. */
    String next = "n_" + UUID.randomUUID().toString().replace("-", "");

    /** Creates the tests; JUnit runs each test on a new instance. */
    JdbcReplacedFilesTest()
    {
    }

    /** Takes the test database. */
    @BeforeEach
    void setUp()
    {
        dataSource = TestPostgres.dataSource();
    }

    /**
     * A store with a hold and a longest hold.
     *
     * @param takenUp who reads the table next
     * @param hold    the least a file is held
     * @param maxHold the most
     * @return the store, its tables made
     */
    JdbcReplacedFiles store(JdbcReplacedFiles.TakenUp takenUp, Duration hold,
            Duration maxHold)
    {
        return new JdbcReplacedFiles(dataSource, schema, takenUp, hold,
                maxHold, Duration.ofSeconds(10)).createTablesIfMissing();
    }

    /**
     * Makes the stage after's records registry, as far as the store reads
     * it.
     *
     * @throws SQLException if it can't be made
     */
    void nextRegistry() throws SQLException
    {
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement())
        {
            statement.execute("CREATE SCHEMA " + next);
            statement.execute("CREATE TABLE " + next + ".stage_record ("
                    + " stage text NOT NULL, item_id uuid NOT NULL,"
                    + " record_id text NOT NULL, state text NOT NULL,"
                    + " PRIMARY KEY (stage, item_id, record_id))");
        }
    }

    /**
     * Notes a record in the stage after's registry.
     *
     * @param stage  the stage
     * @param record the record
     * @param state  its state there
     * @throws SQLException if it can't be written
     */
    void taken(String stage, ReplacedFiles.RecordKey record, String state)
            throws SQLException
    {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement upsert = connection.prepareStatement(
                        "INSERT INTO " + next + ".stage_record VALUES"
                        + " (?, ?, ?, ?) ON CONFLICT (stage, item_id,"
                        + " record_id) DO UPDATE SET state = EXCLUDED.state"))
        {
            upsert.setString(1, stage);
            upsert.setObject(2, record.itemId());
            upsert.setString(3, record.recordId());
            upsert.setString(4, state);
            upsert.executeUpdate();
        }
    }

    /**
     * A file is held until the stage after has taken up every record in
     * it: not while one is unread or only claimed, and not for records of
     * another stage's.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void holdsAFileUntilTheStageAfterHasTakenUpEveryRecord()
            throws Exception
    {
        nextRegistry();
        ReplacedFiles.RecordKey one = new ReplacedFiles.RecordKey(
                UUID.randomUUID(), "r1");
        ReplacedFiles.RecordKey two = new ReplacedFiles.RecordKey(
                UUID.randomUUID(), "r2");
        JdbcReplacedFiles store = store(
                JdbcReplacedFiles.TakenUp.records(next, "convert"),
                Duration.ZERO, Duration.ofDays(30));
        store.hold(TABLE, List.of(new ReplacedFiles.Replaced("s3://b/f1",
                LocalDate.of(2026, 12, 1), Set.of(one, two))));

        assertThat(store.held(TABLE, List.of("s3://b/f1", "s3://b/f2")))
                .containsExactly("s3://b/f1");
        assertThat(store.releasable(TABLE)).isEmpty();
        taken("convert", one, "SENT");
        taken("transform", two, "SENT");
        assertThat(store.releasable(TABLE)).isEmpty();
        taken("convert", two, "CLAIMED");
        assertThat(store.releasable(TABLE)).isEmpty();
        taken("convert", two, "STORED");
        assertThat(store.releasable(TABLE)).containsExactly("s3://b/f1");

        store.released(TABLE, List.of("s3://b/f1"));
        assertThat(store.held(TABLE, List.of("s3://b/f1"))).isEmpty();
        assertThat(store.all(TABLE)).isEmpty();
    }

    /**
     * Taken up or not, a file is held the floor; and held the longest
     * hold, it goes whether taken up or not, as the queue no longer has a
     * message naming it.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void holdsTheFloorAtLeastAndTheLongestHoldAtMost() throws Exception
    {
        nextRegistry();
        ReplacedFiles.RecordKey one = new ReplacedFiles.RecordKey(
                UUID.randomUUID(), "r1");
        JdbcReplacedFiles floor = store(
                JdbcReplacedFiles.TakenUp.records(next, "convert"),
                Duration.ofHours(1), Duration.ofDays(30));
        floor.hold(TABLE, List.of(new ReplacedFiles.Replaced("s3://b/f1",
                null, Set.of(one))));
        taken("convert", one, "SENT");
        assertThat(floor.releasable(TABLE)).isEmpty();

        JdbcReplacedFiles longest = store(
                JdbcReplacedFiles.TakenUp.records(next, "convert"),
                Duration.ZERO, Duration.ZERO);
        longest.hold(TABLE, List.of(new ReplacedFiles.Replaced("s3://b/f2",
                null, Set.of(new ReplacedFiles.RecordKey(UUID.randomUUID(),
                        "unread")))));
        assertThat(longest.releasable(TABLE))
                .containsExactlyInAnyOrder("s3://b/f1", "s3://b/f2");
    }

    /**
     * With no stage after, or its registry not made yet, the floor and the
     * longest hold are all there is.
     */
    @Test
    void holdsForTheFloorWithNoStageAfterAndTheLongestWithoutItsRegistry()
    {
        JdbcReplacedFiles none = store(JdbcReplacedFiles.TakenUp.none(),
                Duration.ZERO, Duration.ofDays(30));
        none.hold(TABLE, List.of(new ReplacedFiles.Replaced("s3://b/f1",
                null, Set.of())));
        assertThat(none.wantsRecords()).isFalse();
        assertThat(none.releasable(TABLE)).containsExactly("s3://b/f1");

        JdbcReplacedFiles missing = store(
                JdbcReplacedFiles.TakenUp.records(next, "convert"),
                Duration.ZERO, Duration.ofDays(30));
        assertThat(missing.wantsRecords()).isTrue();
        assertThat(missing.releasable(TABLE)).isEmpty();
    }

    /**
     * Retention and erasure find the held files they must delete: those of
     * the days deleted, or all of a table's.
     */
    @Test
    void findsTheHeldFilesOfTheDaysRetentionDeletesAndAllOfATable()
    {
        JdbcReplacedFiles store = store(JdbcReplacedFiles.TakenUp.none(),
                Duration.ofDays(1), Duration.ofDays(30));
        store.hold(TABLE, List.of(
                new ReplacedFiles.Replaced("s3://b/old", LocalDate.of(2026,
                        11, 20), Set.of()),
                new ReplacedFiles.Replaced("s3://b/new", LocalDate.of(2026,
                        12, 1), Set.of())));
        store.hold("cat.ns.records", List.of(new ReplacedFiles.Replaced(
                "s3://b/other", LocalDate.of(2026, 11, 20), Set.of())));

        assertThat(store.before(TABLE, LocalDate.of(2026, 11, 25)))
                .containsExactly("s3://b/old");
        assertThat(store.all(TABLE))
                .containsExactlyInAnyOrder("s3://b/old", "s3://b/new");
        assertThat(store.releasable(TABLE)).isEmpty();
    }

    /** A hold the wrong way round, or a schema that isn't plain, is refused. */
    @Test
    void refusesAHoldLongerThanItsLongestOrAnOddSchema()
    {
        assertThatThrownBy(() -> new JdbcReplacedFiles(dataSource, schema,
                JdbcReplacedFiles.TakenUp.none(), Duration.ofDays(2),
                Duration.ofDays(1), Duration.ofSeconds(10)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new JdbcReplacedFiles(dataSource, "a;b",
                JdbcReplacedFiles.TakenUp.none(), Duration.ZERO,
                Duration.ofDays(1), Duration.ofSeconds(10)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> JdbcReplacedFiles.TakenUp.records("a;b",
                "convert")).isInstanceOf(IllegalArgumentException.class);
    }
}
