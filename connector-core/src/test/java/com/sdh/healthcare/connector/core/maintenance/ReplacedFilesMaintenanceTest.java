/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.maintenance;

import static com.sdh.healthcare.connector.contract.table.RecordsTable.INGESTED_AT;
import static com.sdh.healthcare.connector.core.maintenance.TableMaintenanceTest.OLD_DAY;
import static com.sdh.healthcare.connector.core.maintenance.TableMaintenanceTest.RECENT_DAY;
import static com.sdh.healthcare.connector.core.maintenance.TableMaintenanceTest.files;
import static com.sdh.healthcare.connector.core.maintenance.TableMaintenanceTest.rows;
import static com.sdh.healthcare.connector.core.maintenance.TableMaintenanceTest.settings;
import static com.sdh.healthcare.connector.core.maintenance.TableMaintenanceTest.snapshots;
import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.core.LocalFileIO;
import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.core.checkpoint.FencedCommitter;
import com.sdh.healthcare.connector.core.checkpoint.LeaseToken;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.storage.IngestTables;
import com.sdh.healthcare.connector.core.storage.RecordBatchWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import javax.crypto.KeyGenerator;
import javax.sql.DataSource;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests for the files compaction replaced, held past their snapshots'
 * expiry for the stage after (DESIGN.md (hk)), and for the shorter
 * snapshot retention they allow.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ReplacedFilesMaintenanceTest
{

    /** The stage after's name in its registry. */
    static final String NEXT = "transform";

    /** The warehouse directory. */
    @TempDir
    Path warehouse;

    /** The catalog, on the shared test Postgres. */
    JdbcCatalog catalog;

    /** A namespace of the test's own. */
    String namespace = "ns_" + UUID.randomUUID().toString().replace("-", "");

    /** The stage's registry schema, where the held files are noted. */
    String schema = "s_" + UUID.randomUUID().toString().replace("-", "");

    /** The stage after's registry schema. */
    String next = "n_" + UUID.randomUUID().toString().replace("-", "");

    /** The data keys' KEK. */
    AesKeyWrapProvider keys;

    /** The committer. */
    FencedCommitter committer;

    /** Connections to the test database. */
    DataSource dataSource;

    /** Creates the tests; JUnit runs each test on a new instance. */
    ReplacedFilesMaintenanceTest()
    {
    }

    /**
     * Creates the catalog, a KEK, the committer and the stage after's
     * registry.
     *
     * @throws Exception if they can't be made
     */
    @BeforeEach
    void setUp() throws Exception
    {
        catalog = new JdbcCatalog();
        catalog.initialize(
                "jdbc_" + UUID.randomUUID().toString().replace("-", ""),
                Map.of(CatalogProperties.URI, TestPostgres.jdbcUrl(),
                        CatalogProperties.WAREHOUSE_LOCATION,
                        warehouse.toString(),
                        CatalogProperties.FILE_IO_IMPL,
                        LocalFileIO.class.getName(),
                        "jdbc.schema-version", "V1"));
        KeyGenerator generator = KeyGenerator.getInstance("AES");
        generator.init(256);
        keys = new AesKeyWrapProvider(Map.of("k", generator.generateKey()));
        committer = new FencedCommitter(new LeaseToken()
        {
            @Override
            public long epoch()
            {
                return 1;
            }

            @Override
            public void checkHeld()
            {
            }
        });
        dataSource = TestPostgres.dataSource();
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
     * The records table, established for the committer.
     *
     * @return the table
     */
    Table records()
    {
        Table table = IngestTables.records(catalog, namespace);
        committer.establish(table);
        return table;
    }

    /**
     * Commits one small data file of records ingested on a day, as one
     * item.
     *
     * @param table the records table
     * @param day   the ingestion time
     * @param rows  the number of records
     */
    void batch(Table table, Instant day, int rows)
    {
        RecordBatchWriter writer = new RecordBatchWriter(table, keys, "k",
                new RecordIds(new byte[32]), day);
        UUID item = UUID.randomUUID();
        for (int index = 0; index < rows; index++)
        {
            writer.add(new RecordBatchWriter.RecordInput(item, index,
                    index * 10L, "csv",
                    ("row-" + index + "-" + item).getBytes()));
        }
        DataFile dataFile = writer.finish();
        committer.commit(table, transaction -> transaction.newFastAppend()
                .appendFile(dataFile).commit());
    }

    /**
     * The held files' store, held no floor, until the stage after takes
     * them up.
     *
     * @return the store
     */
    JdbcReplacedFiles store()
    {
        return new JdbcReplacedFiles(dataSource, schema,
                JdbcReplacedFiles.TakenUp.records(next, NEXT), Duration.ZERO,
                Duration.ofDays(30), Duration.ofSeconds(10))
                .createTablesIfMissing();
    }

    /**
     * Maintenance holding replaced files, expiring every snapshot but the
     * current one, compacting three or more small files.
     *
     * @param replaced the store
     * @return the maintenance
     */
    TableMaintenance maintenance(ReplacedFiles replaced)
    {
        return new TableMaintenance(committer, settings(Duration.ZERO, 1, 3,
                8L << 30, Duration.ZERO), Clock.systemUTC(), replaced);
    }

    /**
     * Notes every record of the table as taken up by the stage after.
     *
     * @param table the table
     * @throws IOException  if it can't be read
     * @throws SQLException if the registry can't be written
     */
    void takeUpAll(Table table) throws IOException, SQLException
    {
        table.refresh();
        try (Connection connection = dataSource.getConnection();
                PreparedStatement insert = connection.prepareStatement(
                        "INSERT INTO " + next + ".stage_record VALUES"
                        + " (?, ?, ?, 'SENT') ON CONFLICT DO NOTHING");
                CloseableIterable<Record> scan =
                        IcebergGenerics.read(table).build())
        {
            for (Record row : scan)
            {
                insert.setString(1, NEXT);
                insert.setObject(2, row.getField("item_id"));
                insert.setString(3, (String) row.getField("record_id"));
                insert.executeUpdate();
            }
        }
    }

    /**
     * Whether each file is still in storage.
     *
     * @param files the files
     * @return the locations of those there
     */
    static Set<String> present(List<DataFile> files)
    {
        Set<String> there = new HashSet<>();
        for (DataFile file : files)
        {
            if (Files.exists(Path.of(file.location())))
            {
                there.add(file.location());
            }
        }
        return there;
    }

    /**
     * The files compaction replaced stay in storage after every snapshot
     * naming them expires, and orphan cleanup leaves them, until the stage
     * after has taken up their records; then they go.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void holdsReplacedFilesPastExpiryUntilTheStageAfterTakesThemUp()
            throws Exception
    {
        Table table = records();
        for (int index = 0; index < 4; index++)
        {
            batch(table, RECENT_DAY, 3);
        }
        Set<String> before = rows(table);
        List<DataFile> small = files(table);
        JdbcReplacedFiles replaced = store();

        TableMaintenance.Report report = maintenance(replaced)
                .run(table, INGESTED_AT, Optional.empty(), true);

        assertThat(report.compactedFiles()).isEqualTo(4);
        assertThat(snapshots(table)).isEqualTo(1);
        assertThat(rows(table)).isEqualTo(before);
        assertThat(report.orphansDeleted()).isZero();
        assertThat(report.releasedFiles()).isZero();
        // Unreferenced, but held: neither expiry nor orphan cleanup took
        // them.
        assertThat(present(small)).hasSize(4);
        assertThat(replaced.all(table.name())).hasSize(4);

        takeUpAll(table);
        maintenance(replaced).expireSnapshots(table);

        assertThat(present(small)).isEmpty();
        assertThat(replaced.all(table.name())).isEmpty();
        assertThat(rows(table)).isEqualTo(before);
    }

    /**
     * A file the stage after has read only part of stays.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void keepsAReplacedFileWhileAnyRecordInItIsUnread() throws Exception
    {
        Table table = records();
        for (int index = 0; index < 3; index++)
        {
            batch(table, RECENT_DAY, 2);
        }
        List<DataFile> small = files(table);
        JdbcReplacedFiles replaced = store();
        maintenance(replaced).run(table, INGESTED_AT, Optional.empty(),
                false);
        takeUpAll(table);
        // One record taken back to a claim, as by a pod that stopped.
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement())
        {
            statement.executeUpdate("UPDATE " + next + ".stage_record SET"
                    + " state = 'CLAIMED' WHERE ctid IN (SELECT ctid FROM "
                    + next + ".stage_record LIMIT 1)");
        }

        maintenance(replaced).expireSnapshots(table);

        assertThat(present(small)).hasSize(1);
        assertThat(replaced.all(table.name())).hasSize(1);
    }

    /**
     * A purge or a re-key deletes every held file at once, as one may hold
     * the item, or a key wrapped with the old KEK.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void deletesEveryHeldFileWithAPurge() throws Exception
    {
        Table table = records();
        for (int index = 0; index < 3; index++)
        {
            batch(table, RECENT_DAY, 2);
        }
        List<DataFile> small = files(table);
        JdbcReplacedFiles replaced = store();
        maintenance(replaced).run(table, INGESTED_AT, Optional.empty(),
                false);
        assertThat(present(small)).hasSize(3);

        TableMaintenance.Report report = maintenance(replaced).run(table,
                INGESTED_AT, Optional.empty(), false, instant -> instant,
                (purged, at) -> 1);

        assertThat(report.releasedFiles()).isEqualTo(3);
        assertThat(present(small)).isEmpty();
        assertThat(replaced.all(table.name())).isEmpty();
    }

    /**
     * Retention deletes the held files of the days it deletes, and keeps
     * the others held.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void deletesTheHeldFilesOfTheDaysRetentionDeletes() throws Exception
    {
        Table table = records();
        for (int index = 0; index < 3; index++)
        {
            batch(table, OLD_DAY, 2);
            batch(table, RECENT_DAY, 2);
        }
        List<DataFile> small = files(table);
        List<DataFile> old = small.stream()
                .filter(file -> TableMaintenance.partitionDay(table, file)
                        .isBefore(RECENT_DAY.atOffset(ZoneOffset.UTC)
                                .toLocalDate()))
                .toList();
        assertThat(old).hasSize(3);
        JdbcReplacedFiles replaced = store();
        maintenance(replaced).run(table, INGESTED_AT, Optional.empty(),
                false);
        assertThat(replaced.all(table.name())).hasSize(6);

        maintenance(replaced).run(table, INGESTED_AT,
                Optional.of(Duration.ofDays(5)), false);

        assertThat(present(old)).isEmpty();
        assertThat(present(small)).hasSize(3);
        assertThat(replaced.all(table.name())).hasSize(3);
    }

    /**
     * The metadata file every commit writes lists every snapshot kept, so
     * at a commit a second the old retention (24 hours, at least 2,000)
     * made the bytes written grow with the square of the commits, while an
     * hour's (at least 100), expired every few commits as the 5-minute
     * pass does, keeps each file the size of a hundred snapshots. The AWS
     * install test's silver wrote 17.9 GB for 3.7 GB of data this way
     * (DESIGN.md (hk)).
     */
    @Test
    void keepsTheMetadataFileSmallWithAnHoursRetention()
    {
        long[] old = metadataBytes(Duration.ofHours(24), 2000);
        long[] now = metadataBytes(Duration.ofHours(1), 100);
        System.out.printf("metadata bytes over %d commits: 24h/2000 %d"
                + " (last %d), 1h/100 %d (last %d)%n", COMMITS, old[0],
                old[1], now[0], now[1]);

        // The old file grows with every commit kept; the new one stops at
        // a hundred snapshots, so each commit writes no more than that:
        // the bytes grow with the commits, not their square.
        assertThat(now[1] * 4).isLessThan(old[1]);
        assertThat(now[0]).isLessThan(COMMITS * now[1] * 6 / 5);
        assertThat(old[0]).isGreaterThan(COMMITS * old[1] * 2 / 5);
        assertThat(now[0] * 2).isLessThan(old[0]);
    }

    /** The commits {@link #metadataBytes} makes. */
    static final int COMMITS = 600;

    /**
     * Makes {@link #COMMITS} commits to a fresh table, expiring snapshots
     * every ten, with the clock two hours on so an hour's retention
     * applies, and adds up the metadata files written.
     *
     * @param retention    the snapshot retention
     * @param minSnapshots the fewest snapshots kept
     * @return {bytes written, the last file's size}
     */
    long[] metadataBytes(Duration retention, int minSnapshots)
    {
        Table table = IngestTables.records(catalog, namespace + "_"
                + retention.toHours());
        committer.establish(table);
        TableMaintenance maintenance = new TableMaintenance(committer,
                new MaintenanceSettings(retention, minSnapshots, false, 0.75,
                        5, 8L << 30, Duration.ofDays(3)),
                Clock.offset(Clock.systemUTC(), Duration.ofHours(2)),
                ReplacedFiles.NONE);
        long total = 0;
        long last = 0;
        for (int index = 1; index <= COMMITS; index++)
        {
            String n = Integer.toString(index);
            committer.commit(table, transaction -> transaction
                    .newFastAppend().set("n", n).commit());
            if (index % 10 == 0)
            {
                maintenance.expireSnapshots(table);
            }
            table.refresh();
            String location = ((HasTableOperations) table).operations()
                    .current().metadataFileLocation();
            last = table.io().newInputFile(location).getLength();
            total += last;
        }
        return new long[]
        {
            total, last
        };
    }

}
