/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.maintenance;

import static com.sdh.healthcare.connector.contract.table.RecordsTable.CIPHERTEXT;
import static com.sdh.healthcare.connector.contract.table.RecordsTable.DEFAULT_NAME;
import static com.sdh.healthcare.connector.contract.table.RecordsTable.INGESTED_AT;
import static com.sdh.healthcare.connector.contract.table.RecordsTable.RECORD_ID;
import static com.sdh.healthcare.connector.contract.table.RecordsTable.SEQ;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.core.storage.AccessSubjects;
import com.sdh.healthcare.connector.core.storage.AccessCategories;
import com.sdh.healthcare.connector.core.split.SplitConfig;
import com.sdh.healthcare.connector.core.convert.SubjectReader.Subject;
import com.sdh.healthcare.connector.core.convert.SubjectReader;
import com.sdh.healthcare.connector.core.LocalFileIO;
import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.core.checkpoint.FencedCommitter;
import com.sdh.healthcare.connector.core.checkpoint.LeaseLostException;
import com.sdh.healthcare.connector.core.checkpoint.LeaseToken;
import com.sdh.healthcare.connector.core.checkpoint.LeasedCommitter;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.landing.ItemKind;
import com.sdh.healthcare.connector.core.landing.ItemLander;
import com.sdh.healthcare.connector.core.landing.LandingTables;
import com.sdh.healthcare.connector.core.landing.NewItem;
import com.sdh.healthcare.connector.core.pipeline.RetryPolicy;
import com.sdh.healthcare.connector.core.storage.IngestTables;
import com.sdh.healthcare.connector.core.storage.RecordBatchWriter;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import javax.crypto.KeyGenerator;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.SortOrderComparators;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests for {@link TableMaintenance}.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class TableMaintenanceTest
{

    /** The time the tests run. */
    static final Instant NOW = Instant.now();

    /** A day old enough for retention and compaction. */
    static final Instant OLD_DAY = NOW.minus(Duration.ofDays(10));

    /** A day inside every retention window. */
    static final Instant RECENT_DAY = NOW.minus(Duration.ofDays(1));

    /** The warehouse directory. */
    @TempDir
    Path warehouse;

    /** The catalog, on the shared test Postgres. */
    JdbcCatalog catalog;

    /** A namespace of the test's own. */
    String namespace = "ns_" + UUID.randomUUID().toString().replace("-", "");

    /** The data keys' KEK. */
    AesKeyWrapProvider keys;

    /** The epoch of the last committer made. */
    long epoch;

    /** The committer holding the current epoch. */
    FencedCommitter committer;

    /** Creates the tests; JUnit runs each test on a new instance. */
    TableMaintenanceTest()
    {
    }

    /**
     * Creates the catalog, a KEK and the first committer.
     *
     * @throws Exception if the key can't be made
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
        committer = newCommitter();
    }

    /**
     * A committer at the next epoch.
     *
     * @return the committer
     */
    FencedCommitter newCommitter()
    {
        long held = ++epoch;
        return new FencedCommitter(new LeaseToken()
        {
            @Override
            public long epoch()
            {
                return held;
            }

            @Override
            public void checkHeld()
            {
            }
        });
    }

    /**
     * The records table, established for the current committer.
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
     * Commits one small data file of records ingested on a day.
     *
     * @param table the records table
     * @param day   the ingestion time
     * @param rows  the number of records
     */
    void batch(Table table, Instant day, int rows)
    {
        RecordBatchWriter writer = new RecordBatchWriter(table, keys, "k",
                new RecordIds(new byte[32]), day);
        UUID file = UUID.randomUUID();
        for (int index = 0; index < rows; index++)
        {
            writer.add(new RecordBatchWriter.RecordInput(file, index,
                    index * 10L, "csv",
                    ("row-" + index + "-" + file).getBytes()));
        }
        DataFile dataFile = writer.finish();
        committer.commit(table, transaction -> transaction.newFastAppend()
                .appendFile(dataFile).commit());
    }

    /**
     * Every row of the table as text, for comparing contents.
     *
     * @param table the records table
     * @return id, sequence, ingestion time and ciphertext of each row
     * @throws IOException if the table can't be read
     */
    static Set<String> rows(Table table) throws IOException
    {
        table.refresh();
        Set<String> out = new TreeSet<>();
        try (CloseableIterable<Record> scan =
                IcebergGenerics.read(table).build())
        {
            for (Record row : scan)
            {
                ByteBuffer ciphertext =
                        ((ByteBuffer) row.getField(CIPHERTEXT)).duplicate();
                byte[] bytes = new byte[ciphertext.remaining()];
                ciphertext.get(bytes);
                out.add(row.getField(RECORD_ID) + "|"
                        + row.getField(SEQ) + "|"
                        + row.getField(INGESTED_AT) + "|"
                        + HexFormat.of().formatHex(bytes));
            }
        }
        return out;
    }

    /**
     * The table's current data files.
     *
     * @param table the table
     * @return the data files
     * @throws IOException if the files can't be planned
     */
    static List<DataFile> files(Table table) throws IOException
    {
        table.refresh();
        List<DataFile> out = new ArrayList<>();
        try (CloseableIterable<FileScanTask> tasks =
                table.newScan().planFiles())
        {
            tasks.forEach(task -> out.add(task.file()));
        }
        return out;
    }

    /**
     * The number of snapshots the table keeps.
     *
     * @param table the table
     * @return the count
     */
    static int snapshots(Table table)
    {
        table.refresh();
        int count = 0;
        for (Snapshot ignored : table.snapshots())
        {
            count++;
        }
        return count;
    }

    /**
     * Settings with expiry of the files it replaces turned on and a
     * rewrite threshold of 0.75.
     *
     * @param snapshotRetention how long snapshots are kept
     * @param minSnapshots      the snapshots always kept
     * @param minInputFiles     the small files a partition needs to compact
     * @param budget            the bytes one run may rewrite
     * @param orphanAge         how old an unreferenced file must be to delete
     * @return the settings
     */
    static MaintenanceSettings settings(Duration snapshotRetention,
            int minSnapshots, int minInputFiles, long budget,
            Duration orphanAge)
    {
        return new MaintenanceSettings(snapshotRetention, minSnapshots, true,
                0.75, minInputFiles, budget, orphanAge);
    }

    /**
     * Maintenance through the current committer.
     *
     * @param settings the settings
     * @return the maintenance
     */
    TableMaintenance maintenance(MaintenanceSettings settings)
    {
        return new TableMaintenance(committer, settings, Clock.systemUTC());
    }

    /**
     * Compaction merges each partition's small files, keeps every row,
     * and the replaced files go once their snapshot expires.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void compactsSmallFilesPerPartitionKeepingRowsThenExpiresOldFiles()
            throws Exception
    {
        Table table = records();
        for (int index = 0; index < 4; index++)
        {
            batch(table, OLD_DAY, 3);
        }
        batch(table, RECENT_DAY, 2);
        batch(table, RECENT_DAY, 2);
        Set<String> before = rows(table);
        List<DataFile> oldFiles = files(table);
        assertThat(oldFiles).hasSize(6);

        // Only the old day has enough small files (3+). Everything is
        // expired except the current snapshot.
        TableMaintenance.Report report = maintenance(settings(Duration.ZERO,
                1, 3, 8L << 30, Duration.ofDays(3)))
                .run(table, INGESTED_AT, Optional.empty(), false);

        assertThat(report.compactedFiles()).isEqualTo(4);
        assertThat(report.compactedInto()).isEqualTo(1);
        assertThat(files(table)).hasSize(3);
        assertThat(rows(table)).isEqualTo(before);
        assertThat(snapshots(table)).isEqualTo(1);
        // The compaction snapshot is current, so the files it replaced stay
        // (time travel to it still works)…
        assertThat(oldFiles)
                .allMatch(file -> Files.exists(Path.of(file.location())));

        // …until it ages out: after the next commit and expiry, they are
        // physically gone.
        batch(table, RECENT_DAY, 1);
        maintenance(settings(Duration.ZERO, 1, 3, 8L << 30,
                Duration.ofDays(3)))
                .run(table, INGESTED_AT, Optional.empty(), false);
        long gone = oldFiles.stream()
                .filter(file -> !Files.exists(Path.of(file.location())))
                .count();
        assertThat(gone).isEqualTo(4);
        assertThat(rows(table)).containsAll(before);
    }

    /**
     * The rows of one data file, in the order the file holds them.
     *
     * @param table the table
     * @param file  the file
     * @return its rows
     * @throws IOException if it can't be read
     */
    static List<Record> fileRows(Table table, DataFile file) throws IOException
    {
        List<Record> out = new ArrayList<>();
        try (CloseableIterable<Record> rows = Parquet.read(
                table.io().newInputFile(file.location()))
                .project(table.schema())
                .createReaderFunc(fileSchema -> GenericParquetReaders
                        .buildReader(table.schema(), fileSchema))
                .build())
        {
            rows.forEach(out::add);
        }
        return out;
    }

    /**
     * The sizes of a file's row groups, from its split offsets, the last
     * to the end of the file.
     *
     * @param file the file
     * @return the sizes, in bytes
     */
    static List<Long> rowGroups(DataFile file)
    {
        List<Long> offsets = file.splitOffsets();
        List<Long> sizes = new ArrayList<>();
        for (int index = 0; index < offsets.size(); index++)
        {
            long end = index + 1 < offsets.size() ? offsets.get(index + 1)
                    : file.fileSizeInBytes();
            sizes.add(end - offsets.get(index));
        }
        return sizes;
    }

    /**
     * Compaction writes the rows sorted by the table's sort order (item,
     * seq, chunk), so a reader can skip the files and row groups an item
     * isn't in (STAGES.md §17.10.9, 4e).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void compactionWritesTheRowsSorted() throws Exception
    {
        Table table = records();
        for (int index = 0; index < 5; index++)
        {
            batch(table, OLD_DAY, 4);
        }
        Set<String> before = rows(table);

        TableMaintenance.Report report = maintenance(settings(
                Duration.ofDays(7), 10, 3, 8L << 30, Duration.ofDays(3)))
                .run(table, INGESTED_AT, Optional.empty(), false);

        assertThat(report.compactedFiles()).isEqualTo(5);
        assertThat(report.compactedInto()).isEqualTo(1);
        DataFile merged = files(table).getFirst();
        Comparator<StructLike> order = SortOrderComparators
                .forSchema(table.schema(), table.sortOrder());
        assertThat(fileRows(table, merged)).hasSize(20)
                .isSortedAccordingTo(order);
        assertThat(rows(table)).isEqualTo(before);
    }

    /**
     * A file written before row groups were small, with one row group of
     * over 16 MiB, is rewritten into sorted files whose row groups are
     * within the limit, every row unchanged, even alone in its partition.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aFileWithAnOversizedRowGroupIsRewrittenSorted() throws Exception
    {
        Table table = records();
        RecordBatchWriter writer = new RecordBatchWriter(table, keys, "k",
                new RecordIds(new byte[32]), RECENT_DAY);
        Random random = new Random(7);
        for (int index = 0; index < 20; index++)
        {
            byte[] payload = new byte[1 << 20];
            random.nextBytes(payload);
            writer.add(new RecordBatchWriter.RecordInput(UUID.randomUUID(),
                    index, 0, "csv", payload));
        }
        DataFile small = writer.finish();
        committer.commit(table, transaction -> transaction.newFastAppend()
                .appendFile(small).commit());
        assertThat(rowGroups(small)).allMatch(
                size -> size <= 2 * IngestTables.ROW_GROUP_BYTES);

        // As written before 2026-11-11: one row group of 128 MiB at most,
        // checked only every 100 rows.
        String location = table.locationProvider().newDataLocation(
                table.spec(), small.partition(),
                FileFormat.PARQUET.addExtension("legacy-" + UUID.randomUUID()));
        DataWriter<Record> legacy = Parquet.writeData(
                table.io().newOutputFile(location))
                .schema(table.schema())
                .withSpec(table.spec())
                .withPartition(small.partition())
                .withSortOrder(SortOrder.unsorted())
                .setAll(table.properties())
                .set(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES,
                        Long.toString(128L << 20))
                .createWriterFunc(GenericParquetWriter::create)
                .build();
        try (legacy)
        {
            for (Record row : fileRows(table, small))
            {
                legacy.write(row);
            }
        }
        DataFile big = legacy.toDataFile();
        committer.commit(table, transaction -> transaction.newRewrite()
                .deleteFile(small).addFile(big).commit());
        assertThat(rowGroups(big)).hasSize(1);
        assertThat(TableMaintenance.hasOversizedRowGroup(big, 0)).isTrue();
        Set<String> before = rows(table);

        TableMaintenance.Report report = maintenance(settings(
                Duration.ofDays(7), 10, 5, 8L << 30, Duration.ofDays(3)))
                .run(table, INGESTED_AT, Optional.empty(), false);

        assertThat(report.compactedFiles()).isEqualTo(1);
        List<DataFile> rewritten = files(table);
        assertThat(rewritten).hasSize(report.compactedInto()).isNotEmpty();
        Comparator<StructLike> order = SortOrderComparators
                .forSchema(table.schema(), table.sortOrder());
        for (DataFile file : rewritten)
        {
            assertThat(TableMaintenance.hasOversizedRowGroup(file, 0))
                    .isFalse();
            assertThat(rowGroups(file)).hasSizeGreaterThan(1);
            assertThat(fileRows(table, file)).isSortedAccordingTo(order);
        }
        assertThat(rows(table)).isEqualTo(before);

        // Rewritten once: the next run leaves the new files alone.
        TableMaintenance.Report again = maintenance(settings(
                Duration.ofDays(7), 10, 5, 8L << 30, Duration.ofDays(3)))
                .run(table, INGESTED_AT, Optional.empty(), false);
        assertThat(again.compactedFiles()).isZero();
    }

    /**
     * A small row sorted before large ones, as a landed item's summary is
     * before its chunks, doesn't put off the check of the row group's size:
     * the file compaction writes has none too large, so the next run leaves
     * it alone. Landing rewrote 8 files into 8 at every run on the sandbox
     * (2026-12-28).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aSmallRowBeforeLargeOnesLeavesNoOversizedRowGroup() throws Exception
    {
        Table table = records();
        UUID itemId = UUID.randomUUID();
        Random random = new Random(11);
        for (int index = 0; index < 3; index++)
        {
            RecordBatchWriter writer = new RecordBatchWriter(table, keys, "k",
                    new RecordIds(new byte[32]), RECENT_DAY);
            for (int row = 0; row < 3; row++)
            {
                byte[] payload = new byte[index + row == 0 ? 10 : 5 << 20];
                random.nextBytes(payload);
                writer.add(new RecordBatchWriter.RecordInput(itemId,
                        index * 3 + row, 0, "csv", payload));
            }
            DataFile file = writer.finish();
            committer.commit(table, transaction -> transaction
                    .newFastAppend().appendFile(file).commit());
        }
        Set<String> before = rows(table);
        MaintenanceSettings settings = settings(Duration.ofDays(7), 10, 3,
                8L << 30, Duration.ofDays(3));

        maintenance(settings).run(table, INGESTED_AT, Optional.empty(),
                false);

        assertThat(files(table)).hasSize(1).noneMatch(file ->
                TableMaintenance.hasOversizedRowGroup(file, 0));
        assertThat(rows(table)).isEqualTo(before);
        assertThat(maintenance(settings).run(table, INGESTED_AT,
                Optional.empty(), false).compactedFiles()).isZero();
    }

    /**
     * Files whose rows take much more room in memory, where they are
     * sorted, than on disk aren't merged into as many again at every run.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void smallRowsAreNotMergedIntoAsManyFilesAtEveryRun() throws Exception
    {
        Table table = records();
        table.updateProperties().set(
                TableProperties.WRITE_TARGET_FILE_SIZE_BYTES,
                Long.toString(256L << 10)).commit();
        for (int index = 0; index < 8; index++)
        {
            batch(table, OLD_DAY, 70);
        }
        Set<String> before = rows(table);
        MaintenanceSettings settings = settings(Duration.ofDays(7), 10, 2,
                8L << 30, Duration.ofDays(3));
        TableMaintenance maintenance = maintenance(settings);
        TableMaintenance.Report first = maintenance.run(table, INGESTED_AT,
                Optional.empty(), false);
        TableMaintenance.Report second = maintenance.run(table, INGESTED_AT,
                Optional.empty(), false);
        TableMaintenance.Report third = maintenance.run(table, INGESTED_AT,
                Optional.empty(), false);

        assertThat(rows(table)).isEqualTo(before);
        assertThat(first.compactedFiles()).isEqualTo(8);
        assertThat(first.compactedInto()).isBetween(2, 4);
        assertThat(second.compactedInto()).isLessThanOrEqualTo(
                second.compactedFiles() / 2);
        assertThat(third.compactedFiles()).isZero();
    }

    /**
     * Rows are split into sorted files of at most the run's size, and each
     * is counted by its binary values.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aLargeBinIsWrittenAsSeveralSortedFiles() throws Exception
    {
        Table table = records();
        for (int index = 0; index < 4; index++)
        {
            batch(table, OLD_DAY, 5);
        }
        List<DataFile> input = files(table);
        long oneRow = TableMaintenance.rowBytes(
                fileRows(table, input.getFirst()).getFirst());

        TableMaintenance.Sorted sorted = TableMaintenance.copySorted(table,
                input, 7 * oneRow, "test");

        assertThat(sorted.read()).isEqualTo(20);
        assertThat(sorted.files()).hasSizeGreaterThanOrEqualTo(3);
        assertThat(sorted.files().stream().mapToLong(DataFile::recordCount)
                .sum()).isEqualTo(20);
        Comparator<StructLike> order = SortOrderComparators
                .forSchema(table.schema(), table.sortOrder());
        for (DataFile file : sorted.files())
        {
            assertThat(file.recordCount()).isLessThanOrEqualTo(7);
            assertThat(fileRows(table, file)).isSortedAccordingTo(order);
        }
    }

    /**
     * One-document register files merge into one sorted file, with every
     * row, those written before with a 1 MiB filter each too; and the
     * merged file, of few rows, has none.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void mergesAccessSubjectFilesWithAndWithoutFilters() throws Exception
    {
        Table table = IngestTables.accessSubjects(catalog, namespace,
                "split_access_subjects");
        committer.establish(table);
        AccessSubjects register = new AccessSubjects(table, keys, () -> "k",
                new SubjectReader(new RecordIds(new byte[32]),
                        SplitConfig.defaults("fhir"), List.of(), null),
                AccessCategories.of(List.of()), "split", null);
        for (int index = 0; index < 80; index++)
        {
            DataFile file = register.write(List.of(new AccessSubjects.Entry(
                    UUID.randomUUID(), 0, "r" + index, 1, "fhir",
                    Subject.UNRESOLVED, null)), OLD_DAY).orElseThrow();
            if (index == 0)
            {
                // The table's own properties alone, as before.
                file = withFilter(table, file);
            }
            DataFile added = file;
            committer.commit(table, transaction -> transaction
                    .newFastAppend().appendFile(added).commit());
        }

        TableMaintenance.Sorted merged = TableMaintenance.copySorted(table,
                files(table), 64L << 20, "test");

        assertThat(merged.read()).isEqualTo(80);
        assertThat(merged.files()).singleElement().satisfies(file ->
        {
            assertThat(file.recordCount()).isEqualTo(80);
            assertThat(file.fileSizeInBytes()).isLessThan(100_000);
        });
        assertThat(fileRows(table, merged.files().getFirst()))
                .extracting(row -> row.getField("record_id"))
                .doesNotHaveDuplicates().hasSize(80);
    }

    /**
     * A file's rows written again with the table's own properties, so with
     * its Bloom filter.
     *
     * @param table the table
     * @param file  the file
     * @return the new file
     */
    private DataFile withFilter(Table table, DataFile file)
    {
        try
        {
            DataWriter<Record> writer = Parquet.writeData(table.io()
                    .newOutputFile(file.location() + ".filtered.parquet"))
                    .schema(table.schema()).withSpec(table.spec())
                    .withPartition(file.partition())
                    .setAll(table.properties())
                    .createWriterFunc(GenericParquetWriter::create)
                    .build();
            try (writer)
            {
                fileRows(table, file).forEach(writer::write);
            }
            DataFile filtered = writer.toDataFile();
            assertThat(filtered.fileSizeInBytes()).isGreaterThan(1L << 20);
            return filtered;
        }
        catch (Exception failure)
        {
            throw new IllegalStateException(failure);
        }
    }

    /**
     * Compaction stops once the budget is spent, and young snapshots
     * stay.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void compactionStopsAtTheBudgetAndKeepsRecentSnapshots() throws Exception
    {
        Table table = records();
        for (int index = 0; index < 4; index++)
        {
            batch(table, OLD_DAY, 1);
            batch(table, RECENT_DAY, 1);
        }
        List<DataFile> all = files(table);
        int firstDay = day(all.getFirst());
        long oneBin = all.stream().filter(file -> day(file) == firstDay)
                .mapToLong(DataFile::fileSizeInBytes).sum();
        int snapshotsBefore = snapshots(table);
        TableMaintenance.Report report = maintenance(settings(
                Duration.ofDays(7), 10, 2, oneBin, Duration.ofDays(3)))
                .run(table, INGESTED_AT, Optional.empty(), false);
        // The second partition waits for the next run.
        assertThat(report.compactedInto()).isEqualTo(1);
        assertThat(files(table)).hasSize(5);
        // All are younger than 7 days.
        assertThat(report.expiredSnapshots()).isZero();
        assertThat(snapshots(table)).isEqualTo(snapshotsBefore + 1);
    }

    /**
     * Retention drops whole days past the window and removes their files
     * at once; with nothing to drop it commits nothing.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void retentionDropsWholeOldDaysAndRemovesTheirFilesAtOnce()
            throws Exception
    {
        Table table = records();
        batch(table, OLD_DAY, 2);
        batch(table, RECENT_DAY, 2);
        int oldDay = (int) OLD_DAY.atOffset(ZoneOffset.UTC).toLocalDate()
                .toEpochDay();
        String oldFile = files(table).stream()
                .filter(file -> day(file) == oldDay).findFirst().orElseThrow()
                .location();

        MaintenanceSettings settings = settings(Duration.ofDays(7), 10, 5,
                8L << 30, Duration.ofDays(3));
        TableMaintenance.Report report = maintenance(settings).run(table,
                INGESTED_AT, Optional.of(Duration.ofDays(5)), false);

        assertThat(report.retentionDeletedFiles()).isEqualTo(1);
        assertThat(rows(table)).hasSize(2).allMatch(row -> !row.contains(
                OLD_DAY.atOffset(ZoneOffset.UTC).toLocalDate().toString()));
        assertThat(Path.of(oldFile))
                .as("PHI removed physically, not only from metadata")
                .doesNotExist();

        int snapshotCount = snapshots(table);
        maintenance(settings).run(table, INGESTED_AT,
                Optional.of(Duration.ofDays(5)), false);
        assertThat(snapshots(table))
                .as("nothing to delete → no empty snapshot")
                .isEqualTo(snapshotCount);
    }

    /**
     * Retention removes the files at once on a table the stages share too,
     * whose maintenance commits through a {@link LeasedCommitter}: that
     * committer adds no snapshot for an empty change, so the marker that
     * lets the delete expire must be a snapshot of its own.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void retentionRemovesTheFilesAtOnceUnderTheStagesCommitter()
            throws Exception
    {
        Table table = records();
        batch(table, OLD_DAY, 2);
        batch(table, RECENT_DAY, 2);
        int oldDay = (int) OLD_DAY.atOffset(ZoneOffset.UTC).toLocalDate()
                .toEpochDay();
        String oldFile = files(table).stream()
                .filter(file -> day(file) == oldDay).findFirst().orElseThrow()
                .location();
        LeasedCommitter stages = new LeasedCommitter(new LeaseToken()
        {
            @Override
            public long epoch()
            {
                return epoch;
            }

            @Override
            public void checkHeld()
            {
            }
        });

        TableMaintenance.Report report = new TableMaintenance(stages,
                settings(Duration.ofDays(7), 10, 5, 8L << 30,
                        Duration.ofDays(3)), Clock.systemUTC())
                .run(table, INGESTED_AT, Optional.of(Duration.ofDays(5)),
                        false);

        assertThat(report.retentionDeletedFiles()).isEqualTo(1);
        assertThat(rows(table)).hasSize(2);
        assertThat(Path.of(oldFile))
                .as("PHI removed physically, not only from metadata")
                .doesNotExist();
    }

    /**
     * The day partition value of a data file.
     *
     * @param file the data file
     * @return days since the epoch
     */
    static int day(DataFile file)
    {
        return file.partition().get(0, Integer.class);
    }

    /**
     * Retention works on the landed items table by its landing time.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void retentionWorksOnLandedItemsByLandedAt() throws Exception
    {
        Table table = LandingTables.landedItems(catalog, namespace);
        committer.establish(table);
        RecordIds ids = new RecordIds(new byte[32]);
        RetryPolicy fast = new RetryPolicy(1, Duration.ZERO, Duration.ZERO);
        ItemLander.Settings landerSettings = ItemLander.Settings
                .defaults("c", "k").withSizes(64, 256, 256).withRetry(fast);
        new ItemLander(table, committer, keys, ids, landerSettings,
                Clock.fixed(OLD_DAY, ZoneOffset.UTC))
                .land(new NewItem(UUID.randomUUID(), ItemKind.FILE, null,
                        "old.csv", null),
                        offset -> new ByteArrayInputStream(new byte[300]));
        UUID recent = UUID.randomUUID();
        new ItemLander(table, committer, keys, ids, landerSettings,
                Clock.fixed(RECENT_DAY, ZoneOffset.UTC))
                .land(new NewItem(recent, ItemKind.FILE, null, "new.csv",
                        null),
                        offset -> new ByteArrayInputStream(new byte[100]));

        maintenance(settings(Duration.ofDays(7), 10, 50, 8L << 30,
                Duration.ofDays(3)))
                .run(table, LandingTables.LANDED_AT,
                        Optional.of(Duration.ofDays(5)), false);

        table.refresh();
        try (CloseableIterable<Record> scan =
                IcebergGenerics.read(table).build())
        {
            assertThat(scan).isNotEmpty().allMatch(row -> row
                    .getField(LandingTables.ITEM_ID).equals(recent));
        }
    }

    /**
     * Orphan cleanup deletes unreferenced files past the age limit and
     * nothing else.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void orphanCleanupDeletesOnlyOldUnreferencedFiles() throws Exception
    {
        Table table = records();
        batch(table, RECENT_DAY, 2);
        batch(table, RECENT_DAY, 2);
        Set<String> before = rows(table);
        Path data = Path.of(table.location(), "data");
        Path oldStray = Files.writeString(
                data.resolve("crashed-batch.parquet"), "half-written");
        Files.setLastModifiedTime(oldStray,
                FileTime.from(NOW.minus(Duration.ofDays(4))));
        Path freshStray = Files.writeString(
                data.resolve("in-flight.parquet"), "being written");
        Set<String> referenced = TableMaintenance.reachable(table);

        MaintenanceSettings settings = new MaintenanceSettings(
                Duration.ofDays(7), 10, false, 0.75, 5, 8L << 30,
                Duration.ofDays(3));
        TableMaintenance.Report report = maintenance(settings).run(table,
                INGESTED_AT, Optional.empty(), true);

        assertThat(report.orphansDeleted()).isEqualTo(1);
        assertThat(oldStray).doesNotExist();
        assertThat(freshStray).exists();
        assertThat(referenced)
                .allMatch(path -> Files.exists(Path.of(path)));
        assertThat(rows(catalog.loadTable(
                TableIdentifier.of(namespace, DEFAULT_NAME))))
                .isEqualTo(before);
    }

    /**
     * After a restore's repair, orphan cleanup keeps every unreferenced
     * file, however old, until the table is released; then it deletes them
     * as before.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void orphanCleanupKeepsOrphansUntilARestoreReleasesThem()
            throws Exception
    {
        Table table = records();
        batch(table, RECENT_DAY, 2);
        Path oldStray = Files.writeString(Path.of(table.location(), "data",
                "after-the-restore-point.parquet"), "work done since");
        Files.setLastModifiedTime(oldStray,
                FileTime.from(NOW.minus(Duration.ofDays(4))));
        TableRestore.keepOrphans(table, NOW);
        MaintenanceSettings settings = new MaintenanceSettings(
                Duration.ofDays(7), 10, false, 0.75, 5, 8L << 30,
                Duration.ofDays(3));

        TableMaintenance.Report kept = maintenance(settings).run(table,
                INGESTED_AT, Optional.empty(), true);
        assertThat(kept.orphansDeleted()).isZero();
        assertThat(oldStray).exists();

        assertThat(TableRestore.release(table)).isTrue();
        assertThat(TableRestore.release(table)).isFalse();
        TableMaintenance.Report released = maintenance(settings).run(table,
                INGESTED_AT, Optional.empty(), true);
        assertThat(released.orphansDeleted()).isEqualTo(1);
        assertThat(oldStray).doesNotExist();
    }

    /**
     * Finding what is reachable leaves nothing cached on the table's
     * snapshots: with its manifest list gone, an older snapshot can't list
     * its manifests, as it could if the sweep had kept the list on it.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void findingReachableFilesKeepsNoManifestListOnTheSnapshots()
            throws Exception
    {
        Table table = records();
        batch(table, RECENT_DAY, 2);
        batch(table, RECENT_DAY, 2);
        batch(table, RECENT_DAY, 2);
        List<Snapshot> snapshots = new ArrayList<>();
        table.snapshots().forEach(snapshots::add);
        assertThat(snapshots).hasSizeGreaterThanOrEqualTo(3);
        Snapshot first = snapshots.get(0);

        Set<String> referenced = TableMaintenance.reachable(table);

        assertThat(referenced).contains(first.manifestListLocation());
        Files.delete(Path.of(first.manifestListLocation()));
        assertThatThrownBy(() -> first.allManifests(table.io()))
                .isInstanceOf(RuntimeException.class);
    }

    /** Listed paths are qualified to match the table's own paths. */
    @Test
    void listedPathsAreQualifiedLikeTablePaths()
    {
        String adls = "abfss://fs@acct.dfs.core.windows.net/wh/t/";
        // ADLSFileIO lists paths relative to the container.
        assertThat(TableMaintenance.qualify(adls, "wh/t/data/x.parquet"))
                .isEqualTo("abfss://fs@acct.dfs.core.windows.net"
                        + "/wh/t/data/x.parquet");
        assertThat(TableMaintenance.qualify(adls, "/wh/t/data/x.parquet"))
                .isEqualTo("abfss://fs@acct.dfs.core.windows.net"
                        + "/wh/t/data/x.parquet");
        // S3 and GCS list full locations; local paths have no scheme at all.
        assertThat(TableMaintenance.qualify("s3://b/wh/t/",
                "s3://b/wh/t/data/x.parquet"))
                .isEqualTo("s3://b/wh/t/data/x.parquet");
        assertThat(TableMaintenance.qualify("/tmp/wh/t/",
                "/tmp/wh/t/data/x.parquet"))
                .isEqualTo("/tmp/wh/t/data/x.parquet");
    }

    /**
     * Lists every file under another path than the table uses, as a bucket
     * alias or a FileIO quirk would.
     */
    public static final class AliasListingFileIO extends LocalFileIO
    {

        /** Creates the FileIO; the catalog calls this by reflection. */
        public AliasListingFileIO()
        {
        }

        /**
         * Lists the files under a prefix, each behind {@code /alias}.
         *
         * @param prefix the prefix
         * @return the files, under the alias
         */
        @Override
        public Iterable<FileInfo> listPrefix(String prefix)
        {
            List<FileInfo> out = new ArrayList<>();
            for (FileInfo file : super.listPrefix(prefix))
            {
                out.add(new FileInfo("/alias" + file.location(), file.size(),
                        file.createdAtMillis()));
            }
            return out;
        }
    }

    /**
     * A small table isn't wiped when no listed path matches a referenced
     * one.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aSmallTableIsNotWipedWhenListedPathsDontMatch() throws Exception
    {
        JdbcCatalog aliased = new JdbcCatalog();
        aliased.initialize(
                "jdbc_" + UUID.randomUUID().toString().replace("-", ""),
                Map.of(CatalogProperties.URI, TestPostgres.jdbcUrl(),
                        CatalogProperties.WAREHOUSE_LOCATION,
                        warehouse.resolve("aliased").toString(),
                        CatalogProperties.FILE_IO_IMPL,
                        AliasListingFileIO.class.getName(),
                        "jdbc.schema-version", "V1"));
        Table table = IngestTables.records(aliased, namespace);
        committer.establish(table);
        batch(table, RECENT_DAY, 2);
        Set<String> referenced = TableMaintenance.reachable(table);
        // Below the old size-based guard.
        assertThat(referenced).hasSizeLessThan(20);
        for (String path : referenced)
        {
            Files.setLastModifiedTime(Path.of(path),
                    FileTime.from(NOW.minus(Duration.ofDays(30))));
        }

        TableMaintenance.Report report = maintenance(new MaintenanceSettings(
                Duration.ofDays(7), 10, false, 0.75, 5, 8L << 30,
                Duration.ofDays(3)))
                .run(table, INGESTED_AT, Optional.empty(), true);

        assertThat(report.orphansDeleted()).isZero();
        assertThat(referenced)
                .allMatch(path -> Files.exists(Path.of(path)));
    }

    /**
     * An instance fenced out by a successor changes nothing.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aFencedOutInstanceChangesNothing() throws Exception
    {
        Table table = records();
        for (int index = 0; index < 3; index++)
        {
            batch(table, OLD_DAY, 1);
        }
        int snapshotCount = snapshots(table);
        FencedCommitter stale = committer;
        committer = newCommitter();
        // The successor.
        committer.establish(table);
        int afterEstablish = snapshots(table);
        assertThatThrownBy(() -> new TableMaintenance(stale,
                settings(Duration.ZERO, 1, 2, 8L << 30, Duration.ofDays(3)),
                Clock.systemUTC()).run(table, INGESTED_AT,
                        Optional.of(Duration.ofDays(1)), true))
                .isInstanceOf(LeaseLostException.class);
        assertThat(snapshots(table)).isEqualTo(afterEstablish)
                .isGreaterThan(snapshotCount);
        assertThat(files(table)).hasSize(3);
    }

    /**
     * Small manifests, one per commit, are rewritten into one per
     * partition once there are enough of them, keeping every row; a table
     * with few is left alone, so the same manifests aren't written again
     * and again.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void rewritesSmallManifestsByPartitionOnceThereAreEnough()
            throws Exception
    {
        Table table = records();
        int half = TableMaintenance.MIN_SMALL_MANIFESTS / 2;
        for (int index = 0; index < half - 1; index++)
        {
            batch(table, OLD_DAY, 1);
            batch(table, RECENT_DAY, 1);
        }
        TableMaintenance maintenance = maintenance(MaintenanceSettings.DEFAULT);
        assertThat(maintenance.rewriteManifests(table)).isZero();
        batch(table, OLD_DAY, 1);
        batch(table, RECENT_DAY, 1);
        Set<String> before = rows(table);
        int snapshotsBefore = snapshots(table);

        assertThat(maintenance.rewriteManifests(table))
                .isEqualTo(TableMaintenance.MIN_SMALL_MANIFESTS);

        table.refresh();
        assertThat(table.currentSnapshot().dataManifests(table.io()))
                .hasSize(2)
                .allSatisfy(manifest -> assertThat(
                        manifest.existingFilesCount()
                                + manifest.addedFilesCount())
                        .isEqualTo(half));
        assertThat(rows(table)).isEqualTo(before);
        assertThat(snapshots(table)).isEqualTo(snapshotsBefore + 1);
        assertThat(maintenance.rewriteManifests(table)).isZero();
        assertThat(snapshots(table)).isEqualTo(snapshotsBefore + 1);
    }
}
