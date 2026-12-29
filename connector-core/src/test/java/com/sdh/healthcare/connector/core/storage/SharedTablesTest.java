/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.storage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.core.GatedFileIO;
import com.sdh.healthcare.connector.core.TestPostgres;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link SharedTables}: two threads reading one table again, on a
 * JDBC catalog whose metadata reads a test can hold.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class SharedTablesTest
{

    /** The catalog's name; its tables are in embedded Postgres. */
    private final String name = "shared_" + UUID.randomUUID().toString()
            .replace("-", "").substring(0, 12);

    /** Creates the tests; JUnit runs each test on a new instance. */
    SharedTablesTest()
    {
    }

    /**
     * A new client of the catalog, as each pod has.
     *
     * @return it
     */
    private Catalog client()
    {
        JdbcCatalog catalog = new JdbcCatalog();
        catalog.initialize(name, Map.of(
                CatalogProperties.URI, TestPostgres.jdbcUrl(),
                CatalogProperties.WAREHOUSE_LOCATION, "memory://" + name,
                CatalogProperties.FILE_IO_IMPL, GatedFileIO.class.getName(),
                "jdbc.schema-version", "V1"));
        return catalog;
    }

    /**
     * Appends a file, that needn't exist, making a new version.
     *
     * @param table the table
     */
    private static void append(Table table)
    {
        table.newFastAppend().appendFile(DataFiles.builder(table.spec())
                .withPath(table.location() + "/data/" + UUID.randomUUID()
                        + ".parquet")
                .withFormat(FileFormat.PARQUET).withFileSizeInBytes(10)
                .withRecordCount(1).build()).commit();
    }

    /**
     * A thread that has read a table again goes on seeing at least that
     * version, though another thread's slower read of an older one ends
     * after it: a check of what is stored would otherwise miss rows.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void aSlowReadDoesNotPutAnOlderVersionBack() throws Exception
    {
        Table elsewhere = IngestTables.splitRecords(client(), "ns");
        Table table = IngestTables.splitRecords(client(), "ns");
        append(elsewhere);
        GatedFileIO.Gate gate = new GatedFileIO.Gate();
        try (ExecutorService threads =
                Executors.newVirtualThreadPerTaskExecutor())
        {
            Future<?> slow = threads.submit(() ->
            {
                GatedFileIO.holdNextRead(gate);
                table.refresh();
            });
            assertThat(gate.reached().await(10, TimeUnit.SECONDS)).isTrue();
            append(elsewhere);
            long newest = elsewhere.currentSnapshot().snapshotId();
            Future<Long> seen = threads.submit(() ->
            {
                table.refresh();
                slow.get();
                return table.currentSnapshot().snapshotId();
            });
            // The version loaded can be read meanwhile, waiting for no one.
            assertThat(threads.submit(table::schema)
                    .get(5, TimeUnit.SECONDS)).isNotNull();
            Thread.sleep(300);
            gate.open().countDown();
            assertThat(seen.get(20, TimeUnit.SECONDS)).isEqualTo(newest);
        }
    }

    /**
     * A table is made safe once, and one its catalog no longer has is said
     * to be gone when it is read again.
     */
    @Test
    void aTableIsWrappedOnceAndADroppedOneIsGone()
    {
        Catalog catalog = client();
        Table table = IngestTables.splitRecords(catalog, "ns");
        assertThat(SharedTables.of(table)).isSameAs(table);
        catalog.dropTable(TableIdentifier.of("ns",
                IngestTables.SPLIT_RECORDS), false);
        assertThatThrownBy(table::refresh)
                .isInstanceOf(NoSuchTableException.class);
    }
}
