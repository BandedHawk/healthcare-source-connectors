/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.maintenance;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.core.checkpoint.TableCommitter;
import com.sdh.healthcare.connector.core.landing.LandingTables;
import com.sdh.healthcare.connector.core.pipeline.UuidV7;
import java.io.IOException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;
import org.junit.jupiter.api.Test;

/**
 * A purge that keeps a table's rows of an item with a column cleared, as
 * the landing ledger's plain SHA-256 is (RETENTION.md §2.4): the rows stay,
 * every other column as it was, and other items' rows are untouched.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ItemPurgeClearTest
{

    /** Creates the tests; JUnit runs each test on a new instance. */
    ItemPurgeClearTest()
    {
    }

    /**
     * The purged item's ledger row keeps everything but its SHA-256; a
     * second run finds nothing left to clear.
     *
     * @throws IOException if the table can't be written or read
     */
    @Test
    void theLedgerKeepsItsRowWithoutTheHash() throws IOException
    {
        Table table = ledger();
        // Item IDs as the product makes them (findsAnItemAmongFarApartItems).
        UUID purged = UuidV7.next(System.currentTimeMillis());
        UUID other = UuidV7.next(System.currentTimeMillis() + 1);
        append(table, List.of(row(table, purged, "aa".repeat(32)),
                row(table, other, "bb".repeat(32))));
        TableCommitter committer = new TableCommitter()
        {
            @Override
            public Snapshot commit(Table target,
                    Consumer<Transaction> changes)
            {
                Transaction transaction = target.newTransaction();
                changes.accept(transaction);
                transaction.commitTransaction();
                return target.currentSnapshot();
            }

            @Override
            public void verifyCurrent(Table target)
            {
            }
        };
        ItemPurge purge = new ItemPurge(committer, Set.of(purged),
                ItemPurge.BUDGET, Map.of(table.name(),
                        LandingTables.ITEM_SHA256));

        assertThat(purge.left(table)).containsEntry(purged, 1L);
        assertThat(purge.purge(table, Instant.now())).isEqualTo(1);
        table.refresh();

        assertThat(purge.left(table)).isEmpty();
        assertThat(ItemPurge.left(table, Set.of(purged, other)))
                .containsOnlyKeys(purged, other);
        assertThat(sha256(table, purged)).isNull();
        assertThat(sha256(table, other)).isEqualTo("bb".repeat(32));
        ItemPurge again = new ItemPurge(committer, Set.of(purged),
                ItemPurge.BUDGET, Map.of(table.name(),
                        LandingTables.ITEM_SHA256));
        assertThat(again.purge(table, Instant.now())).isZero();
        assertThat(again.quiet()).isTrue();
    }

    /**
     * An item's rows are found in a file whose other items' IDs are far
     * from it. Item IDs are UUIDv7, so all of them sort the same whether
     * compared signed or unsigned: Iceberg 1.12 compares UUID bounds signed
     * (apache/iceberg#14216) and would skip a file whose IDs spanned the
     * sign bit, as random (v4) UUIDs may.
     *
     * @throws IOException if the table can't be written or read
     */
    @Test
    void findsAnItemAmongFarApartItems() throws IOException
    {
        UUID early = UuidV7.next(0L);
        UUID late = UuidV7.next(0xFFFF_FFFF_FFFFL >>> 1);
        assertThat(early.getMostSignificantBits()).isNotNegative();
        assertThat(late.getMostSignificantBits()).isNotNegative();
        Table table = ledger();
        append(table, List.of(row(table, early, "aa".repeat(32)),
                row(table, late, "bb".repeat(32))));
        for (UUID each : List.of(early, late))
        {
            assertThat(ItemPurge.left(table, Set.of(each)))
                    .containsEntry(each, 1L);
            assertThat(ItemPurge.left(table, Set.of(each),
                    LandingTables.ITEM_SHA256)).containsEntry(each, 1L);
        }
    }

    /**
     * A new, empty landing ledger.
     *
     * @return it
     */
    private static Table ledger()
    {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Map.of(
                CatalogProperties.WAREHOUSE_LOCATION,
                "memory://wh-" + UUID.randomUUID()));
        catalog.createNamespace(Namespace.of("bronze"));
        return catalog.createTable(TableIdentifier.of("bronze",
                LandingTables.LEDGER), LandingTables.LEDGER_SCHEMA);
    }

    /**
     * A ledger row.
     *
     * @param table  the ledger
     * @param item   its item
     * @param sha256 its SHA-256
     * @return the row
     */
    private static Record row(Table table, UUID item, String sha256)
    {
        GenericRecord row = GenericRecord.create(table.schema());
        row.setField(LandingTables.INTAKE, "in");
        row.setField(LandingTables.SOURCE_REF_HASH, "");
        row.setField(LandingTables.SOURCE_SIZE, 1L);
        row.setField(LandingTables.SOURCE_VERSION, "");
        row.setField(LandingTables.ITEM_ID, item);
        row.setField(LandingTables.ITEM_DIGEST, "digest");
        row.setField(LandingTables.LANDED_AT,
                OffsetDateTime.now(ZoneOffset.UTC));
        row.setField(LandingTables.ITEM_SIZE, 1L);
        row.setField(LandingTables.ITEM_SHA256, sha256);
        return row;
    }

    /**
     * Appends rows in one file.
     *
     * @param table the table
     * @param rows  the rows
     * @throws IOException if the file can't be written
     */
    private static void append(Table table, List<Record> rows)
            throws IOException
    {
        String location = table.locationProvider().newDataLocation(
                FileFormat.PARQUET.addExtension(UUID.randomUUID()
                        .toString()));
        DataWriter<Record> writer = Parquet.writeData(table.io()
                .newOutputFile(location)).schema(table.schema())
                .createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).overwrite().build();
        try (writer)
        {
            rows.forEach(writer::write);
        }
        DataFile file = writer.toDataFile();
        table.newAppend().appendFile(file).commit();
    }

    /**
     * An item's SHA-256 as the ledger has it.
     *
     * @param table the ledger
     * @param item  the item
     * @return it; null if cleared
     * @throws IOException if the table can't be read
     */
    private static String sha256(Table table, UUID item) throws IOException
    {
        List<String> found = new ArrayList<>();
        try (CloseableIterable<Record> rows = IcebergGenerics.read(table)
                .build())
        {
            for (Record row : rows)
            {
                if (item.equals(row.getField(LandingTables.ITEM_ID)))
                {
                    found.add((String) row.getField(
                            LandingTables.ITEM_SHA256));
                }
            }
        }
        assertThat(found).hasSize(1);
        return found.getFirst();
    }
}
