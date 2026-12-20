/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.contract.table.RecordsTable;
import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link GoldFiles}: a period's files planned once, each slice
 * reading only the files that can hold its items, and only first chunks of
 * records that passed.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class GoldFilesTest
{
    /** The period: a UTC day. */
    private static final AccountingPeriod.Span DAY = AccountingPeriod
            .utcDays().containing(Instant.parse("2026-12-14T12:00:00Z"));

    /** When the rows are stored: later the same day. */
    private static final Instant STORED = Instant.parse(
            "2026-12-14T20:00:00Z");

    /** Gold. */
    private Table gold;

    /**
     * Makes gold in memory.
     */
    @BeforeEach
    void table()
    {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Map.of(
                CatalogProperties.WAREHOUSE_LOCATION,
                "memory://wh-" + UUID.randomUUID()));
        catalog.createNamespace(Namespace.of("gold"));
        gold = catalog.createTable(TableIdentifier.of("gold",
                RecordsTable.DEFAULT_NAME), RecordsTable.SCHEMA,
                RecordsTable.SPEC);
    }

    /**
     * A slice reads the rows of its own items only, first chunks of records
     * that passed, from the files that can hold them; a slice no file can
     * hold reads nothing.
     *
     * @throws IOException if gold can't be written
     */
    @Test
    void readsOnlyTheFilesASliceCanHold() throws IOException
    {
        UUID one = item(1);
        UUID two = item(1);
        UUID later = item(5);
        write(STORED, row(one, 1, 0, null), row(one, 1, 1, null),
                row(two, 1, 0, null), row(two, 2, 0, "TRANSFORM_FAILED"));
        write(STORED, row(later, 1, 0, null));

        GoldFiles files = new GoldFiles(gold, DAY);

        assertThat(files.files()).hasSize(2);
        assertThat(files.rows(slice(1), List.of(RecordsTable.SEQ)))
                .extracting(row -> row.getField(RecordsTable.ITEM_ID))
                .containsExactlyInAnyOrder(one, two);
        assertThat(files.rows(slice(5), List.of(RecordsTable.SEQ)))
                .extracting(row -> row.getField(RecordsTable.ITEM_ID))
                .containsExactly(later);
        assertThat(files.files().stream()
                .filter(planned -> planned.overlaps(slice(3))))
                .isEmpty();
        assertThat(files.rows(slice(3), List.of(RecordsTable.SEQ)))
                .isEmpty();
    }

    /**
     * Gold's day partitions from before the period began, beyond the clock
     * allowance, aren't planned: a record can't be stored before its item
     * landed.
     *
     * @throws IOException if gold can't be written
     */
    @Test
    void leavesOutPartitionsFromBeforeThePeriod() throws IOException
    {
        UUID kept = item(2);
        write(STORED, row(kept, 1, 0, null));
        write(DAY.start().minus(Duration.ofDays(3)), row(item(2), 1, 0,
                null));

        GoldFiles files = new GoldFiles(gold, DAY);

        assertThat(files.files()).hasSize(1);
        assertThat(files.rows(slice(2), List.of(RecordsTable.SEQ)))
                .extracting(row -> row.getField(RecordsTable.ITEM_ID))
                .containsExactly(kept);
    }

    /**
     * An empty table plans nothing.
     */
    @Test
    void plansNothingInAnEmptyTable()
    {
        GoldFiles files = new GoldFiles(gold, DAY);

        assertThat(files.files()).isEmpty();
        assertThat(files.rows(slice(0), List.of(RecordsTable.SEQ)))
                .isEmpty();
    }

    /**
     * An item that landed in an hour of the day.
     *
     * @param hour the hour, UTC
     * @return its ID
     */
    private static UUID item(int hour)
    {
        long millis = DAY.start().plus(Duration.ofHours(hour))
                .plusSeconds(Math.floorMod(UUID.randomUUID()
                        .getLeastSignificantBits(), 3000L)).toEpochMilli();
        long most = (millis << 16) | 0x7000L
                | (UUID.randomUUID().getMostSignificantBits() & 0x0fffL);
        long least = (UUID.randomUUID().getLeastSignificantBits()
                & 0x3fffffffffffffffL) | 0x8000000000000000L;
        return new UUID(most, least);
    }

    /**
     * An hour's slice of the day.
     *
     * @param hour the hour, UTC
     * @return its lowest and highest item IDs
     */
    private static UUID[] slice(int hour)
    {
        Instant start = DAY.start().plus(Duration.ofHours(hour));
        return AccountingPeriod.idRange(new AccountingPeriod.Span(start,
                start.plus(Duration.ofHours(1))));
    }

    /**
     * A gold row.
     *
     * @param itemId the item
     * @param seq    the record's number
     * @param chunk  its chunk
     * @param error  its error code; null if it passed
     * @return the row, stamped stored when written
     */
    private Record row(UUID itemId, long seq, int chunk, String error)
    {
        Record row = GenericRecord.create(gold.schema());
        row.setField(RecordsTable.RECORD_ID, "r" + seq);
        row.setField(RecordsTable.ITEM_ID, itemId);
        row.setField(RecordsTable.SEQ, seq);
        row.setField(RecordsTable.CHUNK_INDEX, chunk);
        row.setField(RecordsTable.CHUNK_COUNT, 2);
        row.setField(RecordsTable.SOURCE_OFFSET, 0L);
        row.setField(RecordsTable.SOURCE_LENGTH, 1L);
        row.setField(RecordsTable.FORMAT, "fhir");
        row.setField(RecordsTable.PLAINTEXT_LENGTH, 1L);
        row.setField(RecordsTable.CIPHERTEXT, ByteBuffer.wrap(new byte[1]));
        row.setField(RecordsTable.BDK_WRAPPED, ByteBuffer.wrap(new byte[1]));
        row.setField(RecordsTable.KEK_REF, "kek");
        row.setField(RecordsTable.BATCH_ID, itemId);
        row.setField(RecordsTable.CONTENT_TYPE, "application/fhir+json");
        row.setField(RecordsTable.GENERATION, 1);
        row.setField(RecordsTable.ERROR_CODE, error);
        return row;
    }

    /**
     * Writes rows to gold as one data file, in one commit.
     *
     * @param stored when they were stored
     * @param rows   the rows
     * @throws IOException if the file can't be written
     */
    private void write(Instant stored, Record... rows) throws IOException
    {
        for (Record row : rows)
        {
            row.setField(RecordsTable.INGESTED_AT,
                    stored.atOffset(ZoneOffset.UTC));
        }
        PartitionKey key = new PartitionKey(gold.spec(), gold.schema());
        key.partition(new InternalRecordWrapper(gold.schema().asStruct())
                .wrap(rows[0]));
        String location = gold.locationProvider().newDataLocation(
                gold.spec(), key, UUID.randomUUID() + ".parquet");
        DataWriter<Record> writer = Parquet.writeData(
                gold.io().newOutputFile(location))
                .schema(gold.schema()).withSpec(gold.spec())
                .withPartition(key)
                .createWriterFunc(GenericParquetWriter::create)
                .overwrite().build();
        try (writer)
        {
            for (Record row : rows)
            {
                writer.write(row);
            }
        }
        gold.newAppend().appendFile(writer.toDataFile()).commit();
    }
}
