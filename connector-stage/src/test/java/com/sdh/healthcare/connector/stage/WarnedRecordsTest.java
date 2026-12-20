/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.contract.position.SourcePosition;
import com.sdh.healthcare.connector.contract.table.RecordIssue;
import com.sdh.healthcare.connector.contract.table.RecordsTable;
import com.sdh.healthcare.connector.stage.admin.FailureAdmin;
import com.sdh.healthcare.connector.stage.admin.WarnedRecords;
import java.io.IOException;
import java.nio.ByteBuffer;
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
 * Tests {@link WarnedRecords} (DESIGN.md (jn)): the records stored in a
 * span with warnings, the latest row of each, their errors and the rows
 * of failures, other chunks and other spans left out.
 */
class WarnedRecordsTest
{

    /** The span's start. */
    private static final Instant FROM = Instant.parse("2026-12-14T00:00:00Z");

    /** Its end. */
    private static final Instant TO = Instant.parse("2026-12-15T00:00:00Z");

    /** A warning. */
    private static final RecordIssue DATE = new RecordIssue(
            RecordIssue.Severity.WARNING, "DATE-1", new SourcePosition(40, 7));

    /** The sink. */
    private Table sink;

    /** Makes the sink. */
    @BeforeEach
    void table()
    {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Map.of(
                CatalogProperties.WAREHOUSE_LOCATION,
                "memory://wh-" + UUID.randomUUID()));
        catalog.createNamespace(Namespace.of("records"));
        sink = catalog.createTable(TableIdentifier.of("records",
                RecordsTable.DEFAULT_NAME), RecordsTable.SCHEMA,
                RecordsTable.SPEC);
    }

    /**
     * The records stored in the span with warnings are listed, each once
     * at its latest row, with its warnings alone; failed rows, later
     * chunks, rows without issues and rows outside the span aren't.
     *
     * @throws IOException if the table can't be written or read
     */
    @Test
    void listsTheRecordsStoredWithWarnings() throws IOException
    {
        UUID item = UUID.randomUUID();
        UUID other = UUID.randomUUID();
        RecordIssue error = new RecordIssue(RecordIssue.Severity.ERROR,
                "TEST-1", new SourcePosition(9, 1));
        write(Instant.parse("2026-12-14T09:00:00Z"),
                row(item, 1, 0, null, List.of(DATE)),
                row(item, 1, 1, null, List.of(DATE)),
                row(item, 2, 0, null, null),
                row(item, 3, 0, "TRANSFORM_FAILED", List.of(error)),
                row(other, 1, 0, null, List.of(DATE, error)));
        write(Instant.parse("2026-12-14T11:00:00Z"),
                row(item, 1, 0, null, List.of(DATE, DATE)));
        write(Instant.parse("2026-12-15T01:00:00Z"),
                row(item, 4, 0, null, List.of(DATE)));

        List<FailureAdmin.Warned> warned = WarnedRecords.read(sink, FROM, TO,
                10);

        assertThat(warned).extracting(FailureAdmin.Warned::itemId,
                FailureAdmin.Warned::seq).containsExactly(
                        org.assertj.core.groups.Tuple.tuple(other, 1L),
                        org.assertj.core.groups.Tuple.tuple(item, 1L));
        assertThat(warned.get(0).issues()).containsExactly(DATE);
        assertThat(warned.get(1).issues()).hasSize(2);
        assertThat(warned.get(1).storedAt())
                .isEqualTo(Instant.parse("2026-12-14T11:00:00Z"));
        assertThat(WarnedRecords.read(sink, FROM, TO, 1)).hasSize(1);
    }

    /**
     * An empty sink lists nothing.
     *
     * @throws IOException if the table can't be read
     */
    @Test
    void listsNothingInAnEmptySink() throws IOException
    {
        assertThat(WarnedRecords.read(sink, FROM, TO, 10)).isEmpty();
    }

    /**
     * A row.
     *
     * @param itemId the item
     * @param seq    the document
     * @param chunk  the chunk
     * @param error  the error code; null for none
     * @param issues the issues kept; null for none
     * @return it
     */
    private Record row(UUID itemId, long seq, int chunk, String error,
            List<RecordIssue> issues)
    {
        Record row = GenericRecord.create(sink.schema());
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
        row.setField(RecordsTable.ISSUES, issues == null ? null
                : RecordIssue.encode(issues));
        return row;
    }

    /**
     * Writes rows in one file, stored at a time.
     *
     * @param stored when
     * @param rows   the rows
     * @throws IOException if they can't be written
     */
    private void write(Instant stored, Record... rows) throws IOException
    {
        for (Record row : rows)
        {
            row.setField(RecordsTable.INGESTED_AT,
                    stored.atOffset(ZoneOffset.UTC));
        }
        PartitionKey key = new PartitionKey(sink.spec(), sink.schema());
        key.partition(new InternalRecordWrapper(sink.schema().asStruct())
                .wrap(rows[0]));
        String location = sink.locationProvider().newDataLocation(
                sink.spec(), key, UUID.randomUUID() + ".parquet");
        DataWriter<Record> writer = Parquet.writeData(
                sink.io().newOutputFile(location))
                .schema(sink.schema()).withSpec(sink.spec())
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
        sink.newAppend().appendFile(writer.toDataFile()).commit();
    }
}
