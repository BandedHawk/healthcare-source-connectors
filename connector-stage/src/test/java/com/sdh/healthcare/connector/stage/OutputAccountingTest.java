/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.contract.table.RecordsTable;
import com.sdh.healthcare.connector.core.accounting.AccountingBalance;
import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import com.sdh.healthcare.connector.core.accounting.PointCount;
import com.sdh.healthcare.connector.core.pipeline.UuidV7;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;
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
 * Tests {@link OutputAccounting} for gold, on a gold table in memory and the
 * transform stage's registry in a real Postgres, and balances gold against
 * the transform stage's count (docs/PIPELINE-ACCOUNTING.md §2, point E).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class OutputAccountingTest
{
    /** The period counted: a UTC day. */
    private static final AccountingPeriod.Span DAY = AccountingPeriod
            .utcDays().containing(Instant.parse("2026-12-14T12:00:00Z"));

    /** When the counts are made: the next morning. */
    private static final Clock CLOCK = Clock.fixed(
            Instant.parse("2026-12-15T06:00:00Z"), ZoneOffset.UTC);

    /** An item open past this is late. */
    private static final Duration GRACE = Duration.ofHours(1);

    /** An item open past this is stuck. */
    private static final Duration STUCK = Duration.ofHours(30);

    /** The transform stage's version with a signed set. */
    private static final String SIGNED = "0.1.0/ccda@1.0.0/3f9a0c1d22b7/"
            + "91be04aa3c10" + OutputAccounting.SIGNED_BY + "a1b2c3d4e5f6";

    /** Its version with the same set deployed unsigned. */
    private static final String UNSIGNED = "0.1.0/ccda@1.0.0/3f9a0c1d22b7/"
            + "91be04aa3c10";

    /** The database. */
    private final DataSource database = StageTestSupport.database();

    /** The registry's schema. */
    private String schema;

    /** Gold. */
    private Table gold;

    /**
     * Makes the registry's tables and gold, and lets the signed version in
     * at the period's start.
     *
     * @throws SQLException if the release can't be written
     */
    @BeforeEach
    void tables() throws SQLException
    {
        schema = StageTestSupport.freshSchema();
        StageTestSupport.registry(schema, "pod-a");
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Map.of(
                CatalogProperties.WAREHOUSE_LOCATION,
                "memory://wh-" + UUID.randomUUID()));
        catalog.createNamespace(Namespace.of("gold"));
        gold = catalog.createTable(TableIdentifier.of("gold",
                RecordsTable.DEFAULT_NAME), RecordsTable.SCHEMA,
                RecordsTable.SPEC);
        new StageReleases(database, schema, "transform",
                Duration.ofSeconds(10)).createTablesIfMissing();
        letIn(SIGNED, DAY.start());
    }

    /**
     * Each record in gold must be one the registry holds as stored, and
     * each it holds as stored must be in gold; a reprocess's second line
     * is evidenced by its own row; and what the transform stage passed on
     * balances with what gold holds.
     *
     * @throws Exception if a store can't be written or read
     */
    @Test
    void checksGoldRecordByRecordAndBalancesItWithTransform()
            throws Exception
    {
        UUID whole = item(1);
        UUID unevidenced = item(2);
        UUID lost = item(3);
        UUID storing = item(4);
        UUID reprocessed = item(5);
        for (long seq : new long[] {1, 2})
        {
            registered(whole, seq, List.of(), "SENT");
            goldRow(whole, seq, null);
        }
        ended(whole, 2);
        goldRow(unevidenced, 1, null);
        registered(lost, 1, List.of(), "SENT");
        registered(storing, 1, List.of(), "CLAIMED");
        goldRow(storing, 1, null);
        registered(reprocessed, 1, List.of(), "SENT");
        registered(reprocessed, 1, List.of(1, 1, 2), "SENT");
        goldRow(reprocessed, 1, null);
        goldRow(reprocessed, 1, "1.1.2");
        ended(reprocessed, 1);

        PointCount count = new OutputAccounting(gold, database, schema,
                "transform", OutputAccounting.GOLD, CLOCK, GRACE, STUCK)
                .count(DAY);

        assertThat(count.unbalancedItems())
                .containsExactlyInAnyOrder(unevidenced, lost);
        assertThat(count.passed()).isEqualTo(4);
        assertThat(count.late()).isEqualTo(1);
        assertThat(count.inDigest().size()).isEqualTo(2);

        PointCount transform = new StageAccounting(database, schema,
                "transform", CLOCK, GRACE, STUCK).count(DAY);
        AccountingBalance.Verdict verdict = AccountingBalance.of(DAY.name(),
                List.of("transform", "gold"), List.of(transform, count));

        assertThat(verdict.links()).singleElement()
                .satisfies(link -> assertThat(link.equal()).isTrue());
        assertThat(verdict.state())
                .isEqualTo(AccountingBalance.State.UNEXPLAINED);
    }

    /**
     * Each record in gold must have been made by a version the stage had
     * let in when it was written, a few minutes' skew allowed; one made by
     * a set deployed unsigned balances, and is counted apart.
     *
     * @throws Exception if a store can't be written or read
     */
    @Test
    void checksEachRecordWasMadeByAVersionLetInThen() throws Exception
    {
        String later = UNSIGNED.replace("1.0.0", "1.1.0");
        String skewed = UNSIGNED.replace("1.0.0", "1.2.0");
        letIn(UNSIGNED, DAY.start());
        letIn(later, CLOCK.instant().plus(Duration.ofHours(6)));
        letIn(skewed, CLOCK.instant().plus(Duration.ofMinutes(3)));
        UUID signed = item(1);
        UUID unsigned = item(2);
        UUID never = item(3);
        UUID tooEarly = item(4);
        UUID withinSkew = item(5);
        Map<UUID, String> versions = Map.of(signed, SIGNED, unsigned,
                UNSIGNED, never, "0.1.0/other@9.9.9/000000000000/0", tooEarly,
                later, withinSkew, skewed);
        for (Map.Entry<UUID, String> each : versions.entrySet())
        {
            registered(each.getKey(), 1, List.of(), "SENT");
            goldRow(each.getKey(), 1, null, each.getValue());
            ended(each.getKey(), 1);
        }

        PointCount count = new OutputAccounting(gold, database, schema,
                "transform", OutputAccounting.GOLD, CLOCK, GRACE, STUCK)
                .count(DAY);

        assertThat(count.unbalancedItems())
                .containsExactlyInAnyOrder(never, tooEarly);
        assertThat(count.passed()).isEqualTo(3);
        assertThat(count.unsignedSet()).isEqualTo(2);
        assertThat(AccountingBalance.of(DAY.name(), List.of("gold"),
                List.of(count)).reasons())
                .contains("gold: 2 made by a set deployed unsigned");
    }

    /**
     * Records a release of the transform stage let in at a time.
     *
     * @param version its one version
     * @param at      when
     * @throws SQLException if it can't be written
     */
    private void letIn(String version, Instant at) throws SQLException
    {
        try (Connection connection = database.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "INSERT INTO " + schema + ".stage_release (stage,"
                                + " digest, versions, let_in_by, at)"
                                + " VALUES ('transform', 'd', ?, 'test',"
                                + " ?)"))
        {
            statement.setArray(1, connection.createArrayOf("text",
                    new String[] {version}));
            statement.setTimestamp(2, Timestamp.from(at));
            statement.executeUpdate();
        }
    }

    /**
     * An item of the period, given its ID at an hour.
     *
     * @param hour the hour, UTC
     * @return its ID
     */
    private static UUID item(int hour)
    {
        return UuidV7.next(DAY.start().plus(Duration.ofHours(hour))
                .toEpochMilli());
    }

    /**
     * Writes a transform registry row for a record.
     *
     * @param itemId the item
     * @param seq    its number
     * @param line   its line
     * @param state  its state
     * @throws SQLException if it can't be written
     */
    private void registered(UUID itemId, long seq, List<Integer> line,
            String state) throws SQLException
    {
        try (Connection connection = database.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "INSERT INTO " + schema + ".stage_record (stage,"
                                + " item_id, record_id, state, owner,"
                                + " attempts, seq, generation, line)"
                                + " VALUES ('transform', ?, ?, ?, 'pod-a',"
                                + " 1, ?, 1, ?)"))
        {
            statement.setObject(1, itemId);
            statement.setString(2, "r" + seq + "-" + line);
            statement.setString(3, state);
            statement.setLong(4, seq);
            statement.setArray(5, connection.createArrayOf("integer",
                    line.toArray()));
            statement.executeUpdate();
        }
    }

    /**
     * Marks an item's end sent by the transform stage, with what it passed
     * on.
     *
     * @param itemId the item
     * @param passed the records passed on
     * @throws SQLException if it can't be written
     */
    private void ended(UUID itemId, long passed) throws SQLException
    {
        try (Connection connection = database.getConnection();
                PreparedStatement statement = connection.prepareStatement(
                        "INSERT INTO " + schema + ".stage_item (stage,"
                                + " item_id, expected, done, failed,"
                                + " completed_at, passed) VALUES"
                                + " ('transform', ?, ?, ?, 0, ?, ?)"))
        {
            statement.setObject(1, itemId);
            statement.setLong(2, passed);
            statement.setLong(3, passed);
            statement.setTimestamp(4, Timestamp.from(CLOCK.instant()));
            statement.setLong(5, passed);
            statement.executeUpdate();
        }
    }

    /**
     * Appends a record's one chunk to gold.
     *
     * @param itemId the item
     * @param seq    its number
     * @param line   its line text; null for the first
     * @throws IOException if it can't be written
     */
    private void goldRow(UUID itemId, long seq, String line)
            throws IOException
    {
        goldRow(itemId, seq, line, SIGNED);
    }

    /**
     * Appends a record's one chunk to gold, made by a version.
     *
     * @param itemId  the item
     * @param seq     its number
     * @param line    its line text; null for the first
     * @param version the version that made it
     * @throws IOException if it can't be written
     */
    private void goldRow(UUID itemId, long seq, String line, String version)
            throws IOException
    {
        Record row = GenericRecord.create(gold.schema());
        row.setField(RecordsTable.RECORD_ID, "out-" + seq + "-" + line);
        row.setField(RecordsTable.ITEM_ID, itemId);
        row.setField(RecordsTable.SEQ, seq);
        row.setField(RecordsTable.CHUNK_INDEX, 0);
        row.setField(RecordsTable.CHUNK_COUNT, 1);
        row.setField(RecordsTable.SOURCE_OFFSET, 0L);
        row.setField(RecordsTable.SOURCE_LENGTH, 1L);
        row.setField(RecordsTable.FORMAT, "fhir");
        row.setField(RecordsTable.PLAINTEXT_LENGTH, 1L);
        row.setField(RecordsTable.CIPHERTEXT, ByteBuffer.wrap(new byte[1]));
        row.setField(RecordsTable.BDK_WRAPPED, ByteBuffer.wrap(new byte[1]));
        row.setField(RecordsTable.KEK_REF, "kek");
        row.setField(RecordsTable.BATCH_ID, itemId);
        row.setField(RecordsTable.INGESTED_AT,
                CLOCK.instant().atOffset(ZoneOffset.UTC));
        row.setField(RecordsTable.CONTENT_TYPE, "application/fhir+json");
        row.setField(RecordsTable.GENERATION, 1);
        row.setField(RecordsTable.LINE, line);
        row.setField(RecordsTable.STAGE_VERSION, version);
        PartitionKey key = new PartitionKey(gold.spec(), gold.schema());
        key.partition(new InternalRecordWrapper(gold.schema().asStruct())
                .wrap(row));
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
            writer.write(row);
        }
        gold.newAppend().appendFile(writer.toDataFile()).commit();
    }
}
