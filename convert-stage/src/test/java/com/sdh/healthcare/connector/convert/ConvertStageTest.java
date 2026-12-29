/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.convert;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.crypto.ECDSASigner;
import com.sdh.healthcare.connector.broker.receive.BatchHandler;
import com.sdh.healthcare.connector.broker.receive.BrokerMessage;
import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.contract.jose.MessageOpener;
import com.sdh.healthcare.connector.contract.jose.MessageSealer;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.ItemConverted;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.ItemSplit;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordInStorage;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordSplit;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordStored;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.StorageRef;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage;
import com.sdh.healthcare.connector.contract.message.Lineage;
import com.sdh.healthcare.connector.contract.message.StageMessages;
import com.sdh.healthcare.connector.contract.table.DataFileRows;
import com.sdh.healthcare.connector.contract.table.RecordsTable;
import com.sdh.healthcare.connector.core.convert.ConverterRegistry;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.failure.FailureReason;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import com.sdh.healthcare.connector.core.publish.MessagePublisher;
import com.sdh.healthcare.connector.core.publish.OutboundMessage;
import com.sdh.healthcare.connector.core.storage.CommittedRecords;
import com.sdh.healthcare.connector.core.storage.IngestTables;
import com.sdh.healthcare.connector.core.storage.RecordBatchWriter.RecordInput;
import com.sdh.healthcare.connector.core.storage.RecordBatchWriter.WrittenRecord;
import com.sdh.healthcare.connector.core.storage.RecordBatchWriter;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.reader.QueueReader;
import com.sdh.healthcare.connector.record.RecordReconciler;
import com.sdh.healthcare.connector.record.RecordStageProcessor;
import com.sdh.healthcare.connector.record.RecordTable;
import com.sdh.healthcare.connector.record.SourceInputs;
import com.sdh.healthcare.connector.stage.ItemEndResender;
import com.sdh.healthcare.connector.stage.ReprocessStore;
import com.sdh.healthcare.connector.stage.StageRegistry;
import com.sdh.healthcare.connector.stage.StageWorker;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.logs.SdkLoggerProvider;
import io.opentelemetry.sdk.logs.export.SimpleLogRecordProcessor;
import io.opentelemetry.sdk.testing.exporter.InMemoryLogRecordExporter;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.crypto.KeyGenerator;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for the convert stage as it runs: the shared worker with the
 * shared record stage's {@link RecordStageProcessor} and the
 * {@link ConvertTransform}, its registry on a real Postgres, and the
 * {@link RecordReconciler}.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ConvertStageTest
{

    /** The namespace both tables are in. */
    static final String NS = "sdh_ingest";

    /** The KEK the tables' data keys are wrapped with. */
    static final String KEK = "records-kek/1";

    /** When the records were split. */
    static final Instant SPLIT_AT = Instant.parse("2026-11-06T10:00:00Z");

    /** Gives each test its own registry schema. */
    static final AtomicInteger SCHEMAS = new AtomicInteger();

    /** The registry's database. */
    static EmbeddedPostgres postgres;

    /** Signs what the split stage sends. */
    KeyPair splitSigner;

    /** The convert stage's own key, which its input is sealed to. */
    KeyPair recipient;

    /** Signs what the convert stage sends. */
    KeyPair signer;

    /** The next stage's key, which the convert stage's output is sealed to. */
    KeyPair downstream;

    /** Holds the KEK. */
    AesKeyWrapProvider kms;

    /** The catalog, named "prod". */
    InMemoryCatalog catalog;

    /** The split stage's table. */
    Table splitRecords;

    /** The shared records table. */
    Table records;

    /** Reads records. */
    QueueReader reader;

    /** The registry's schema for this test. */
    String schema;

    /** The stage's registry. */
    StageRegistry registry;

    /** The stage's processor, as the worker runs it. */
    RecordStageProcessor processor;

    /** The worker. */
    StageWorker<RecordStageProcessor.Prepared> worker;

    /** What the stage sent. */
    final List<OutboundMessage> sent =
            Collections.synchronizedList(new ArrayList<>());

    /** The item. */
    final UUID item = UUID.randomUUID();

    /** Creates the tests; JUnit runs each test on a new instance. */
    ConvertStageTest()
    {
    }

    /**
     * Starts the database.
     *
     * @throws Exception if it can't start
     */
    @BeforeAll
    static void database() throws Exception
    {
        postgres = EmbeddedPostgres.start();
    }

    /**
     * Stops the database.
     *
     * @throws Exception if it can't stop
     */
    @AfterAll
    static void stopDatabase() throws Exception
    {
        postgres.close();
    }

    /**
     * Makes the keys, tables, registry and worker.
     *
     * @throws Exception if a key can't be made
     */
    @BeforeEach
    void setUp() throws Exception
    {
        splitSigner = ec();
        recipient = ec();
        signer = ec();
        downstream = ec();
        KeyGenerator aes = KeyGenerator.getInstance("AES");
        aes.init(256);
        kms = new AesKeyWrapProvider(Map.of(KEK, aes.generateKey()));
        catalog = new InMemoryCatalog();
        catalog.initialize("prod", Map.of(CatalogProperties.WAREHOUSE_LOCATION,
                "memory://wh-" + UUID.randomUUID()));
        splitRecords = IngestTables.splitRecords(catalog, NS);
        records = IngestTables.sharedRecords(catalog, NS);
        reader = QueueReader.builder().unrestricted().catalog(catalog)
                .expectedCatalogName("prod").keyProvider(kms).build();
        schema = "convert_test_" + SCHEMAS.incrementAndGet();
        registry = new StageRegistry(postgres.getPostgresDatabase(), schema,
                "convert", "pod-a", Duration.ofSeconds(10));
        registry.createTablesIfMissing();
        Clock clock = Clock.fixed(SPLIT_AT.plusSeconds(3600), ZoneOffset.UTC);
        processor = ConvertStages.processor(transform(), reader,
                ConvertStages.tables(NS, splitRecords, records, kms, KEK),
                null, clock, null);
        MessagePublisher publisher = message ->
        {
            sent.add(message);
            return CompletableFuture.completedFuture(null);
        };
        worker = new StageWorker<>(processor, registry,
                new MessageOpener(Map.of("convert", recipient.getPrivate()),
                        Map.of("split",
                                (ECPublicKey) splitSigner.getPublic())),
                new MessageSealer(
                        new ECDSASigner((ECPrivateKey) signer.getPrivate()),
                        "convert", downstream.getPublic(), "transform"),
                publisher,
                new StageWorker.Settings(2, Duration.ofMinutes(1),
                        Duration.ofSeconds(15), Duration.ofMillis(50),
                        Duration.ofSeconds(5)));
    }

    /** Stops the worker and reader. */
    @AfterEach
    void tearDown()
    {
        worker.close();
        reader.close();
    }

    /**
     * Makes a key pair on P-256.
     *
     * @return the pair
     * @throws Exception if the JDK can't
     */
    static KeyPair ec() throws Exception
    {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        return generator.generateKeyPair();
    }

    /**
     * A message as the split stage sends it, ready to receive.
     *
     * @param message the message
     * @return it sealed to the convert stage
     * @throws Exception if it can't be sealed
     */
    BrokerMessage received(ConnectorMessage message) throws Exception
    {
        MessageSealer sealer = new MessageSealer(
                new ECDSASigner((ECPrivateKey) splitSigner.getPrivate()),
                "split", recipient.getPublic(), "convert");
        return new BrokerMessage(sealer.seal(message), message.messageId(),
                Map.of());
    }

    /**
     * Writes CSV records to {@code split_records}, as the split stage does.
     *
     * @param rows the rows, each after the same header
     * @return a {@code record.split} for each
     */
    List<RecordSplit> split(String... rows)
    {
        return splitFor(item, rows);
    }

    /**
     * Writes CSV records of an item to {@code split_records}, as the split
     * stage does.
     *
     * @param itemId the item
     * @param rows   the rows, each after the same header
     * @return a {@code record.split} for each
     */
    List<RecordSplit> splitFor(UUID itemId, String... rows)
    {
        RecordBatchWriter writer = new RecordBatchWriter(splitRecords, kms,
                KEK, new RecordIds(new byte[32]), SPLIT_AT);
        long offset = 0;
        for (int seq = 0; seq < rows.length; seq++)
        {
            byte[] text = ("a,b\n" + rows[seq] + "\n").getBytes(UTF_8);
            writer.add(new RecordInput(itemId, seq, offset, "csv", text));
            offset += text.length;
        }
        DataFile file = writer.finish();
        splitRecords.newAppend().appendFile(file).commit();
        StorageRef ref = new StorageRef("prod", NS, IngestTables.SPLIT_RECORDS,
                writer.ingestedDate(),
                splitRecords.currentSnapshot().snapshotId(), writer.kekRef());
        List<RecordSplit> messages = new ArrayList<>();
        for (WrittenRecord record : writer.written())
        {
            messages.add(new RecordSplit(record.recordId(), itemId,
                    record.seq(), record.sourceOffset(),
                    record.sourceLength(), "csv", "text/csv",
                    record.plaintextLength(), record.chunkCount(), ref, null,
                    null, null, -1, null, null));
        }
        return messages;
    }

    /**
     * The messages sent of a type.
     *
     * @param type the type's wire name
     * @return how many
     */
    long sentOf(String type)
    {
        return sent.stream()
                .filter(message -> message.type().wireName().equals(type))
                .count();
    }

    /**
     * Records are converted and announced; once the {@code item.split} has
     * come and every record is stored, {@code item.converted} is sent with
     * the item's intake. A message delivered again changes nothing.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void convertsRecordsAndCompletesTheItem() throws Exception
    {
        List<RecordSplit> messages = split("1,2", "3,4");
        ItemSplit total = new ItemSplit(item, "claims", 2, 0, 20, "digest",
                null, null, null, SPLIT_AT, SPLIT_AT);
        List<BrokerMessage> batch = List.of(received(messages.get(0)),
                received(total), received(messages.get(1)));
        assertThat(worker.handle(batch))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(sentOf("record.stored")).isEqualTo(2);
        assertThat(sentOf("item.converted")).isEqualTo(1);
        assertThat(registry.completed(List.of(item))).containsExactly(item);
        // Each record, its row and the item name the version that made
        // them (STAGES.md §14.3).
        String version = processor.version(messages.get(0));
        MessageOpener opener = new MessageOpener(
                Map.of("transform", downstream.getPrivate()),
                Map.of("convert", (ECPublicKey) signer.getPublic()));
        List<ConnectorMessage> opened = new ArrayList<>();
        for (OutboundMessage message : sent)
        {
            opened.add(opener.open(message.body()));
        }
        assertThat(opened).filteredOn(m -> m instanceof RecordInStorage)
                .hasSize(2).allSatisfy(m -> assertThat(
                        ((RecordInStorage) m).version()).isEqualTo(version));
        assertThat(opened).filteredOn(ItemConverted.class::isInstance)
                .singleElement().satisfies(m -> assertThat(
                        ((ItemConverted) m).versions())
                        .containsExactly(version));
        assertThat(CommittedRecords.all(records, item)).hasSize(2)
                .allSatisfy(row -> assertThat(row.stageVersion())
                        .isEqualTo(version));

        assertThat(worker.handle(batch))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(sentOf("record.stored")).isEqualTo(2);
        assertThat(sentOf("item.converted")).isEqualTo(1);
    }

    /**
     * A record that fails conversion is stored as split and kept in the
     * convert stage's fail store, not sent on; its item isn't complete
     * while the failure is open, and gets {@code item.progress} instead,
     * naming the intake (STAGES.md §15.6).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void keepsAFailedRecordAndReportsTheItemInProgress() throws Exception
    {
        List<RecordSplit> messages = split("1,2", "3");
        ItemSplit total = new ItemSplit(item, "claims", 2, 0, 20, "digest",
                "claims.csv", null, null, SPLIT_AT, SPLIT_AT);
        assertThat(worker.handle(List.of(received(messages.get(0)),
                received(total), received(messages.get(1)))))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(sentOf("record.stored")).isEqualTo(1);
        assertThat(sentOf("item.converted")).isZero();
        assertThat(sentOf("item.progress")).isEqualTo(1);
        assertThat(registry.completed(List.of(item))).isEmpty();
        MessageOpener opener = new MessageOpener(
                Map.of("transform", downstream.getPrivate()),
                Map.of("convert", (ECPublicKey) signer.getPublic()));
        ConnectorMessage.ItemProgressed progress = null;
        for (OutboundMessage message : sent)
        {
            if (opener.open(message.body())
                    instanceof ConnectorMessage.ItemProgressed opened)
            {
                progress = opened;
            }
        }
        assertThat(progress).isNotNull();
        assertThat(progress.stage()).isEqualTo("convert");
        assertThat(progress.intake()).isEqualTo("claims");
        assertThat(progress.producerRef()).isEqualTo("claims.csv");
        assertThat(progress.recordCount()).isEqualTo(2);
        assertThat(progress.passedCount()).isEqualTo(1);
        assertThat(progress.openCount()).isEqualTo(1);
        assertThat(registry.failureStore().failures(item)).singleElement()
                .satisfies(stored ->
                {
                    assertThat(stored.failure().seq()).isEqualTo(1);
                    assertThat(stored.failure().errorCode())
                            .isEqualTo("CONVERT_CSV_FIELD_COUNT");
                    assertThat(stored.state()).isEqualTo(
                            com.sdh.healthcare.connector.core.failure
                                    .FailureStore.State.FAILED);
                });

        // Delivered again, nothing new: no second item.progress.
        assertThat(worker.handle(List.of(received(messages.get(0)),
                received(total), received(messages.get(1)))))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(sentOf("item.progress")).isEqualTo(1);
    }

    /**
     * An exact copy of an item whose record failed here is converted in
     * full (STAGES.md §15.5a): its total names the original, whose open
     * failure is flagged resent, once however often the total comes; the
     * copy's own end names the original too.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void flagsTheOriginalsFailureWhenACopyComesIn() throws Exception
    {
        List<RecordSplit> messages = split("1,2", "3");
        ItemSplit total = new ItemSplit(item, "claims", 2, 0, 20, "digest",
                "claims.csv", null, null, SPLIT_AT, SPLIT_AT);
        assertThat(worker.handle(List.of(received(messages.get(0)),
                received(total), received(messages.get(1)))))
                .isEqualTo(BatchHandler.Outcome.DONE);

        UUID copy = UUID.randomUUID();
        List<RecordSplit> copied = splitFor(copy, "1,2", "3");
        ItemSplit copyTotal = new ItemSplit(copy, "claims", 2, 0, 20,
                "digest", "claims.csv", null, null, SPLIT_AT, SPLIT_AT,
                List.of(), 1, 1, false, item);
        sent.clear();
        for (int round = 0; round < 2; round++)
        {
            assertThat(worker.handle(List.of(received(copied.get(0)),
                    received(copyTotal), received(copied.get(1)))))
                    .isEqualTo(BatchHandler.Outcome.DONE);
        }
        var failures = registry.failureStore();
        assertThat(failures.listItem(item)).singleElement()
                .satisfies(listed -> assertThat(listed.resentCount())
                        .isEqualTo(1));
        assertThat(failures.events(item, 1))
                .extracting(event -> event.resentBy())
                .containsExactly(copy);
        assertThat(failures.listItem(copy)).singleElement()
                .satisfies(listed -> assertThat(listed.resentCount())
                        .isZero());

        MessageOpener opener = new MessageOpener(
                Map.of("transform", downstream.getPrivate()),
                Map.of("convert", (ECPublicKey) signer.getPublic()));
        ConnectorMessage.ItemProgressed progress = null;
        for (OutboundMessage message : sent)
        {
            if (opener.open(message.body())
                    instanceof ConnectorMessage.ItemProgressed opened)
            {
                progress = opened;
            }
        }
        assertThat(progress).isNotNull();
        assertThat(progress.itemId()).isEqualTo(copy);
        assertThat(progress.sameAs()).isEqualTo(item);
    }

    /**
     * Checks that a record's rows are where a scan placed them: read by
     * position, they are its chunks, in order.
     *
     * @param place where the scan says its rows are
     * @param row   its first row, as the scan read it
     * @throws IOException if the data file can't be read
     */
    private void assertRowsAt(CommittedRecords.Place place,
            CommittedRecords.Row row) throws IOException
    {
        assertThat(place).isNotNull();
        List<Record> rows = DataFileRows.read(records.io(), records.schema(),
                place.file(), place.fileSize(), place.firstRow(),
                row.chunkCount(), List.of(RecordsTable.RECORD_ID,
                        RecordsTable.CHUNK_INDEX));
        assertThat(rows).hasSize(row.chunkCount());
        for (int k = 0; k < rows.size(); k++)
        {
            assertThat(rows.get(k).getField(RecordsTable.RECORD_ID))
                    .isEqualTo(row.recordId());
            assertThat(rows.get(k).getField(RecordsTable.CHUNK_INDEX))
                    .isEqualTo(k);
        }
    }

    /**
     * Checks that a record read by its place, as the patients command reads
     * it, is the record read by scan.
     *
     * @param itemId its item
     * @param row    its first row
     * @param place  where a scan placed its rows
     */
    private void assertReadsAlike(UUID itemId, CommittedRecords.Row row,
            CommittedRecords.Place place)
    {
        RecordTable table = new RecordTable("prod", NS,
                records.name().substring(records.name().lastIndexOf('.') + 1),
                records);
        long snapshot = records.currentSnapshot().snapshotId();
        ConnectorMessage.RecordLocation placed = table.location(itemId, row,
                place, snapshot);
        ConnectorMessage.RecordLocation scanned = table.location(itemId, row,
                snapshot);
        assertThat(placed.storage().hasFile()).isTrue();
        assertThat(scanned.storage().hasFile()).isFalse();
        byte[] byPlace = reader.readRecord(placed, Integer.MAX_VALUE - 8);
        byte[] byScan = reader.readRecord(scanned, Integer.MAX_VALUE - 8);
        assertThat(byPlace).isEqualTo(byScan);
    }

    /**
     * An operator's correction of a record that failed conversion is
     * converted by the worker as the record was (STAGES.md §15.6c): stored
     * as a new row of records, marked correction_of the failed one, which
     * stays, and of the record's next revision here (§15.8.5); sent on as
     * record.stored with that revision; the failure superseded; and the
     * item completed with both records passed, counting nothing failed.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void convertsAnOperatorsCorrection() throws Exception
    {
        List<RecordSplit> messages = split("1,2", "3");
        ItemSplit total = new ItemSplit(item, "claims", 2, 0, 20, "digest",
                "claims.csv", null, null, SPLIT_AT, SPLIT_AT);
        assertThat(worker.handle(List.of(received(messages.get(0)),
                received(total), received(messages.get(1)))))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(sentOf("item.progress")).isEqualTo(1);
        CommittedRecords.Row failed = CommittedRecords.all(records, item)
                .stream().filter(row -> row.errorCode() != null)
                .findFirst().orElseThrow();

        // A header and the record, as the converter takes it: synthetic.
        registry.correctionStore().submit(item, 1,
                "a,b\n3,4\n".getBytes(StandardCharsets.UTF_8), kms, KEK,
                "alice");
        worker.applyCorrections();
        worker.revisit();

        records.refresh();
        assertThat(CommittedRecords.all(records, item)).hasSize(2)
                .anySatisfy(row -> assertThat(row.recordId())
                        .isEqualTo(failed.recordId()));
        assertThat(CommittedRecords.corrections(records, item))
                .singleElement().satisfies(row ->
                {
                    assertThat(row.seq()).isEqualTo(1);
                    assertThat(row.errorCode()).isNull();
                    assertThat(row.correctionOf())
                            .isEqualTo(failed.recordId());
                    assertThat(row.lineage()).isEqualTo(Lineage.FIRST
                            .nextRevision(Lineage.CONVERT));
                });
        // Read for several items in one scan, as a reconciler reads them:
        // the same rows, in the same order, and none for an item without.
        UUID none = UUID.randomUUID();
        List<CommittedRecords.Row> both = new ArrayList<>(
                CommittedRecords.all(records, item));
        both.addAll(CommittedRecords.corrections(records, item));
        assertThat(CommittedRecords.withCorrections(records,
                List.of(none, item)))
                .containsExactly(Map.entry(none, List.of()),
                        Map.entry(item, both));
        List<UUID> many = new ArrayList<>();
        for (int k = 0; k < 2 * CommittedRecords.ITEMS_A_SCAN; k++)
        {
            many.add(UUID.randomUUID());
        }
        many.add(item);
        assertThat(CommittedRecords.withCorrections(records, many))
                .hasSize(many.size()).containsEntry(item, both);
        // Read across a span in one scan, as the patients command reads
        // it: the same records, corrections too; none outside the span.
        // Each comes with where its rows are, and they are its own.
        Instant now = SPLIT_AT.plusSeconds(3600);
        List<CommittedRecords.Row> spanned = new ArrayList<>();
        CommittedRecords.eachBetween(records, now.minus(Duration.ofDays(1)),
                now.plus(Duration.ofDays(1)), (itemId, row, place) ->
                {
                    assertThat(itemId).isEqualTo(item);
                    assertRowsAt(place, row);
                    assertReadsAlike(itemId, row, place);
                    spanned.add(row);
                });
        assertThat(spanned).containsExactlyInAnyOrderElementsOf(both);
        CommittedRecords.eachBetween(records, now.minus(Duration.ofDays(3)),
                now.minus(Duration.ofDays(2)), (itemId, row, place) ->
                {
                    throw new AssertionError("outside the span");
                });
        List<CommittedRecords.Row> ofItems = new ArrayList<>();
        CommittedRecords.eachOf(records, many, (itemId, row, place) ->
        {
            assertThat(itemId).isEqualTo(item);
            assertRowsAt(place, row);
            ofItems.add(row);
        });
        assertThat(ofItems).containsExactlyInAnyOrderElementsOf(both);
        assertThat(sentOf("record.stored")).isEqualTo(2);
        assertThat(sentOf("item.converted")).isEqualTo(1);
        assertThat(registry.failureStore().failure(item, 1)).get()
                .extracting(FailureStore.Stored::state)
                .isEqualTo(FailureStore.State.SUPERSEDED);
        MessageOpener opener = new MessageOpener(
                Map.of("transform", downstream.getPrivate()),
                Map.of("convert", (ECPublicKey) signer.getPublic()));
        for (OutboundMessage message : sent)
        {
            ConnectorMessage opened = opener.open(message.body());
            if (opened instanceof ItemConverted converted)
            {
                assertThat(converted.recordCount()).isEqualTo(2);
                assertThat(converted.failedRecordCount()).isZero();
            }
            if (opened instanceof RecordStored stored && stored.seq() == 1)
            {
                // What it resolves (STAGES.md §15.6e), as its revision.
                assertThat(stored.resolves()).isEqualTo(failed.recordId());
                assertThat(stored.lineage()).isEqualTo(Lineage.FIRST
                        .nextRevision(Lineage.CONVERT));
            }
        }

    }

    /**
     * A reprocess of a record (STAGES.md §15.8.4) reads its piece from
     * {@code split_records}, the current one at its place, and sends it to
     * the stage itself; taken back, it is converted again as the record's
     * next revision here: a new row of {@code records} with the cause and
     * the run, and a {@code record.stored} saying what it is a revision
     * of.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void reprocessesARecordFromItsPiece() throws Exception
    {
        List<RecordSplit> messages = split("1,2", "3,4");
        ItemSplit total = new ItemSplit(item, "claims", 2, 0, 20, "digest",
                null, null, null, SPLIT_AT, SPLIT_AT);
        assertThat(worker.handle(List.of(received(messages.get(0)),
                received(messages.get(1)), received(total))))
                .isEqualTo(BatchHandler.Outcome.DONE);
        worker.close();
        SourceInputs inputs = new SourceInputs(
                ConvertStages.source(NS, splitRecords),
                StageMessages.CONVERT);
        assertThat(inputs.current(item)).hasSize(2).allSatisfy(input ->
        {
            assertThat(input.failed()).isFalse();
            assertThat(input.chosen().input()).isEqualTo(Lineage.FIRST);
        });
        List<OutboundMessage> self =
                Collections.synchronizedList(new ArrayList<>());
        ReprocessStore runs = new ReprocessStore(
                postgres.getPostgresDatabase(), schema,
                "convert", Duration.ofSeconds(10));
        worker = selfSending(runs, inputs, self);
        UUID runId = runs.record("--item-id " + item + " --seq 1", "alice",
                "test-build", id -> FailureReason.seal(kms, KEK, id, -2, 1,
                        "synthetic reason"),
                List.of(inputs.current(item).get(1).chosen()));
        worker.reprocess();
        assertThat(self).hasSize(1);
        assertThat(worker.handle(List.of(new BrokerMessage(
                self.get(0).body(), self.get(0).messageId(), Map.of()))))
                .isEqualTo(BatchHandler.Outcome.DONE);

        Lineage next = Lineage.FIRST.withRevision(Lineage.CONVERT, 2);
        records.refresh();
        List<Record> rows = new ArrayList<>();
        try (CloseableIterable<Record> read =
                IcebergGenerics.read(records).build())
        {
            read.forEach(rows::add);
        }
        assertThat(rows).hasSize(3)
                .filteredOn(row -> row.getField("cause") != null)
                .singleElement().satisfies(row ->
                {
                    assertThat(row.getField("seq")).isEqualTo(1L);
                    assertThat(row.getField("cause")).isEqualTo("reprocess");
                    assertThat(row.getField("run_id"))
                            .isEqualTo(runId.toString());
                    assertThat(row.getField("line")).isEqualTo("1.2");
                });
        MessageOpener downstreamOpener = new MessageOpener(
                Map.of("transform", downstream.getPrivate()),
                Map.of("convert", (ECPublicKey) signer.getPublic()));
        RecordStored made = (RecordStored) downstreamOpener.open(
                sent.getLast().body());
        assertThat(made.lineage()).isEqualTo(next);
        assertThat(made.cause().runId()).isEqualTo(runId);
        assertThat(made.cause().revisionOf()).isNotNull();
        assertThat(runs.objects(runId)).singleElement().satisfies(object ->
        {
            assertThat(object.outcome()).isEqualTo("stored");
            assertThat(object.sameOutput()).isTrue();
        });
    }

    /**
     * A record an operator's correction made at the split stage, whose
     * {@code record.split} never came, is rebuilt by the reconciler as any
     * other (STAGES.md §15.6d).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void reconcilesARecordCorrectedAtTheSplitStage() throws Exception
    {
        List<RecordSplit> messages = split("1,2");
        RecordBatchWriter writer = new RecordBatchWriter(splitRecords, kms,
                KEK, new RecordIds(new byte[32]), SPLIT_AT);
        writer.correction(item, 1, "the-failed-piece");
        writer.add(new RecordInput(item, 1, 8, "csv",
                "a,b\n3,4\n".getBytes(UTF_8)));
        splitRecords.newAppend().appendFile(writer.finish()).commit();
        String corrected = writer.written().get(0).recordId();
        assertThat(worker.handleOpened(List.of(messages.get(0))))
                .isEqualTo(BatchHandler.Outcome.DONE);

        assertThat(reconcilerAt(SPLIT_AT.plusSeconds(3600)).reconcile())
                .isEqualTo(1);
        assertThat(registry.knownRecords(item)).containsExactlyInAnyOrder(
                messages.get(0).recordId(), corrected);
    }

    /**
     * A worker for the stage that has an input of its own, for reprocess
     * and {@code record.recovered} messages, signed as {@code
     * convert-self}.
     *
     * @param runs   the stage's reprocess runs
     * @param inputs its input as the split stage stored it
     * @param self   what it sends to its own input, added to
     * @return the worker
     * @throws JOSEException if a signer can't be made
     */
    StageWorker<RecordStageProcessor.Prepared> selfSending(
            ReprocessStore runs, SourceInputs inputs,
            List<OutboundMessage> self) throws JOSEException
    {
        MessageOpener opener = new MessageOpener(
                Map.of("convert", recipient.getPrivate()),
                Map.of("split", (ECPublicKey) splitSigner.getPublic(),
                        "convert-self", (ECPublicKey) signer.getPublic()));
        return new StageWorker<>(processor, registry, opener,
                new MessageSealer(
                        new ECDSASigner((ECPrivateKey) signer.getPrivate()),
                        "convert", downstream.getPublic(), "transform"),
                message ->
                {
                    sent.add(message);
                    return CompletableFuture.completedFuture(null);
                },
                new StageWorker.Settings(2, Duration.ofMinutes(1),
                        Duration.ofSeconds(15), Duration.ofMillis(50),
                        Duration.ofSeconds(5)),
                new StageWorker.Reprocessing(runs, inputs, new MessageSealer(
                        new ECDSASigner((ECPrivateKey) signer.getPrivate()),
                        "convert-self", recipient.getPublic(), "convert"),
                        message ->
                        {
                            self.add(message);
                            return CompletableFuture.completedFuture(null);
                        }, "convert-self"));
    }

    /**
     * Where the stage has an input of its own, the reconciler sends the
     * item short of a record there by name, a {@code record.recovered},
     * reading nothing; the pod that takes it reads the record's piece from
     * {@code split_records} and converts it, as one rebuilt.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void reconcilesByNameThroughItsOwnInput() throws Exception
    {
        List<RecordSplit> messages = split("1,2", "3,4");
        assertThat(worker.handleOpened(List.of(messages.get(0))))
                .isEqualTo(BatchHandler.Outcome.DONE);
        worker.close();
        List<OutboundMessage> self =
                Collections.synchronizedList(new ArrayList<>());
        worker = selfSending(new ReprocessStore(
                postgres.getPostgresDatabase(), schema, "convert",
                Duration.ofSeconds(10)), new SourceInputs(
                        ConvertStages.source(NS, splitRecords),
                        StageMessages.CONVERT), self);
        RecordReconciler reconciler =
                reconcilerAt(SPLIT_AT.plusSeconds(3600));

        assertThat(reconciler.reconcile()).isOne();
        assertThat(self).singleElement().satisfies(message -> assertThat(
                message.type().wireName()).isEqualTo("record.recovered"));
        assertThat(registry.knownRecords(item))
                .containsExactly(messages.get(0).recordId());
        assertThat(worker.handle(List.of(new BrokerMessage(
                self.get(0).body(), self.get(0).messageId(), Map.of()))))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(registry.knownRecords(item)).containsExactlyInAnyOrder(
                messages.get(0).recordId(), messages.get(1).recordId());
        assertThat(sentOf("record.stored")).isEqualTo(2);
        // Its end, lost too, is asked for as its records are taken, not
        // by another run.
        assertThat(endsAskedFor()).containsExactly(item);
    }

    /**
     * An item short of its records and its end, as a restore leaves one,
     * has its end asked for by the run that makes its records again: a
     * second run came 15 minutes later or more (the AWS drill of
     * 2026-12-27).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void asksForTheEndInTheRunThatMakesTheRecordsAgain() throws Exception
    {
        split("1,2", "3,4");

        assertThat(reconcilerAt(SPLIT_AT.plusSeconds(3600)).reconcile())
                .isEqualTo(2);
        assertThat(endsAskedFor()).containsExactly(item);
        assertThat(worker.handle(List.of(received(new ItemSplit(item,
                "claims", 2, 0, 20, "digest", null, null, null, SPLIT_AT,
                SPLIT_AT))))).isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(sentOf("item.converted")).isEqualTo(1);
        assertThat(endsAskedFor()).isEmpty();
    }

    /**
     * The items whose ends this stage has asked the split stage for, and
     * which haven't come.
     *
     * @return the items
     * @throws InterruptedException if interrupted
     */
    private List<UUID> endsAskedFor() throws InterruptedException
    {
        List<UUID> asked = new ArrayList<>();
        ItemEndResender.of(postgres.getPostgresDatabase(), schema, "split",
                asked::add, Duration.ofSeconds(10)).resend();
        return asked;
    }

    /**
     * A record whose {@code record.split} never came is found by the
     * reconciler, rebuilt from its row and converted; an item whose
     * records are all here but whose {@code item.split} never came is
     * reported, and completed once it comes.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void reconcilesRecordsWhoseMessagesWereLost() throws Exception
    {
        List<RecordSplit> messages = split("1,2", "3,4");
        assertThat(worker.handleOpened(List.of(messages.get(0))))
                .isEqualTo(BatchHandler.Outcome.DONE);
        RecordReconciler reconciler =
                reconcilerAt(SPLIT_AT.plusSeconds(3600));

        assertThat(reconciler.reconcile()).isEqualTo(1);
        assertThat(registry.knownRecords(item)).containsExactlyInAnyOrder(
                messages.get(0).recordId(), messages.get(1).recordId());
        assertThat(sentOf("record.stored")).isEqualTo(2);
        InMemoryLogRecordExporter events = InMemoryLogRecordExporter.create();
        try (OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setLoggerProvider(SdkLoggerProvider.builder()
                        .addLogRecordProcessor(
                                SimpleLogRecordProcessor.create(events))
                        .build())
                .build())
        {
            // The total is missing on each run, but audited once.
            Telemetry.install(sdk);
            assertThat(reconciler.reconcile()).isZero();
            assertThat(reconciler.reconcile()).isZero();
            assertThat(events.getFinishedLogRecordItems().stream()
                    .filter(event -> "sdh.audit.stage.item_total_missing"
                            .equals(event.getEventName())))
                    .singleElement().satisfies(event -> assertThat(
                            event.getAttributes().asMap()).containsEntry(
                                    AttributeKey.longKey("sdh.count"), 2L));
        }
        finally
        {
            Telemetry.install(OpenTelemetry.noop());
        }
        assertThat(sentOf("item.converted")).isZero();
        // Marked for the split stage, which finds it here and sends its
        // item.split again (STAGES.md §13.2).
        List<UUID> asked = new ArrayList<>();
        ItemEndResender split = ItemEndResender.of(
                postgres.getPostgresDatabase(), schema, "split", itemId ->
                {
                    asked.add(itemId);
                    return true;
                }, Duration.ofSeconds(10));
        assertThat(split.resend()).isOne();
        assertThat(asked).containsExactly(item);

        ItemSplit total = new ItemSplit(item, "claims", 2, 0, 20, "digest",
                null, null, null, SPLIT_AT, SPLIT_AT);
        assertThat(worker.handle(List.of(received(total))))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(sentOf("item.converted")).isEqualTo(1);
        assertThat(split.resend()).isZero();
        // And this stage's own end, sent again for the transform stage.
        assertThat(worker.resendEnd(item)).isTrue();
        assertThat(sentOf("item.converted")).isEqualTo(2);
        OutboundMessage stored = sent.stream()
                .filter(message -> message.type().wireName()
                        .equals("record.stored"))
                .findFirst().orElseThrow();
        assertThat(stored.itemId()).isEqualTo(item);
        // A record split more recently than the grace isn't looked at.
        RecordReconciler early = reconcilerAt(SPLIT_AT.plusSeconds(60));
        assertThat(early.reconcile()).isZero();
    }

    /**
     * A record another pod claimed and never stored, its message lost with
     * that pod's batch, is left while the claim lives, then rebuilt once it
     * has expired and converted as a second attempt; the item completes.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void reconcilesARecordLeftClaimed() throws Exception
    {
        List<RecordSplit> messages = split("1,2", "3,4");
        assertThat(worker.handleOpened(List.of(messages.get(0))))
                .isEqualTo(BatchHandler.Outcome.DONE);
        ItemSplit total = new ItemSplit(item, "claims", 2, 0, 20, "digest",
                null, null, null, SPLIT_AT, SPLIT_AT);
        assertThat(worker.handle(List.of(received(total))))
                .isEqualTo(BatchHandler.Outcome.DONE);
        StageRegistry stopped = new StageRegistry(
                postgres.getPostgresDatabase(), schema, "convert",
                "pod-z", Duration.ofSeconds(10));
        String held = messages.get(1).recordId();
        stopped.claim(held, item, Duration.ofSeconds(1));
        RecordReconciler reconciler = reconcilerAt(SPLIT_AT.plusSeconds(3600));
        assertThat(reconciler.reconcile()).as("its claim lives").isZero();

        // Left to expire, as after a crash: a pod that stops in order hands
        // its claims back with their attempt (StageRegistry.release).
        Thread.sleep(1200);
        assertThat(reconciler.reconcile()).isEqualTo(1);
        assertThat(registry.item(item)).hasValueSatisfying(
                progress -> assertThat(progress.done()).isEqualTo(2));
        assertThat(sentOf("record.stored")).isEqualTo(2);
        assertThat(sentOf("item.converted")).isEqualTo(1);
        assertThat(registry.claim(held, item, Duration.ofMinutes(1)))
                .isInstanceOfSatisfying(StageRegistry.Stored.class,
                        stored -> assertThat(stored.attempts()).isEqualTo(2));
    }

    /**
     * An item whose records are all stored and whose total came, but which
     * the batch that would have completed it lost, is completed by the
     * reconciler, and audited; an item still short of its total isn't.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void completesAnItemWhoseCompletionWasLost() throws Exception
    {
        List<RecordSplit> messages = split("1,2", "3,4");
        assertThat(worker.handleOpened(List.of(messages.get(0))))
                .isEqualTo(BatchHandler.Outcome.DONE);
        ItemSplit total = new ItemSplit(item, "claims", 2, 0, 20, "digest",
                null, null, null, SPLIT_AT, SPLIT_AT);
        // As a batch that took the total, then failed before completing.
        registry.expect(item, 2, received(total).body());
        stillShortOfItsTotal();
        assertThat(worker.handleOpened(List.of(messages.get(1))))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(sentOf("item.converted")).as("its own batch completes it")
                .isEqualTo(1);

        InMemoryLogRecordExporter events = InMemoryLogRecordExporter.create();
        try (OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setLoggerProvider(SdkLoggerProvider.builder()
                        .addLogRecordProcessor(
                                SimpleLogRecordProcessor.create(events))
                        .build())
                .build())
        {
            Telemetry.install(sdk);
            UUID lost = UUID.randomUUID();
            List<RecordSplit> lostRecords = splitFor(lost, "5,6");
            assertThat(worker.handleOpened(List.of(lostRecords.get(0))))
                    .isEqualTo(BatchHandler.Outcome.DONE);
            registry.expect(lost, 1, received(new ItemSplit(lost, "claims", 1,
                    0, 10, "digest", null, null, null, SPLIT_AT, SPLIT_AT))
                    .body());
            assertThat(reconcilerAt(SPLIT_AT.plusSeconds(3600)).reconcile())
                    .isZero();
            assertThat(registry.completed(List.of(lost))).containsExactly(lost);
            assertThat(events.getFinishedLogRecordItems().stream()
                    .map(event -> event.getEventName())
                    .filter(name -> name.contains("completion_recovered")))
                    .containsExactly(
                            "sdh.audit.stage.item_completion_recovered");
        }
        finally
        {
            Telemetry.install(OpenTelemetry.noop());
        }
        assertThat(sentOf("item.converted")).isEqualTo(2);
    }

    /**
     * Runs the reconciler on an item one record short of its total: it is
     * left, not completed.
     *
     * @throws Exception if the test fails to run
     */
    void stillShortOfItsTotal() throws Exception
    {
        // The second record's message is still to come, younger than the
        // grace: nothing to rebuild or complete yet.
        assertThat(reconcilerAt(SPLIT_AT.plusSeconds(60)).reconcile())
                .isZero();
        assertThat(sentOf("item.converted")).isZero();
    }

    /**
     * A record the reconciler rebuilt that then fails is audited, since
     * its queue message isn't known: the producer's result, if one is
     * sent, names no message for it. One that is converted isn't.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void auditsARebuiltRecordThatFailsWithoutItsMessage() throws Exception
    {
        List<RecordSplit> messages = split("1,2", "3", "5,6", "8");
        RecordReconciler reconciler =
                reconcilerAt(SPLIT_AT.plusSeconds(3600));
        InMemoryLogRecordExporter events = InMemoryLogRecordExporter.create();
        try (OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setLoggerProvider(SdkLoggerProvider.builder()
                        .addLogRecordProcessor(
                                SimpleLogRecordProcessor.create(events))
                        .build())
                .build())
        {
            Telemetry.install(sdk);
            // Received as the split stage sent it, a failing record knows
            // its message, and isn't audited.
            assertThat(worker.handleOpened(List.of(messages.get(3))))
                    .isEqualTo(BatchHandler.Outcome.DONE);
            assertThat(reconciler.reconcile()).isEqualTo(3);
            assertThat(events.getFinishedLogRecordItems().stream()
                    .filter(event -> "sdh.audit.stage.placement_unknown"
                            .equals(event.getEventName())))
                    .singleElement().satisfies(event -> assertThat(
                            event.getAttributes().asMap())
                            .containsEntry(AttributeKey.longKey("sdh.seq"),
                                    1L)
                            .containsEntry(
                                    AttributeKey.stringKey("sdh.item_id"),
                                    item.toString()));
        }
        finally
        {
            Telemetry.install(OpenTelemetry.noop());
        }
    }

    /**
     * After an outage longer than the lookback, records split before it
     * whose messages were lost are still found: the run starts at the
     * watermark, not the lookback, goes a day at a time, audits that it is
     * catching up, and leaves the watermark at the grace ago. The next run
     * is an ordinary one.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void catchesUpOnAnOutageLongerThanTheLookback() throws Exception
    {
        split("1,2", "3,4");
        // The last run before the outage, an hour before the records were
        // split: it notes how far it checked.
        Instant before = SPLIT_AT.minus(Duration.ofHours(1));
        assertThat(reconcilerAt(before).reconcile()).isZero();
        assertThat(registry.checkedTo())
                .hasValue(before.minus(Duration.ofMinutes(10)));

        // Five days later, three past the lookback, the messages are gone.
        Instant after = SPLIT_AT.plus(Duration.ofDays(5));
        InMemoryLogRecordExporter events = InMemoryLogRecordExporter.create();
        try (OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setLoggerProvider(SdkLoggerProvider.builder()
                        .addLogRecordProcessor(
                                SimpleLogRecordProcessor.create(events))
                        .build())
                .build())
        {
            Telemetry.install(sdk);
            RecordReconciler reconciler = reconcilerAt(after);
            assertThat(reconciler.reconcile()).isEqualTo(2);
            assertThat(registry.checkedTo())
                    .hasValue(after.minus(Duration.ofMinutes(10)));
            assertThat(reconciler.reconcile()).as("an ordinary run")
                    .isZero();
            assertThat(events.getFinishedLogRecordItems().stream()
                    .map(event -> event.getEventName())
                    .filter(name -> name.startsWith("sdh.audit.stage."
                            + "reconcile_")))
                    .containsExactly("sdh.audit.stage.reconcile_catching_up",
                            "sdh.audit.stage.reconcile_caught_up");
            assertThat(events.getFinishedLogRecordItems().stream()
                    .filter(event -> event.getEventName()
                            .endsWith("reconcile_catching_up")))
                    .singleElement().satisfies(event -> assertThat(
                            event.getAttributes().asMap()).containsEntry(
                                    AttributeKey.longKey("sdh.count"), 6L));
        }
        finally
        {
            Telemetry.install(OpenTelemetry.noop());
        }
        assertThat(sentOf("record.stored")).isEqualTo(2);
    }

    /**
     * While a backlog is coming off the queue, a run rebuilds nothing and
     * leaves the watermark; after waiting the most it may, it goes ahead,
     * then waits again.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void waitsForABacklogToDrainThenGoesAheadAnyway() throws Exception
    {
        split("1,2", "3,4");
        registry.noteBacklog();
        InMemoryLogRecordExporter events = InMemoryLogRecordExporter.create();
        try (OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setLoggerProvider(SdkLoggerProvider.builder()
                        .addLogRecordProcessor(
                                SimpleLogRecordProcessor.create(events))
                        .build())
                .build())
        {
            Telemetry.install(sdk);
            RecordReconciler reconciler = reconcilerAt(
                    SPLIT_AT.plus(Duration.ofHours(1)),
                    new RecordReconciler.Deferral(Duration.ofMinutes(15),
                            Duration.ofMillis(300)));
            assertThat(reconciler.reconcile()).isZero();
            assertThat(registry.knownRecords(item)).isEmpty();
            assertThat(registry.checkedTo()).as("the watermark stays")
                    .isEmpty();

            Thread.sleep(400);
            assertThat(reconciler.reconcile()).as("waited the most")
                    .isEqualTo(2);
            assertThat(registry.checkedTo()).isPresent();
            assertThat(reconciler.reconcile()).as("waits again").isZero();
            assertThat(deferrals(events)).containsExactly("BACKLOG",
                    "capped", "BACKLOG");
        }
        finally
        {
            Telemetry.install(OpenTelemetry.noop());
        }
        assertThat(sentOf("record.stored")).isEqualTo(2);
    }

    /**
     * A run that waited goes ahead soon after the wait ends, when the
     * duties ask between the scheduled runs, not at the next of them; it is
     * audited as waiting once. The scheduled run just after it waits, since
     * what was sent may still be queued, and is made up for the same way.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void goesAheadBetweenRunsOnceTheWaitIsOver() throws Exception
    {
        split("1,2", "3,4");
        registry.noteBacklog();
        InMemoryLogRecordExporter events = InMemoryLogRecordExporter.create();
        AtomicReference<Instant> now =
                new AtomicReference<>(SPLIT_AT.plus(Duration.ofHours(1)));
        InstantSource source = now::get;
        Clock clock = source.withZone(ZoneOffset.UTC);
        Duration quiet = Duration.ofSeconds(1);
        try (OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setLoggerProvider(SdkLoggerProvider.builder()
                        .addLogRecordProcessor(
                                SimpleLogRecordProcessor.create(events))
                        .build())
                .build())
        {
            Telemetry.install(sdk);
            RecordReconciler reconciler = new RecordReconciler(
                    ConvertStages.source(NS, splitRecords),
                    StageMessages.CONVERT, registry, worker, processor,
                    Duration.ofMinutes(10), Duration.ofDays(2), clock,
                    new RecordReconciler.Deferral(quiet,
                            Duration.ofHours(6)));
            assertThat(reconciler.reconcileIfWaited())
                    .as("no run has waited").isZero();
            assertThat(reconciler.reconcile()).isZero();
            assertThat(reconciler.reconcileIfWaited())
                    .as("the backlog isn't over").isZero();
            assertThat(registry.knownRecords(item)).isEmpty();

            Thread.sleep(quiet.plusMillis(200).toMillis());
            assertThat(reconciler.reconcileIfWaited()).isEqualTo(2);
            assertThat(deferrals(events)).containsExactly("BACKLOG");
            Instant checked = registry.checkedTo().orElseThrow();

            now.updateAndGet(at -> at.plusMillis(500));
            assertThat(reconciler.reconcile()).isZero();
            assertThat(reconciler.reconcileIfWaited()).isZero();
            assertThat(registry.checkedTo()).as("too soon after")
                    .contains(checked);
            now.updateAndGet(at -> at.plus(quiet));
            assertThat(reconciler.reconcileIfWaited()).isZero();
            assertThat(registry.checkedTo().orElseThrow())
                    .as("a run went ahead").isAfter(checked);
        }
        finally
        {
            Telemetry.install(OpenTelemetry.noop());
        }
        assertThat(sentOf("record.stored")).isEqualTo(2);
    }

    /**
     * At startup, with no backlog seen yet, a run waits one quiet time for
     * the pods to start receiving, then goes ahead; a wait left by an
     * earlier duties holder doesn't count.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void waitsAtStartupForTheQueueToStartDelivering() throws Exception
    {
        split("1,2", "3,4");
        // An earlier holder's backlog, long quiet, and its wait, left.
        registry.noteBacklog();
        registry.deferring();
        Thread.sleep(300);
        InMemoryLogRecordExporter events = InMemoryLogRecordExporter.create();
        try (OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setLoggerProvider(SdkLoggerProvider.builder()
                        .addLogRecordProcessor(
                                SimpleLogRecordProcessor.create(events))
                        .build())
                .build())
        {
            Telemetry.install(sdk);
            RecordReconciler reconciler = reconcilerAt(
                    SPLIT_AT.plus(Duration.ofHours(1)),
                    new RecordReconciler.Deferral(Duration.ofMillis(250),
                            Duration.ofHours(6)));
            assertThat(reconciler.reconcile()).isZero();
            assertThat(registry.knownRecords(item)).isEmpty();
            Thread.sleep(300);
            assertThat(reconciler.reconcile()).isEqualTo(2);
            assertThat(reconciler.reconcile()).as("no wait now").isZero();
            assertThat(deferrals(events)).containsExactly("STARTING");
        }
        finally
        {
            Telemetry.install(OpenTelemetry.noop());
        }
    }

    /**
     * A pod that takes the duties over from a holder that went ahead
     * recently doesn't wait at startup: the other pods kept noting any
     * backlog up to the hand-over. One whose last holder went ahead long
     * ago still waits.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void skipsTheWaitAtStartupAfterAQuickHandOver() throws Exception
    {
        split("1,2", "3,4");
        Instant now = SPLIT_AT.plus(Duration.ofHours(1));
        RecordReconciler.Deferral deferral = new RecordReconciler.Deferral(
                Duration.ofMinutes(15), Duration.ofHours(6));
        // Ahead 40 minutes ago, before the grace and two quiet times.
        registry.markChecked(now.minus(Duration.ofMinutes(40)));
        assertThat(reconcilerAt(now, deferral).reconcile()).isZero();
        registry.endDeferral();

        // Ahead 30 minutes ago: within them.
        registry.markChecked(now.minus(Duration.ofMinutes(30)));
        assertThat(reconcilerAt(now, deferral).reconcile()).isEqualTo(2);
    }

    /**
     * At startup on a stage where no backlog has ever been seen, so the
     * registry has no row for it yet, the wait still ends after one quiet
     * time. The sandbox found it didn't: the wait was never recorded.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void endsTheWaitAtStartupWithNoBacklogEverSeen() throws Exception
    {
        split("1,2", "3,4");
        RecordReconciler reconciler = reconcilerAt(
                SPLIT_AT.plus(Duration.ofHours(1)),
                new RecordReconciler.Deferral(Duration.ofMillis(250),
                        Duration.ofHours(6)));
        assertThat(reconciler.reconcile()).isZero();
        Thread.sleep(300);
        assertThat(reconciler.reconcile()).isEqualTo(2);
    }

    /**
     * The reconciler's waits audited, by reason, and {@code capped} for
     * each time it went ahead after waiting the most.
     *
     * @param events the audit events
     * @return them in order
     */
    static List<String> deferrals(InMemoryLogRecordExporter events)
    {
        return events.getFinishedLogRecordItems().stream()
                .filter(event -> event.getEventName()
                        .startsWith("sdh.audit.stage.reconcile_defer"))
                .map(event -> event.getEventName().endsWith("capped")
                        ? "capped"
                        : event.getAttributes()
                                .get(AttributeKey.stringKey("sdh.reason")))
                .toList();
    }

    /**
     * The stage's transform, with CSV headers on.
     *
     * @return it
     */
    static ConvertTransform transform()
    {
        return ConvertStages.transform(Map.of("csv.header", "true"), 1 << 20,
                "test-build");
    }

    /**
     * The stage's reconciler at a time, with a 10-minute grace, a 2-day
     * lookback and a deferral.
     *
     * @param now      the time it runs at
     * @param deferral when it waits for a backlog
     * @return the reconciler
     */
    RecordReconciler reconcilerAt(Instant now,
            RecordReconciler.Deferral deferral)
    {
        return new RecordReconciler(ConvertStages.source(NS, splitRecords),
                StageMessages.CONVERT, registry, worker, processor,
                Duration.ofMinutes(10), Duration.ofDays(2),
                Clock.fixed(now, ZoneOffset.UTC), deferral);
    }

    /**
     * The stage's reconciler at a time, with a 10-minute grace and a
     * 2-day lookback.
     *
     * @param now the time it runs at
     * @return the reconciler
     */
    RecordReconciler reconcilerAt(Instant now)
    {
        return new RecordReconciler(ConvertStages.source(NS, splitRecords),
                StageMessages.CONVERT, registry, worker, processor,
                Duration.ofMinutes(10), Duration.ofDays(2),
                Clock.fixed(now, ZoneOffset.UTC));
    }
}
