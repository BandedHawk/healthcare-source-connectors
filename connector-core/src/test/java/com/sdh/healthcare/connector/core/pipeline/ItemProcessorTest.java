/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.pipeline;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import com.nimbusds.jose.crypto.ECDSASigner;
import com.sdh.healthcare.connector.contract.crypto.AesKeyWrapProvider;
import com.sdh.healthcare.connector.contract.jose.MessageOpener;
import com.sdh.healthcare.connector.contract.jose.MessageSealer;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.ItemProgressed;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.ItemSplit;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordSplit;
import com.sdh.healthcare.connector.contract.message.Lineage;
import com.sdh.healthcare.connector.core.checkpoint.Checkpoint;
import com.sdh.healthcare.connector.core.failure.CorrectionStore;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import com.sdh.healthcare.connector.core.checkpoint.FencedCommitter;
import com.sdh.healthcare.connector.core.checkpoint.ItemCheckpoints;
import com.sdh.healthcare.connector.core.checkpoint.LeaseToken;
import com.sdh.healthcare.connector.core.crypto.IdKeys;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import com.sdh.healthcare.connector.core.labels.LabelSettings;
import com.sdh.healthcare.connector.core.labels.StageLabels;
import com.sdh.healthcare.connector.core.landing.ItemKind;
import com.sdh.healthcare.connector.core.landing.ItemLander;
import com.sdh.healthcare.connector.core.landing.LandedItem;
import com.sdh.healthcare.connector.core.landing.LandedItemSource;
import com.sdh.healthcare.connector.core.landing.LandedRefs;
import com.sdh.healthcare.connector.core.landing.Replacing;
import com.sdh.healthcare.connector.core.landing.LandingTables;
import com.sdh.healthcare.connector.core.landing.NewItem;
import com.sdh.healthcare.connector.core.landing.MessageIndex;
import com.sdh.healthcare.connector.core.pipeline.IngestPipelineTest.RecordingPublisher;
import com.sdh.healthcare.connector.core.publish.OutboundMessage;
import com.sdh.healthcare.connector.core.split.SplitConfig;
import com.sdh.healthcare.connector.core.split.SplitterRegistry;
import com.sdh.healthcare.connector.core.storage.CommittedRecords;
import com.sdh.healthcare.connector.core.storage.IngestTables;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.ErrorCode;
import com.sdh.healthcare.connector.core.telemetry.SpanCapture;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.logs.SdkLoggerProvider;
import io.opentelemetry.sdk.logs.data.LogRecordData;
import io.opentelemetry.sdk.logs.export.SimpleLogRecordProcessor;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.testing.exporter.InMemoryLogRecordExporter;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.io.ByteArrayInputStream;
import java.security.KeyPair;
import java.security.interfaces.ECPrivateKey;
import java.security.interfaces.ECPublicKey;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import javax.crypto.KeyGenerator;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Table;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link ItemProcessor}: items landed by a real
 * {@link ItemLander}, read back through {@link LandedItemSource}, split by
 * a real pipeline on an in-memory catalog.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ItemProcessorTest
{

    /** The records KEK. */
    static final String RECORDS_KEK = "records-kek/1";

    /** The landing KEK. */
    static final String LANDED_KEK = "landed-items-kek/1";

    /** The split records table. */
    Table records;

    /** The schema of this test's checkpoint table. */
    final String schema = SplitTestSupport.freshSchema();

    /** The landed items table. */
    Table landed;

    /** Wraps and unwraps data keys for both. */
    AesKeyWrapProvider keys;

    /** The signing key pair. */
    KeyPair signer;

    /** Opens what the pipeline publishes. */
    MessageOpener opener;

    /** The recipient's key pair. */
    KeyPair recipient;

    /** Records what the pipeline publishes. */
    final RecordingPublisher publisher = new RecordingPublisher();

    /** The last lease epoch handed out. */
    long epochs;

    /** Pipelines to close after each test. */
    final List<IngestPipeline> open = new ArrayList<>();

    /** Lands items for the tests. */
    ItemLander lander;

    /** Creates the tests; JUnit runs each test on a new instance. */
    ItemProcessorTest()
    {
    }

    /**
     * Creates the tables, keys and lander.
     *
     * @throws Exception if a key can't be made
     */
    @BeforeEach
    void setUp() throws Exception
    {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("prod", Map.of(CatalogProperties.WAREHOUSE_LOCATION,
                "memory://wh-" + UUID.randomUUID()));
        records = IngestTables.splitRecords(catalog, "sdh_split");
        landed = LandingTables.landedItems(catalog, "sdh_landing");
        KeyGenerator generator = KeyGenerator.getInstance("AES");
        generator.init(256);
        keys = new AesKeyWrapProvider(Map.of(RECORDS_KEK,
                generator.generateKey(), LANDED_KEK, generator.generateKey()));
        signer = IngestPipelineTest.ec();
        recipient = IngestPipelineTest.ec();
        opener = new MessageOpener(Map.of("downstream", recipient.getPrivate()),
                Map.of("connector", (ECPublicKey) signer.getPublic()));
        FencedCommitter landing = committer();
        landing.establish(landed);
        lander = new ItemLander(landed, landing, keys,
                new RecordIds(new byte[32]),
                ItemLander.Settings.defaults("claims", LANDED_KEK)
                        .withSizes(64, 256, 256), Clock.systemUTC());
    }

    /** Closes the pipelines. */
    @AfterEach
    void tearDown()
    {
        open.forEach(IngestPipeline::close);
    }

    /**
     * A committer under a new lease epoch.
     *
     * @return the committer
     */
    FencedCommitter committer()
    {
        long epoch = ++epochs;
        return new FencedCommitter(new LeaseToken()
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
    }

    /**
     * A processor as a fresh start of a split worker would make it.
     *
     * @return the processor
     * @throws Exception if the signer can't be made
     */
    ItemProcessor processor() throws Exception
    {
        return processor(Interruptions.NONE);
    }

    /**
     * A processor that looks for newer generations as given.
     *
     * @param interruptions says when a newer generation is queued
     * @return the processor
     * @throws Exception if the signer can't be made
     */
    ItemProcessor processor(Interruptions interruptions) throws Exception
    {
        return processor(interruptions, SplitConfig.defaults("csv"));
    }

    /**
     * A processor that looks for newer generations, and splits, as given.
     *
     * @param interruptions says when a newer generation is queued
     * @param split         the split settings
     * @return the processor
     * @throws Exception if the signer can't be made
     */
    ItemProcessor processor(Interruptions interruptions, SplitConfig split)
            throws Exception
    {
        RecordIds ids = new RecordIds(IdKeys.loadOrCreateShared(records,
                keys, RECORDS_KEK));
        PipelineSettings settings = PipelineSettings.defaults("splitter",
                "csv", "prod", RECORDS_KEK)
                .withSplit(split)
                .withCommit(3, 1L << 30, Duration.ofHours(1)).withWorkers(2)
                .withRetry(new RetryPolicy(2, Duration.ofMillis(1),
                        Duration.ofMillis(2)));
        IngestPipeline pipeline = new IngestPipeline(settings, records,
                SplitTestSupport.checkpoints(schema, ids), keys, ids,
                SplitterRegistry.load(),
                new MessageSealer(new ECDSASigner((ECPrivateKey) signer
                        .getPrivate()), "connector", recipient.getPublic(),
                        "downstream"), publisher, Clock.systemUTC());
        open.add(pipeline);
        pipeline.setInterruptions(interruptions);
        return new ItemProcessor(pipeline, "claims", failures(),
                corrections());
    }

    /**
     * The split stage's correction store, in the test's schema.
     *
     * @return the store
     */
    CorrectionStore corrections()
    {
        CorrectionStore corrections = new CorrectionStore(
                SplitTestSupport.database(), schema, "split",
                Duration.ofSeconds(10));
        corrections.createTableIfMissing();
        return corrections;
    }

    /**
     * Submits a correction as an operator would, and takes it as a pod
     * would, pending.
     *
     * @param itemId  the item
     * @param seq     the failure's record number
     * @param content the corrected text
     * @return the pending correction
     */
    CorrectionStore.Pending submit(UUID itemId, long seq, String content)
    {
        return submit(itemId, seq, content, CorrectionStore.Kind.CORRECTION);
    }

    /**
     * Submits a correction or a retry, and returns it as pending.
     *
     * @param itemId  the failure's item
     * @param seq     its record number
     * @param content what is submitted
     * @param kind    a correction or a retry
     * @return the pending submission
     */
    CorrectionStore.Pending submit(UUID itemId, long seq, String content,
            CorrectionStore.Kind kind)
    {
        CorrectionStore corrections = corrections();
        corrections.submit(itemId, seq, content.getBytes(UTF_8), keys,
                RECORDS_KEK, "op-test", kind);
        return corrections.pending(10).stream()
                .filter(pending -> pending.itemId().equals(itemId))
                .reduce((first, second) -> second).orElseThrow();
    }

    /**
     * A batch with its middle message unparseable.
     *
     * @param offsets each message's offset, filled in
     * @return the landed item
     * @throws Exception if landing fails
     */
    LandedItem batchWithABadMessage(List<Long> offsets) throws Exception
    {
        String[] messages = {"1,ok\n", "2,\"never closed\n", "3,ok\n"};
        StringBuilder joined = new StringBuilder();
        for (String message : messages)
        {
            offsets.add((long) joined.length());
            joined.append(message);
        }
        byte[] bytes = joined.toString().getBytes(UTF_8);
        return lander.land(new NewItem(
                UuidV7.next(System.currentTimeMillis()),
                ItemKind.MESSAGE_BATCH, null, null, null,
                new MessageIndex(offsets, Arrays.asList(null, null, null))),
                offset -> new ByteArrayInputStream(bytes, (int) offset,
                        bytes.length));
    }

    /**
     * The split stage's fail store, in the test's schema.
     *
     * @return the store
     */
    FailureStore failures()
    {
        FailureStore failures = new FailureStore(SplitTestSupport.database(),
                schema, "split", Duration.ofSeconds(10));
        failures.createTableIfMissing();
        return failures;
    }

    /**
     * Lands some text.
     *
     * @param content the text
     * @return the landed item
     * @throws Exception if landing fails
     */
    LandedItem land(String content) throws Exception
    {
        byte[] bytes = content.getBytes(UTF_8);
        return lander.land(new NewItem(UuidV7.next(System.currentTimeMillis()),
                ItemKind.FILE, null, "drop/smith.csv", null),
                offset -> new ByteArrayInputStream(bytes, (int) offset,
                        bytes.length));
    }

    /**
     * Processes a landed item.
     *
     * @param processor the processor
     * @param item      the item
     * @return the outcome
     * @throws Exception if processing throws
     */
    ItemProcessor.Outcome process(ItemProcessor processor, LandedItem item)
            throws Exception
    {
        return processor.process(item.itemId(), item.digest(),
                () -> LandedItemSource.open(landed, item.itemId(), keys),
                lease());
    }

    /**
     * The item's lease, at a higher epoch than any before, as a worker
     * taking the item over would hold.
     *
     * @return the lease
     */
    SplitTestSupport.TestLease lease()
    {
        return new SplitTestSupport.TestLease(++epochs);
    }

    /**
     * CSV rows whose quoted notes span lines, so they are long enough to
     * cross chunks.
     *
     * @param rows how many rows
     * @return the text
     */
    static String csv(int rows)
    {
        StringBuilder text = new StringBuilder();
        for (int row = 0; row < rows; row++)
        {
            text.append(row).append(",patient-").append(row)
                    .append(",\"note\n").append(row).append("\"\n");
        }
        return text.toString();
    }

    /**
     * Opens what was published.
     *
     * @return the messages, in order
     * @throws Exception if one can't be opened
     */
    List<ConnectorMessage> messages() throws Exception
    {
        List<ConnectorMessage> messages = new ArrayList<>();
        synchronized (publisher.sent)
        {
            for (OutboundMessage message : publisher.sent)
            {
                messages.add(opener.open(message.body()));
            }
        }
        return messages;
    }

    /**
     * An item is split under its item ID, and {@code item.split} reports
     * its landed digest. Processing it again sends {@code item.split} again,
     * answered from its row, whether or not its bytes can still be opened.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void completesAnItemUnderItsId() throws Exception
    {
        LandedItem item = land(csv(10));
        ItemProcessor processor = processor();
        ItemProcessor.Outcome outcome = process(processor, item);
        assertThat(outcome.result()).isEqualTo(ItemProcessor.Result.COMPLETED);
        assertThat(outcome.itemId()).isEqualTo(item.itemId());
        assertThat(outcome.recordCount()).isEqualTo(10);

        List<ConnectorMessage> messages = messages();
        assertThat(messages.stream().filter(RecordSplit.class::isInstance))
                .hasSize(10).allSatisfy(record -> assertThat(record.itemId())
                        .isEqualTo(item.itemId()));
        assertThat(messages.getLast()).isInstanceOfSatisfying(
                ItemSplit.class, split ->
                {
                    assertThat(split.itemDigest()).isEqualTo(item.digest());
                    assertThat(split.itemSize()).isEqualTo(item.size());
                    assertThat(split.intake()).isEqualTo("claims");
                    assertThat(split.recordCount()).isEqualTo(10);
                    assertThat(split.failure()).isNull();
                });

        int sent = publisher.sent.size();
        assertThat(processor().process(item.itemId(), item.digest(), () ->
        {
            throw new java.io.IOException("its bytes are gone");
        }, lease()).result()).isEqualTo(ItemProcessor.Result.COMPLETED);
        assertThat(publisher.sent).hasSize(sent + 1);
        assertThat(messages().getLast().messageId())
                .isEqualTo(messages.getLast().messageId());
    }

    /**
     * A fresh item with no failed piece has its completion numbered with
     * its end of splitting, and is noted sent as of then, with no failure
     * read (STAGES.md §18.3, part A); its end is the one the full path
     * sends, field by field: sent again for the item processed again, and
     * after a stop between its end of splitting and its sending.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void endsAFreshCleanItemAsTheFullPathWould() throws Exception
    {
        LandedItem item = land(csv(4));
        ItemProcessor processor = processor();
        assertThat(process(processor, item).result())
                .isEqualTo(ItemProcessor.Result.COMPLETED);
        ConnectorMessage first = messages().getLast();
        assertThat(first).isInstanceOfSatisfying(ItemSplit.class, split ->
        {
            assertThat(split.completion()).isEqualTo(1);
            assertThat(split.recordCount()).isEqualTo(4);
            assertThat(split.failure()).isNull();
        });
        assertThat(row(item.itemId())).containsExactly("COMPLETED", "1",
                "true", "true");

        // Processed again: answered from its row, by the full path.
        publisher.sent.clear();
        process(processor(), item);
        assertThat(messages()).containsExactly(first);

        // Stopped after its end of splitting, numbered, before its end
        // was sent: the full path sends it, as numbered.
        LandedItem stopped = land(csv(4));
        publisher.sent.clear();
        // Its four records are sent; its item.split is not.
        int base = publisher.calls.get();
        publisher.fail = call -> call >= base + 4;
        assertThatThrownBy(() -> process(processor(), stopped))
                .isInstanceOf(Exception.class);
        assertThat(row(stopped.itemId())).containsExactly("ARCHIVING", "1",
                "true", "false");
        publisher.fail = call -> false;
        publisher.sent.clear();
        assertThat(process(processor(), stopped).result())
                .isEqualTo(ItemProcessor.Result.COMPLETED);
        ConnectorMessage resumed = messages().getLast();
        assertThat(resumed).isInstanceOfSatisfying(ItemSplit.class,
                split -> assertThat(split.completion()).isEqualTo(1));
        assertThat(row(stopped.itemId())).containsExactly("COMPLETED", "1",
                "true", "true");
        publisher.sent.clear();
        process(processor(), stopped);
        assertThat(messages()).containsExactly(resumed);
    }

    /**
     * An item with a failed piece, or processed a second time, takes the
     * full path: its failures are read, and its end numbered then.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void anItemWithAFailedPieceTakesTheFullPath() throws Exception
    {
        LandedItem item = batchWithABadMessage(new ArrayList<>());
        ItemProcessor processor = processor();
        assertThat(process(processor, item).result())
                .isEqualTo(ItemProcessor.Result.COMPLETED);
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemProgressed.class, progress ->
                        assertThat(progress.openCount()).isEqualTo(1));
        assertThat(failures().failures(item.itemId())).hasSize(1);
        // Not completed while a failure is open: completion 0, not 1.
        assertThat(row(item.itemId())).containsExactly("COMPLETED", "0",
                "false", "true");
    }

    /**
     * An item's row as the fresh path writes it: its state, its completion
     * number, whether it is completed, and whether its end is noted sent
     * as of when its splitting ended or later.
     *
     * @param itemId the item
     * @return those, as text
     * @throws Exception if the row can't be read
     */
    List<String> row(UUID itemId) throws Exception
    {
        try (java.sql.Connection connection =
                SplitTestSupport.database().getConnection();
                java.sql.PreparedStatement select = connection
                        .prepareStatement("SELECT state, completion,"
                                + " completed, announced_at >= ended_at"
                                + " FROM " + schema + ".split_item"
                                + " WHERE item_id = ?"))
        {
            select.setObject(1, itemId);
            try (java.sql.ResultSet rows = select.executeQuery())
            {
                assertThat(rows.next()).isTrue();
                return List.of(rows.getString(1),
                        String.valueOf(rows.getInt(2)),
                        String.valueOf(rows.getBoolean(3)),
                        String.valueOf(rows.getBoolean(4)));
            }
        }
    }

    /**
     * An item's landing and its splitting are one trace, whose ID is the
     * item's, with nothing in it but listed attributes: not the source's
     * name, nor anything of a record.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void landingAndSplittingAreOneTrace() throws Exception
    {
        try (SpanCapture spans = new SpanCapture())
        {
            LandedItem item = land(csv(3));
            process(processor(), item);
            LandedItem other = land(csv(1));

            List<SpanData> trace = spans.of(item.itemId());
            assertThat(trace).extracting(SpanData::getName)
                    .contains("land.item", "ingest.item", "split.batch",
                            "storage.commit", "publish.batch");
            assertThat(trace.stream().filter(span -> !span
                    .getParentSpanContext().isValid()))
                    .extracting(SpanData::getName)
                    .containsExactly("land.item", "ingest.item");
            assertThat(spans.of(other.itemId()))
                    .extracting(SpanData::getName)
                    .containsExactly("land.item");
            assertThat(spans.all()).allSatisfy(span ->
            {
                assertThat(span.getAttributes().asMap().keySet())
                        .extracting(AttributeKey::getKey)
                        .allMatch(Attr.ALLOWED_KEYS::contains);
                assertThat(span.toString()).doesNotContain("smith");
            });
        }
    }

    /**
     * An item's end sent again for the convert stage, which never received
     * it (STAGES.md §13.2), is the {@code item.split} sent, unchanged, and
     * isn't audited as ended again; an item not split has nothing sent.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void sendsAnItemsEndAgainUnchanged() throws Exception
    {
        InMemoryLogRecordExporter events = InMemoryLogRecordExporter.create();
        try (OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setLoggerProvider(SdkLoggerProvider.builder()
                        .addLogRecordProcessor(
                                SimpleLogRecordProcessor.create(events))
                        .build())
                .build())
        {
            Telemetry.install(sdk);
            LandedItem item = land(csv(3));
            ItemProcessor processor = processor();
            assertThat(processor.resendEnd(item.itemId(), item.digest(),
                    LandedRefs.NONE)).isFalse();
            process(processor, item);
            ConnectorMessage first = messages().getLast();
            assertThat(first).isInstanceOf(ItemSplit.class);

            publisher.sent.clear();
            assertThat(processor.resendEnd(item.itemId(), item.digest(),
                    LandedRefs.NONE)).isTrue();
            assertThat(messages()).containsExactly(first);
            assertThat(events.getFinishedLogRecordItems().stream()
                    .filter(event -> "sdh.audit.stage.item_completed"
                            .equals(event.getEventName())))
                    .hasSize(1);
        }
        finally
        {
            Telemetry.install(OpenTelemetry.noop());
        }
    }

    /**
     * Splitting an item times each of its steps as a phase of the split
     * stage (docs/PERFORMANCE.md §10): the checkpoints, the records, the
     * file, the commit and its wait, and the sends. A fresh item is
     * started with no read first, so has no {@code resume}, and no
     * failure read (STAGES.md §18.3, part A).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void timesEachStepOfSplittingAnItem() throws Exception
    {
        InMemoryMetricReader metrics = InMemoryMetricReader.create();
        try (OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setMeterProvider(SdkMeterProvider.builder()
                        .registerMetricReader(metrics).build())
                .build())
        {
            Telemetry.install(sdk);
            process(processor(), land(csv(10)));

            Set<String> phases = new HashSet<>();
            for (MetricData metric : metrics.collectAllMetrics())
            {
                if (!"sdh.stage.phase_duration".equals(metric.getName()))
                {
                    continue;
                }
                metric.getHistogramData().getPoints().forEach(point ->
                {
                    if ("split".equals(point.getAttributes().get(
                            AttributeKey.stringKey("sdh.stage"))))
                    {
                        phases.add(point.getAttributes().get(
                                AttributeKey.stringKey("sdh.phase")));
                    }
                });
            }
            assertThat(phases).contains("start", "first_record",
                    "batch_open", "records", "records_read",
                    "records_store", "write",
                    "publish_wait", "prepare", "append", "commit_queue",
                    "commit_group", "save", "send_wait", "archive", "open",
                    "split", "announce", "checkpoint");
            assertThat(phases).doesNotContain("resume", "failed_rows",
                    "fail_store", "correction_rows");
        }
        finally
        {
            Telemetry.install(OpenTelemetry.noop());
        }
    }

    /**
     * The end of an item is audited as at every stage, once: with the
     * split stage's name, how it ended and its counts, so one query finds
     * an item that ended here and not at the next stage. Announcing a
     * finished item again doesn't audit it again.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void auditsTheEndOfAnItemOnceAsEveryStageDoes() throws Exception
    {
        InMemoryLogRecordExporter events = InMemoryLogRecordExporter.create();
        try (OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setLoggerProvider(SdkLoggerProvider.builder()
                        .addLogRecordProcessor(
                                SimpleLogRecordProcessor.create(events))
                        .build())
                .build())
        {
            Telemetry.install(sdk);
            LandedItem done = land(csv(10));
            process(processor(), done);
            process(processor(), done);
            LandedItem broken = land("1,ok\n2,\"never closed\n");
            process(processor(), broken);

            List<LogRecordData> ended = events.getFinishedLogRecordItems()
                    .stream().filter(event -> "sdh.audit.stage.item_completed"
                            .equals(event.getEventName()))
                    .toList();
            assertThat(ended).hasSize(2);
            assertThat(ended.get(0).getAttributes().asMap())
                    .containsEntry(AttributeKey.stringKey("sdh.stage"),
                            "split")
                    .containsEntry(AttributeKey.stringKey("sdh.item_id"),
                            done.itemId().toString())
                    .containsEntry(AttributeKey.stringKey("sdh.result"),
                            "COMPLETED")
                    .containsEntry(AttributeKey.longKey("sdh.count"), 10L)
                    .containsEntry(AttributeKey.longKey("sdh.failed_count"),
                            0L);
            assertThat(ended.get(1).getAttributes().asMap())
                    .containsEntry(AttributeKey.stringKey("sdh.item_id"),
                            broken.itemId().toString())
                    .containsEntry(AttributeKey.stringKey("sdh.result"),
                            "INCOMPLETE");
            // Recorded in the fail store once, though processed twice.
            assertThat(events.getFinishedLogRecordItems().stream()
                    .filter(event -> "sdh.audit.failure.failed"
                            .equals(event.getEventName())))
                    .hasSize(1);
        }
        finally
        {
            Telemetry.install(OpenTelemetry.noop());
        }
    }

    /**
     * A message batch is split message by message: a message that can't be
     * split is stored as it is and announced with the splitter's error, and
     * the item still completes, with the messages either side of it.
     *
     * @throws Exception if the test fails
     */
    @Test
    void failsOnlyTheMessageOfABatchThatCantBeSplit() throws Exception
    {
        String[] messages = {"1,ok\n", "2,\"never closed\n", "3,ok\n"};
        StringBuilder joined = new StringBuilder();
        List<Long> offsets = new ArrayList<>();
        for (String message : messages)
        {
            offsets.add((long) joined.length());
            joined.append(message);
        }
        byte[] bytes = joined.toString().getBytes(UTF_8);
        LandedItem item = lander.land(new NewItem(
                UuidV7.next(System.currentTimeMillis()),
                ItemKind.MESSAGE_BATCH, null, null, null,
                new MessageIndex(offsets, Arrays.asList(null, null, null))),
                offset -> new ByteArrayInputStream(bytes, (int) offset,
                        bytes.length));

        ItemProcessor.Outcome outcome = process(processor(), item);
        assertThat(outcome.result()).isEqualTo(ItemProcessor.Result.COMPLETED);
        assertThat(outcome.recordCount()).isEqualTo(3);
        // The piece that failed is kept, in the fail store, and not sent on
        // (STAGES.md §15.1); the item is incomplete while it is open.
        List<RecordSplit> split = messages().stream()
                .filter(RecordSplit.class::isInstance)
                .map(RecordSplit.class::cast).toList();
        assertThat(split).extracting(RecordSplit::sourceOffset)
                .containsExactly(offsets.get(0), offsets.get(2));
        assertThat(split).extracting(RecordSplit::errorCode)
                .containsOnlyNulls();
        assertThat(messages()).noneMatch(ItemSplit.class::isInstance);
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemProgressed.class, progress ->
                {
                    assertThat(progress.stage()).isEqualTo("split");
                    assertThat(progress.recordCount()).isEqualTo(3);
                    assertThat(progress.passedCount()).isEqualTo(2);
                    assertThat(progress.openCount()).isEqualTo(1);
                    assertThat(progress.declinedCount()).isZero();
                    assertThat(progress.failure()).isNull();
                });
        assertThat(failures().failures(item.itemId())).singleElement()
                .satisfies(stored ->
                {
                    assertThat(stored.state())
                            .isEqualTo(FailureStore.State.FAILED);
                    assertThat(stored.failure().seq()).isEqualTo(1);
                    assertThat(stored.failure().sourceOffset())
                            .isEqualTo(offsets.get(1));
                    assertThat(stored.failure().errorCode())
                            .isEqualTo("PARSE_UNTERMINATED_QUOTE");
                    assertThat(stored.failure().recordId()).isNotNull();
                });
        assertThat(failures().counts(item.itemId()))
                .isEqualTo(new FailureStore.Counts(1, 0, 0));
    }

    /**
     * An item that can't be split fails, and stays failed.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void failsAnItemThatCantBeSplit() throws Exception
    {
        LandedItem item = land("1,ok\n2,\"never closed\n");
        ItemProcessor.Outcome outcome = process(processor(), item);
        assertThat(outcome.result()).isEqualTo(ItemProcessor.Result.FAILED);
        assertThat(outcome.failure().code())
                .isEqualTo(ErrorCode.PARSE_UNTERMINATED_QUOTE);
        assertThat(outcome.failure().stage()).isEqualTo("split");
        // The item as a whole is the failure, and is open (§15.6).
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemProgressed.class, progress ->
                {
                    assertThat(progress.failure().code())
                            .isEqualTo("PARSE_UNTERMINATED_QUOTE");
                    assertThat(progress.failure().stage()).isEqualTo("split");
                    assertThat(progress.passedCount())
                            .isEqualTo(outcome.recordCount());
                    assertThat(progress.openCount()).isEqualTo(1);
                });
        assertThat(failures().failures(item.itemId())).singleElement()
                .satisfies(stored -> assertThat(stored.failure().seq())
                        .isEqualTo(FailureStore.WHOLE_ITEM));
        assertThat(processor().checkpoint(item.itemId())).hasValueSatisfying(
                checkpoint -> assertThat(checkpoint.state())
                        .isEqualTo(Checkpoint.State.FAILED));
    }

    /**
     * A file whose sender moved its columns fails whole, with none of its
     * rows stored or sent on (CSV-PRIVACY.md P1).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void storesNoRowOfAFileWithOtherColumns() throws Exception
    {
        SplitConfig expecting = SplitConfig.defaults("csv")
                .withOption("csv.header", "true")
                .withOption("csv.columns", "mrn,policy");
        LandedItem item = land("mrn,ward,policy\n1,,42CFRPart2\n2,,\n");
        ItemProcessor.Outcome outcome = process(
                processor(Interruptions.NONE, expecting), item);
        assertThat(outcome.result()).isEqualTo(ItemProcessor.Result.FAILED);
        assertThat(outcome.failure().code())
                .isEqualTo(ErrorCode.PARSE_CSV_COLUMNS);
        assertThat(outcome.recordCount()).isZero();
        assertThat(messages()).noneMatch(RecordSplit.class::isInstance);
        assertThat(failures().failures(item.itemId())).singleElement()
                .satisfies(stored -> assertThat(stored.failure().seq())
                        .isEqualTo(FailureStore.WHOLE_ITEM));

        LandedItem right = land("mrn,policy\n1,42CFRPart2\n2,\n");
        assertThat(process(processor(Interruptions.NONE, expecting), right)
                .recordCount()).isEqualTo(2);
    }

    /**
     * An exact copy of an item that failed flags the original's open
     * failures resent, once however often it is noted, and is split in
     * full itself, its end naming the original (STAGES.md §15.5a).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void flagsTheOriginalsOpenFailuresWhenACopyComesIn() throws Exception
    {
        String content = "1,ok\n2,\"never closed\n";
        LandedItem original = land(content);
        ItemProcessor processor = processor();
        process(processor, original);
        LandedItem copy = land(content);

        processor.noteCopy(copy.itemId(), original.itemId());
        processor.noteCopy(copy.itemId(), original.itemId());
        assertThat(processor.sameAs(copy.itemId()))
                .contains(original.itemId());
        assertThat(processor.sameAs(original.itemId())).isEmpty();
        FailureStore failures = failures();
        assertThat(failures.listItem(original.itemId())).singleElement()
                .satisfies(listed ->
                {
                    assertThat(listed.resentCount()).isEqualTo(1);
                    assertThat(listed.resentAt()).isNotNull();
                    assertThat(listed.stored().state())
                            .isEqualTo(FailureStore.State.FAILED);
                });
        assertThat(failures.events(original.itemId(),
                FailureStore.WHOLE_ITEM))
                .extracting(FailureStore.Event::resentBy)
                .containsExactly(copy.itemId());

        publisher.sent.clear();
        ItemProcessor.Outcome outcome = processor.process(copy.itemId(),
                copy.digest(), () -> LandedItemSource.open(landed,
                        copy.itemId(), keys), lease(),
                LandedRefs.NONE.withSameAs(original.itemId()));
        assertThat(outcome.result()).isEqualTo(ItemProcessor.Result.FAILED);
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemProgressed.class, progress -> assertThat(
                        progress.sameAs()).isEqualTo(original.itemId()));
        assertThat(failures.listItem(copy.itemId())).singleElement()
                .satisfies(listed -> assertThat(listed.resentCount())
                        .isZero());

        // A declined failure is closed: a later copy leaves it alone.
        failures.change(original.itemId(), FailureStore.WHOLE_ITEM,
                java.util.Set.of(FailureStore.State.FAILED),
                FailureStore.State.DECLINED, "declined", "alice", null);
        processor.noteCopy(land(content).itemId(), original.itemId());
        assertThat(failures.listItem(original.itemId())).singleElement()
                .satisfies(listed -> assertThat(listed.resentCount())
                        .isEqualTo(1));
    }

    /**
     * A resend that splits clean, on the fast path, supersedes what it
     * corrects (STAGES.md §15.9): an earlier item it replaces whole, its
     * failure declined for the producer, and an earlier document its
     * marker names by {@code <item>:<seq>}, with how {@code RESEND}.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void supersedesWhatACleanResendCorrects() throws Exception
    {
        FailureStore failures = failures();
        LandedItem broken = land("1,ok\n2,\"never closed\n");
        process(processor(), broken);
        failures.change(broken.itemId(), FailureStore.WHOLE_ITEM,
                java.util.Set.of(FailureStore.State.FAILED),
                FailureStore.State.DECLINED, "the producer resends", "alice",
                null);
        LandedItem whole = land("1,ok\n2,\"now closed\"\n");
        assertThat(processor().process(whole.itemId(), whole.digest(),
                () -> LandedItemSource.open(landed, whole.itemId(), keys),
                lease(), new LandedRefs(null, broken.itemId(), null, null,
                        null)).result())
                .isEqualTo(ItemProcessor.Result.COMPLETED);
        assertThat(failures.failure(broken.itemId(), FailureStore.WHOLE_ITEM))
                .hasValueSatisfying(stored -> assertThat(stored.state())
                        .isEqualTo(FailureStore.State.SUPERSEDED));

        LandedItem batch = batchWithABadMessage(new ArrayList<>());
        process(processor(), batch);
        assertThat(failures.failure(batch.itemId(), 1)).isPresent();
        LandedItem one = land("2,\"now closed\"\n");
        LandedRefs named = new LandedRefs(null, null, null, null, null, null,
                null, null, Replacing.parse(batch.itemId() + ":1")
                        .records());
        assertThat(processor().process(one.itemId(), one.digest(),
                () -> LandedItemSource.open(landed, one.itemId(), keys),
                lease(), named).result())
                .isEqualTo(ItemProcessor.Result.COMPLETED);
        assertThat(failures.failure(batch.itemId(), 1)).hasValueSatisfying(
                stored -> assertThat(stored.state())
                        .isEqualTo(FailureStore.State.SUPERSEDED));
    }

    /**
     * The item's landing time and SHA-256, read from its summary row with
     * what else landing kept, are on every row the split stage writes for
     * it and on every {@code record.split} it sends (STAGES.md §1,
     * TRANSFORM-PROVENANCE.md §2.5), so they go on to gold.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void carriesTheItemsLandingTimeAndDigestOntoItsRowsAndMessages()
            throws Exception
    {
        LandedItem item = land(csv(3));
        LandedRefs refs = LandedRefs.of(LandedItemSource.summary(landed,
                item.itemId(), null).orElseThrow().row(), keys);
        assertThat(refs.landedAt()).isEqualTo(item.landedAt());
        assertThat(refs.itemSha256()).isNotNull()
                .isEqualTo(item.sha256());
        ItemProcessor processor = processor();

        ItemProcessor.Outcome outcome = processor.process(item.itemId(),
                item.digest(), () -> LandedItemSource.open(landed,
                        item.itemId(), keys), lease(), refs);

        assertThat(outcome.result())
                .isEqualTo(ItemProcessor.Result.COMPLETED);
        assertThat(messages()).filteredOn(RecordSplit.class::isInstance)
                .hasSize(3)
                .allSatisfy(message ->
                {
                    assertThat(((RecordSplit) message).landedAt())
                            .isEqualTo(item.landedAt());
                    assertThat(((RecordSplit) message).itemSha256())
                            .isEqualTo(item.sha256());
                });
        records.refresh();
        assertThat(CommittedRecords.all(records, item.itemId()))
                .hasSize(3)
                .extracting(CommittedRecords.Row::landedAt,
                        CommittedRecords.Row::itemSha256)
                .containsOnly(tuple(item.landedAt(), item.sha256()));
    }

    /**
     * An item landed under a facility's prefix has the intake's labels and
     * the facility's on every row the split stage writes for it, the
     * facility named by its digest, never its prefix or the item's key;
     * one landed elsewhere has the intake's alone, as does a pushed item
     * whose reference starts with the prefix: a push's reference is its
     * producer's to choose, so it tells no facility, and the stage warns of
     * the kind once. Every record message carries the facility and the
     * stage's label digest, so convert and transform label it alike
     * (DS4P-TAGGING.md §5.2, §5.4).
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void labelsAnItemsRowsByItsIntakeAndLandingPrefixFacility()
            throws Exception
    {
        String at = "sdh.labels.intakes.claims.";
        Map<String, String> settings = new TreeMap<>();
        settings.put(at + "declared", "none");
        settings.put(at + "facilities[0].prefix", "drop/");
        settings.put(at + "facilities[0].declared", "part2");
        settings.put(at + "facilities[0].confidentiality", "R");
        settings.put(at + "facilities[0].sensitivity[0]", "ETH");
        settings.put(at + "facilities[0].policy[0]", "42CFRPart2");
        settings.put(at + "facilities[0].handling[0]", "NORDSCLCDS");
        settings.put(at + "facilities[0].reason", "a Part 2 program");
        LabelSettings labels = LabelSettings.parse(settings).settings();
        StageLabels stage = StageLabels.of(labels, "claims");
        String facility = labels.intakes().get("claims").facilities().get(0)
                .digest();
        ItemProcessor processor = processor();
        open.get(open.size() - 1).labels(stage);

        LandedItem part2 = land(csv(2));
        byte[] other = csv(2).getBytes(UTF_8);
        LandedItem elsewhere = lander.land(new NewItem(
                UuidV7.next(System.currentTimeMillis()), ItemKind.FILE,
                null, "inbound/jones.csv", null),
                offset -> new ByteArrayInputStream(other, (int) offset,
                        other.length));
        LandedItem pushed = lander.land(new NewItem(
                UuidV7.next(System.currentTimeMillis()), ItemKind.PUSH,
                null, "drop/chosen-by-the-producer", null),
                offset -> new ByteArrayInputStream(other, (int) offset,
                        other.length));
        LandedItem pushedAgain = lander.land(new NewItem(
                UuidV7.next(System.currentTimeMillis()), ItemKind.PUSH,
                null, "drop/another", null),
                offset -> new ByteArrayInputStream(other, (int) offset,
                        other.length));
        InMemoryLogRecordExporter events = InMemoryLogRecordExporter.create();
        try (OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setLoggerProvider(SdkLoggerProvider.builder()
                        .addLogRecordProcessor(
                                SimpleLogRecordProcessor.create(events))
                        .build())
                .build())
        {
            Telemetry.install(sdk);
            for (LandedItem item : List.of(part2, elsewhere, pushed,
                    pushedAgain))
            {
                LandedRefs refs = LandedRefs.of(LandedItemSource.summary(
                        landed, item.itemId(), null).orElseThrow().row(),
                        keys);
                assertThat(processor.process(item.itemId(), item.digest(),
                        () -> LandedItemSource.open(landed, item.itemId(),
                                keys), lease(), refs).result())
                        .isEqualTo(ItemProcessor.Result.COMPLETED);
            }
            // Read before the SDK closes, which empties the exporter.
            assertThat(events.getFinishedLogRecordItems().stream()
                    .filter(event -> "sdh.audit.labels.prefix_not_applied"
                            .equals(event.getEventName()))
                    .map(event -> event.getAttributes().get(
                            AttributeKey.stringKey("sdh.kind"))))
                    .containsExactly("push");
        }
        finally
        {
            Telemetry.install(OpenTelemetry.noop());
        }

        records.refresh();
        assertThat(CommittedRecords.all(records, part2.itemId()))
                .hasSize(2).allSatisfy(row ->
                {
                    assertThat(row.facility()).isEqualTo(facility)
                            .startsWith("prefix-").doesNotContain("drop");
                    assertThat(row.confidentiality()).isEqualTo("R");
                    assertThat(row.policy()).containsExactly("42CFRPart2");
                    assertThat(row.restricted()).isTrue();
                });
        for (LandedItem item : List.of(elsewhere, pushed, pushedAgain))
        {
            assertThat(CommittedRecords.all(records, item.itemId()))
                    .hasSize(2).allSatisfy(row ->
                    {
                        assertThat(row.facility()).isNull();
                        assertThat(row.confidentiality()).isNull();
                        assertThat(row.restricted()).isFalse();
                    });
        }
        assertThat(messages()).filteredOn(RecordSplit.class::isInstance)
                .map(RecordSplit.class::cast).hasSize(8)
                .allSatisfy(message -> assertThat(message.labelsDigest())
                        .isEqualTo(labels.digest()))
                .filteredOn(message -> message.itemId()
                        .equals(part2.itemId()))
                .allSatisfy(message -> assertThat(message.facility())
                        .isEqualTo(facility));
    }

    /**
     * An empty or blank item fails as a whole (STAGES.md §16), for an
     * operator to decide; declined, it completes with no records. A
     * whole-item correction that is itself blank fails the same way.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void failsAnEmptyItemForAnOperatorToDecide() throws Exception
    {
        LandedItem item = land(" \r\n");
        ItemProcessor processor = processor();
        ItemProcessor.Outcome outcome = process(processor, item);
        assertThat(outcome.result()).isEqualTo(ItemProcessor.Result.FAILED);
        assertThat(outcome.failure().code())
                .isEqualTo(ErrorCode.SPLIT_EMPTY);
        assertThat(outcome.recordCount()).isZero();
        assertThat(failures().failures(item.itemId())).singleElement()
                .satisfies(stored -> assertThat(stored.failure().seq())
                        .isEqualTo(FailureStore.WHOLE_ITEM));

        publisher.sent.clear();
        CorrectionStore.Outcome corrected = processor.correct(
                submit(item.itemId(), FailureStore.WHOLE_ITEM, "\n\n"),
                item.digest(), LandedRefs.NONE, lease());
        assertThat(corrected.passed()).isFalse();
        assertThat(corrected.errorCode())
                .isEqualTo(ErrorCode.SPLIT_EMPTY.name());

        FailureStore failures = failures();
        failures.change(item.itemId(), FailureStore.WHOLE_ITEM,
                java.util.Set.of(FailureStore.State.FAILED),
                FailureStore.State.DECLINED, "empty, as the producer says",
                "alice", null);
        publisher.sent.clear();
        processor.reannounce(item.itemId(), item.digest(), LandedRefs.NONE);
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemSplit.class, split ->
                {
                    // Complete, naming the failure it was declined for.
                    assertThat(split.recordCount()).isZero();
                    assertThat(split.failure().code())
                            .isEqualTo("SPLIT_EMPTY");
                });
    }

    /**
     * An item that isn't in landing fails at the landing stage.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void failsAnItemThatIsntLanded() throws Exception
    {
        UUID missing = UUID.randomUUID();
        ItemProcessor.Outcome outcome = processor().process(missing, "x",
                () -> LandedItemSource.open(landed, missing, keys), lease());
        assertThat(outcome.result()).isEqualTo(ItemProcessor.Result.FAILED);
        assertThat(outcome.failure().stage()).isEqualTo("landing");
        assertThat(outcome.failure().code())
                .isEqualTo(ErrorCode.SOURCE_READ_FAILED);
    }

    /**
     * A broker outage doesn't fail the item: it is thrown, and the item
     * resumes from its checkpoint later.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void retriesABrokerOutageInsteadOfFailing() throws Exception
    {
        LandedItem item = land(csv(10));
        publisher.fail = call -> call >= 2;
        assertThatThrownBy(() -> process(processor(), item))
                .isInstanceOf(PublishFailedException.class);
        assertThat(processor().checkpoint(item.itemId())).hasValueSatisfying(
                checkpoint -> assertThat(checkpoint.state())
                        .isEqualTo(Checkpoint.State.SPLITTING));

        publisher.fail = call -> false;
        ItemProcessor.Outcome outcome = process(processor(), item);
        assertThat(outcome.result()).isEqualTo(ItemProcessor.Result.COMPLETED);
        assertThat(messages().stream().filter(RecordSplit.class::isInstance)
                .map(message -> ((RecordSplit) message).seq()).distinct())
                .hasSize(10);
    }

    /**
     * An item split before a crash is finished without reading it again,
     * whether or not its bytes can still be opened.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void finishesASplitItemWithoutReadingIt() throws Exception
    {
        LandedItem item = land(csv(4));
        // The four records are sent; item.split is not.
        publisher.fail = call -> call >= 4;
        assertThatThrownBy(() -> process(processor(), item))
                .isInstanceOf(Exception.class);
        assertThat(processor().checkpoint(item.itemId())).hasValueSatisfying(
                checkpoint -> assertThat(checkpoint.state())
                        .isEqualTo(Checkpoint.State.ARCHIVING));

        publisher.fail = call -> false;
        assertThat(processor().process(item.itemId(), item.digest(), () ->
        {
            throw new java.io.IOException("its bytes are gone");
        }, lease()).result()).isEqualTo(ItemProcessor.Result.COMPLETED);
    }

    /**
     * An operator's correction of a piece the splitter couldn't parse is
     * split alone, stored at the piece's number and place, marked as
     * correcting it, and sent; the failure is {@code SUPERSEDED} and the
     * item ends in {@code item.split}, nothing failed (STAGES.md §15.6d).
     *
     * @throws Exception if the test fails
     */
    @Test
    void correctsAPieceTheSplitterCouldntParse() throws Exception
    {
        List<Long> offsets = new ArrayList<>();
        LandedItem item = batchWithABadMessage(offsets);
        ItemProcessor processor = processor();
        process(processor, item);
        String original = failures().failure(item.itemId(), 1).orElseThrow()
                .failure().recordId();
        publisher.sent.clear();

        CorrectionStore.Pending pending = submit(item.itemId(), 1,
                "2,\"now closed\"\n");
        CorrectionStore.Outcome outcome = processor.correct(pending,
                item.digest(), LandedRefs.NONE, lease());

        assertThat(outcome.passed()).isTrue();
        assertThat(messages()).hasSize(2);
        assertThat(messages().getFirst()).isInstanceOfSatisfying(
                RecordSplit.class, split ->
                {
                    assertThat(split.seq()).isEqualTo(1);
                    assertThat(split.sourceOffset()).isEqualTo(offsets.get(1));
                    assertThat(split.errorCode()).isNull();
                    assertThat(split.recordId()).isEqualTo(outcome.recordId())
                            .isNotEqualTo(original);
                    // What it resolves (STAGES.md §15.6e), as the piece's
                    // next revision at this stage (§15.8.5).
                    assertThat(split.resolves()).isEqualTo(original);
                    assertThat(split.lineage()).isEqualTo(Lineage.FIRST
                            .nextRevision(Lineage.SPLIT));
                });
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemSplit.class, split ->
                {
                    assertThat(split.recordCount()).isEqualTo(3);
                    assertThat(split.failedRecordCount()).isZero();
                    assertThat(split.failure()).isNull();
                });
        assertThat(failures().failure(item.itemId(), 1)).hasValueSatisfying(
                stored -> assertThat(stored.state())
                        .isEqualTo(FailureStore.State.SUPERSEDED));
        records.refresh();
        assertThat(CommittedRecords.corrections(records, item.itemId()))
                .singleElement().satisfies(row ->
                {
                    assertThat(row.seq()).isEqualTo(1);
                    assertThat(row.correctionOf()).isEqualTo(original);
                    assertThat(row.lineage().revision(Lineage.SPLIT))
                            .isEqualTo(2);
                });
        // The original stays, as it failed.
        assertThat(CommittedRecords.all(records, item.itemId()))
                .filteredOn(row -> row.seq() == 1).singleElement()
                .satisfies(row -> assertThat(row.recordId())
                        .isEqualTo(original));
        assertThat(corrections().unnotified(Duration.ZERO)).isEmpty();
    }

    /**
     * A correction of a piece that splits into more than one record fails,
     * stores nothing, and leaves the failure open.
     *
     * @throws Exception if the test fails
     */
    @Test
    void failsACorrectionOfAPieceThatIsntOneRecord() throws Exception
    {
        LandedItem item = batchWithABadMessage(new ArrayList<>());
        ItemProcessor processor = processor();
        process(processor, item);
        publisher.sent.clear();

        CorrectionStore.Outcome outcome = processor.correct(
                submit(item.itemId(), 1, "2,a\n4,b\n"), item.digest(),
                LandedRefs.NONE, lease());

        assertThat(outcome.passed()).isFalse();
        assertThat(outcome.errorCode())
                .isEqualTo(ErrorCode.CORRECTION_RECORD_COUNT.name());
        assertThat(messages()).singleElement()
                .isInstanceOf(ItemProgressed.class);
        assertThat(failures().failure(item.itemId(), 1)).hasValueSatisfying(
                stored ->
                {
                    // The revision's own failure (STAGES.md §15.8.5).
                    assertThat(stored.state())
                            .isEqualTo(FailureStore.State.FAILED);
                    assertThat(stored.failure().lineage().revision(
                            Lineage.SPLIT)).isEqualTo(2);
                });
        records.refresh();
        assertThat(CommittedRecords.corrections(records, item.itemId()))
                .isEmpty();
    }

    /**
     * A correction of an item that couldn't be split to its end is the
     * item's next generation (STAGES.md §15.8.5): cut from the start of the
     * correction, each record of the new generation, caused by the
     * correction, resolving the item. The item then ends in
     * {@code item.split} of that generation with no failure, and the
     * generation before's failure is superseded; its rows are kept as
     * they were.
     *
     * @throws Exception if the test fails
     */
    @Test
    void correctsAnItemThatCouldntBeSplitToItsEnd() throws Exception
    {
        // Enough before the bad row for a batch to be committed.
        LandedItem item = land("1,ok\n2,ok\n3,ok\n4,ok\n5,\"never closed\n");
        ItemProcessor processor = processor();
        long kept = process(processor, item).recordCount();
        assertThat(kept).isPositive();
        publisher.sent.clear();

        InMemoryLogRecordExporter events = InMemoryLogRecordExporter.create();
        CorrectionStore.Outcome outcome;
        List<LogRecordData> ended;
        try (OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setLoggerProvider(SdkLoggerProvider.builder()
                        .addLogRecordProcessor(
                                SimpleLogRecordProcessor.create(events))
                        .build())
                .build())
        {
            Telemetry.install(sdk);
            outcome = processor().correct(submit(item.itemId(),
                    FailureStore.WHOLE_ITEM,
                    "1,ok\n2,ok\n3,ok\n4,ok\n5,\"now closed\"\n"),
                    item.digest(), LandedRefs.NONE, lease());
            ended = events.getFinishedLogRecordItems().stream()
                    .filter(event -> "sdh.audit.stage.item_completed"
                            .equals(event.getEventName()))
                    .toList();
        }
        finally
        {
            Telemetry.install(OpenTelemetry.noop());
        }

        assertThat(outcome.passed()).isTrue();
        Lineage second = Lineage.of(2, List.of());
        List<RecordSplit> split = messages().stream()
                .filter(RecordSplit.class::isInstance)
                .map(RecordSplit.class::cast).toList();
        assertThat(split).extracting(RecordSplit::seq)
                .containsExactly(0L, 1L, 2L, 3L, 4L);
        assertThat(split).allSatisfy(record ->
        {
            // Each resolves the item's failure (STAGES.md §15.6e).
            assertThat(record.resolves())
                    .isEqualTo(item.itemId().toString());
            assertThat(record.lineage()).isEqualTo(second);
            assertThat(record.cause().kind())
                    .isEqualTo(ConnectorMessage.Cause.CORRECTION);
        });
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemSplit.class, end ->
                {
                    assertThat(end.recordCount()).isEqualTo(5);
                    assertThat(end.generation()).isEqualTo(2);
                    assertThat(end.failure()).isNull();
                });
        assertThat(ended).singleElement().satisfies(event -> assertThat(
                        event.getAttributes().asMap())
                        .containsEntry(AttributeKey.stringKey("sdh.result"),
                                "COMPLETED")
                        .containsEntry(AttributeKey.longKey("sdh.count"),
                                5L));
        assertThat(failures().failures(item.itemId()))
                .filteredOn(stored -> stored.failure().lineage()
                        .generation() == 1)
                .singleElement().satisfies(stored -> assertThat(
                        stored.state())
                        .isEqualTo(FailureStore.State.SUPERSEDED));
        assertThat(processor.checkpoint(item.itemId())).hasValueSatisfying(
                checkpoint -> assertThat(checkpoint.generation())
                        .isEqualTo(2));
        records.refresh();
        assertThat(CommittedRecords.all(records, item.itemId(), 1))
                .extracting(CommittedRecords.Row::lineage)
                .containsOnly(Lineage.FIRST);
        assertThat(CommittedRecords.all(records, item.itemId(), 2))
                .hasSize(5);
    }

    /**
     * A correction of the whole item may change what passed before: it is
     * a generation of its own, cut from the correction, so the records
     * before are superseded, not compared (STAGES.md §15.8.5).
     *
     * @throws Exception if the test fails
     */
    @Test
    void correctsAnItemChangingWhatPassed() throws Exception
    {
        LandedItem item = land("1,ok\n2,ok\n3,ok\n4,ok\n5,\"never closed\n");
        ItemProcessor processor = processor();
        assertThat(process(processor, item).recordCount()).isPositive();

        CorrectionStore.Outcome outcome = processor.correct(
                submit(item.itemId(), FailureStore.WHOLE_ITEM,
                        "1,changed\n2,ok\n3,ok\n4,ok\n5,\"now closed\"\n"),
                item.digest(), LandedRefs.NONE, lease());

        assertThat(outcome.passed()).isTrue();
        records.refresh();
        assertThat(CommittedRecords.all(records, item.itemId(), 2))
                .hasSize(5);
    }

    /**
     * A retry of an item that failed as a whole cuts it again, unchanged,
     * as its next generation: one that fails again supersedes the failure
     * it was made for, and its own failure, of the new generation, is the
     * one open (STAGES.md §15.8.5). What it cut before the bad row is sent
     * as that generation's.
     *
     * @throws Exception if the test fails
     */
    @Test
    void makesAFailedRetryAFailureOfItsOwn() throws Exception
    {
        String content = "1,ok\n2,ok\n3,ok\n4,ok\n5,\"never closed\n";
        LandedItem item = land(content);
        ItemProcessor processor = processor();
        assertThat(process(processor, item).recordCount()).isPositive();
        publisher.sent.clear();

        CorrectionStore.Outcome outcome = processor.correct(
                submit(item.itemId(), FailureStore.WHOLE_ITEM, content,
                        CorrectionStore.Kind.RETRY),
                item.digest(), LandedRefs.NONE, lease());

        assertThat(outcome.passed()).isFalse();
        assertThat(failures().failures(item.itemId()))
                .filteredOn(stored -> stored.failure().seq()
                        == FailureStore.WHOLE_ITEM)
                .extracting(stored -> stored.failure().lineage().generation(),
                        FailureStore.Stored::state)
                .containsExactlyInAnyOrder(
                        org.assertj.core.groups.Tuple.tuple(1,
                                FailureStore.State.SUPERSEDED),
                        org.assertj.core.groups.Tuple.tuple(2,
                                FailureStore.State.FAILED));
        assertThat(messages()).filteredOn(RecordSplit.class::isInstance)
                .extracting(message -> ((RecordSplit) message).lineage())
                .isNotEmpty().containsOnly(Lineage.of(2, List.of()));
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemProgressed.class, progressed -> assertThat(
                        progressed.generation()).isEqualTo(2));
        assertThat(corrections().list(item.itemId(), FailureStore.WHOLE_ITEM))
                .singleElement().satisfies(retry ->
                {
                    assertThat(retry.kind())
                            .isEqualTo(CorrectionStore.Kind.RETRY);
                    assertThat(retry.errorCode()).startsWith("PARSE_");
                });
    }

    /**
     * A reprocess of an item split to its end cuts it again from the start
     * as its next generation (STAGES.md §15.8.4): each record of the new
     * generation, caused by the run, and its end of that generation. The
     * same reprocess taken again is a repeat, and an older one, taken
     * after, is superseded.
     *
     * @throws Exception if the test fails
     */
    @Test
    void reprocessesAnItemAsItsNextGeneration() throws Exception
    {
        LandedItem item = land("1,a\n2,b\n3,c\n4,d\n");
        ItemProcessor processor = processor();
        assertThat(process(processor, item).result())
                .isEqualTo(ItemProcessor.Result.COMPLETED);
        publisher.sent.clear();
        UUID runId = UuidV7.next(System.currentTimeMillis());

        ItemProcessor.Outcome outcome = reprocess(processor, item, 2, runId);

        assertThat(outcome.result())
                .isEqualTo(ItemProcessor.Result.COMPLETED);
        assertThat(outcome.recordCount()).isEqualTo(4);
        assertThat(messages()).filteredOn(RecordSplit.class::isInstance)
                .hasSize(4).allSatisfy(message ->
                {
                    RecordSplit record = (RecordSplit) message;
                    assertThat(record.lineage())
                            .isEqualTo(Lineage.of(2, List.of()));
                    assertThat(record.cause().kind())
                            .isEqualTo(ConnectorMessage.Cause.REPROCESS);
                    assertThat(record.cause().runId()).isEqualTo(runId);
                });
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemSplit.class, end ->
                {
                    assertThat(end.generation()).isEqualTo(2);
                    assertThat(end.interrupted()).isFalse();
                });

        assertThat(reprocess(processor, item, 2, runId).result())
                .isEqualTo(ItemProcessor.Result.COMPLETED);
        assertThat(reprocess(processor, item, 3, runId).result())
                .isEqualTo(ItemProcessor.Result.COMPLETED);
        assertThat(reprocess(processor, item, 2, runId).result())
                .isEqualTo(ItemProcessor.Result.SUPERSEDED);
        assertThat(processor.checkpoint(item.itemId())).hasValueSatisfying(
                checkpoint -> assertThat(checkpoint.generation())
                        .isEqualTo(3));
    }

    /**
     * A newer generation queued while an item is split stops it after the
     * batch under way (STAGES.md §15.8.6): its checkpoint is
     * {@code INTERRUPTED}, and its end, {@code item.split}, says so, with
     * what it cut. The newer generation then cuts the item from the start.
     *
     * @throws Exception if the test fails
     */
    @Test
    void interruptsAGenerationForANewerOne() throws Exception
    {
        LandedItem item = land("1,a\n2,b\n3,c\n4,d\n5,e\n6,f\n7,g\n");
        ItemProcessor processor = processor(
                (itemId, generation) -> generation == 1 ? 2 : 0);

        ItemProcessor.Outcome first = process(processor, item);

        assertThat(first.result())
                .isEqualTo(ItemProcessor.Result.INTERRUPTED);
        assertThat(processor.checkpoint(item.itemId())).hasValueSatisfying(
                checkpoint -> assertThat(checkpoint.state())
                        .isEqualTo(Checkpoint.State.INTERRUPTED));
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemSplit.class, end ->
                {
                    assertThat(end.interrupted()).isTrue();
                    assertThat(end.generation()).isEqualTo(1);
                    assertThat(end.recordCount()).isEqualTo(3);
                });

        ItemProcessor.Outcome second = reprocess(processor, item, 2,
                UuidV7.next(System.currentTimeMillis()));

        assertThat(second.result())
                .isEqualTo(ItemProcessor.Result.COMPLETED);
        assertThat(second.recordCount()).isEqualTo(7);
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemSplit.class, end ->
                {
                    assertThat(end.interrupted()).isFalse();
                    assertThat(end.generation()).isEqualTo(2);
                    assertThat(end.recordCount()).isEqualTo(7);
                });
    }

    /**
     * A correction of the whole item whose generation is older than the
     * item's by the time it is applied, a reprocess having come first,
     * isn't cut: it fails, {@code CORRECTION_SUPERSEDED}, and no failure is
     * added (STAGES.md §15.8.5).
     *
     * @throws Exception if the test fails
     */
    @Test
    void failsACorrectionAReprocessSuperseded() throws Exception
    {
        LandedItem item = land("1,ok\n2,ok\n3,ok\n4,ok\n5,\"never closed\n");
        ItemProcessor processor = processor();
        process(processor, item);
        CorrectionStore.Pending correction = submit(item.itemId(),
                FailureStore.WHOLE_ITEM,
                "1,ok\n2,ok\n3,ok\n4,ok\n5,\"now closed\"\n");
        reprocess(processor, item, 3, UuidV7.next(System.currentTimeMillis()));
        int failuresBefore = failures().failures(item.itemId()).size();

        CorrectionStore.Outcome outcome = processor.correct(correction,
                item.digest(), LandedRefs.NONE, lease());

        assertThat(outcome.passed()).isFalse();
        assertThat(outcome.errorCode())
                .isEqualTo(ErrorCode.CORRECTION_SUPERSEDED.name());
        assertThat(failures().failures(item.itemId()))
                .hasSize(failuresBefore);
        assertThat(processor.checkpoint(item.itemId())).hasValueSatisfying(
                checkpoint -> assertThat(checkpoint.generation())
                        .isEqualTo(3));
    }

    /**
     * Reprocesses a landed item as a generation.
     *
     * @param processor  the processor
     * @param item       the item
     * @param generation the generation
     * @param runId      the run
     * @return the outcome
     * @throws Exception if processing throws
     */
    ItemProcessor.Outcome reprocess(ItemProcessor processor, LandedItem item,
            int generation, UUID runId) throws Exception
    {
        return processor.reprocess(item.itemId(), item.digest(),
                () -> LandedItemSource.open(landed, item.itemId(), keys),
                lease(), LandedRefs.NONE, generation, runId);
    }

    /**
     * An item complete at the split stage whose failure an operator
     * reopens is announced in progress, reopening its completion
     * downstream, and once the failure is declined again completes a
     * second time under an ID of its own (STAGES.md §15.6e); the same end
     * announced again keeps its number.
     *
     * @throws Exception if the test fails
     */
    @Test
    void completesAgainAnItemWhoseFailureIsReopened() throws Exception
    {
        LandedItem item = land("1,ok\n2,\"never closed\n");
        ItemProcessor processor = processor();
        process(processor, item);
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemProgressed.class, progress ->
                        assertThat(progress.completion()).isZero());
        FailureStore failures = failures();
        long seq = failures.failures(item.itemId()).getFirst().failure()
                .seq();

        failures.change(item.itemId(), seq,
                java.util.Set.of(FailureStore.State.FAILED),
                FailureStore.State.DECLINED, "declined", "alice", null);
        publisher.sent.clear();
        processor.reannounce(item.itemId(), item.digest(), LandedRefs.NONE);
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemSplit.class, split ->
                {
                    assertThat(split.completion()).isEqualTo(1);
                    assertThat(split.messageId())
                            .isEqualTo("is-" + item.itemId());
                });
        // The same end again: the same number, a repeat downstream drops.
        publisher.sent.clear();
        processor.reannounce(item.itemId(), item.digest(), LandedRefs.NONE);
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemSplit.class, split ->
                        assertThat(split.completion()).isEqualTo(1));

        failures.change(item.itemId(), seq,
                java.util.Set.of(FailureStore.State.DECLINED),
                FailureStore.State.FAILED, "reopened", "alice", null);
        publisher.sent.clear();
        processor.reannounce(item.itemId(), item.digest(), LandedRefs.NONE);
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemProgressed.class, progress ->
                {
                    assertThat(progress.completion()).isEqualTo(1);
                    assertThat(progress.openCount()).isEqualTo(1);
                    assertThat(progress.messageId()).endsWith("~c1");
                });

        failures.change(item.itemId(), seq,
                java.util.Set.of(FailureStore.State.FAILED),
                FailureStore.State.DECLINED, "declined", "alice", null);
        publisher.sent.clear();
        processor.reannounce(item.itemId(), item.digest(), LandedRefs.NONE);
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemSplit.class, split ->
                {
                    assertThat(split.completion()).isEqualTo(2);
                    assertThat(split.messageId())
                            .isEqualTo("is-" + item.itemId() + "~c2");
                });
    }

    /**
     * Items whose ends were sent before ends were numbered (STAGES.md
     * §15.6f) are numbered 1 at the next start if none of their failures
     * is open, so reopening one withdraws completion 1; an item still open
     * isn't touched, and completes first under its usual ID.
     *
     * @throws Exception if the test fails
     */
    @Test
    void numbersTheCompletionsOfEarlierItems() throws Exception
    {
        ItemProcessor processor = processor();
        LandedItem clean = land("1,ok\n2,ok\n");
        LandedItem declined = land("1,ok\n2,\"never closed\n");
        LandedItem open = land("3,ok\n4,\"never closed\n");
        for (LandedItem item : List.of(clean, declined, open))
        {
            process(processor, item);
        }
        FailureStore failures = failures();
        long seq = failures.failures(declined.itemId()).getFirst().failure()
                .seq();
        failures.change(declined.itemId(), seq,
                java.util.Set.of(FailureStore.State.FAILED),
                FailureStore.State.DECLINED, "declined", "alice", null);
        processor.reannounce(declined.itemId(), declined.digest(),
                LandedRefs.NONE);
        // As an earlier build left them: no numbers.
        try (java.sql.Connection connection =
                SplitTestSupport.database().getConnection();
                java.sql.Statement statement = connection.createStatement())
        {
            statement.executeUpdate("UPDATE " + schema + ".split_item"
                    + " SET completion = 0, completed = false");
        }

        ItemCheckpoints checkpoints = SplitTestSupport.checkpoints(schema,
                new RecordIds(IdKeys.loadOrCreateShared(records, keys,
                        RECORDS_KEK)));
        assertThat(checkpoints.numberEarlierCompletions(schema, "split"))
                .isEqualTo(2);
        assertThat(checkpoints.numberEarlierCompletions(schema, "split"))
                .isZero();

        failures.change(declined.itemId(), seq,
                java.util.Set.of(FailureStore.State.DECLINED),
                FailureStore.State.FAILED, "reopened", "alice", null);
        publisher.sent.clear();
        processor.reannounce(declined.itemId(), declined.digest(),
                LandedRefs.NONE);
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemProgressed.class, progress ->
                {
                    assertThat(progress.completion()).isEqualTo(1);
                    assertThat(progress.messageId()).endsWith("~c1");
                });

        long openSeq = failures.failures(open.itemId()).getFirst()
                .failure().seq();
        failures.change(open.itemId(), openSeq,
                java.util.Set.of(FailureStore.State.FAILED),
                FailureStore.State.DECLINED, "declined", "alice", null);
        publisher.sent.clear();
        processor.reannounce(open.itemId(), open.digest(), LandedRefs.NONE);
        assertThat(messages().getLast()).isInstanceOfSatisfying(
                ItemSplit.class, split -> assertThat(split.messageId())
                        .isEqualTo("is-" + open.itemId()));
    }
}
