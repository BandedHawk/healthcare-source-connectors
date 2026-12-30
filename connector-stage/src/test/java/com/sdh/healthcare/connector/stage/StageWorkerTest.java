/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.broker.receive.BatchHandler;
import com.sdh.healthcare.connector.broker.receive.BrokerMessage;
import com.sdh.healthcare.connector.contract.ContractVersion;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.ItemConverted;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.ItemLanded;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.ItemProgressed;
import com.sdh.healthcare.connector.contract.message.ConnectorMessage.RecordStored;
import com.sdh.healthcare.connector.contract.message.Lineage;
import com.sdh.healthcare.connector.contract.message.PayloadCodec;
import com.sdh.healthcare.connector.core.failure.CorrectionStore;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Tests for {@link StageWorker}, on a real Postgres, with real sealing and
 * a processor that stores record ids.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class StageWorkerTest
{

    /** How the workers run: claims short enough to test expiry. */
    static final StageWorker.Settings SETTINGS = new StageWorker.Settings(4,
            Duration.ofSeconds(30), Duration.ofSeconds(5),
            Duration.ofMillis(50), Duration.ofSeconds(5));

    /** The audit events. */
    @RegisterExtension
    final AuditCapture audit = new AuditCapture();

    /** Every record committed, over all workers. */
    final List<String> committed =
            Collections.synchronizedList(new ArrayList<>());

    /** The stage's output, shared by all workers. */
    final StageTestSupport.RecordingPublisher output =
            new StageTestSupport.RecordingPublisher();

    /** The workers made, closed after each test. */
    final List<StageWorker<String>> workers = new ArrayList<>();

    /** The registry's schema for this test. */
    String schema;

    /** The item the records are from. */
    final UUID item = UUID.randomUUID();

    /** Creates the tests; JUnit runs each test on a new instance. */
    StageWorkerTest()
    {
    }

    /** Gives each test its own tables. */
    @BeforeEach
    void tables()
    {
        schema = StageTestSupport.freshSchema();
    }

    /** Closes the workers. */
    @AfterEach
    void close()
    {
        for (StageWorker<String> worker : workers)
        {
            worker.close();
        }
    }

    /**
     * A worker.
     *
     * @param owner     its name in the claims
     * @param processor its processor
     * @return the worker, started
     */
    StageWorker<String> worker(String owner,
            StageTestSupport.TestProcessor processor)
    {
        StageWorker<String> worker = new StageWorker<>(processor,
                StageTestSupport.registry(schema, owner),
                StageTestSupport.stageOpener(),
                StageTestSupport.stageSealer(), output, SETTINGS);
        worker.start();
        workers.add(worker);
        return worker;
    }

    /**
     * A processor at version 1, committing to this test's list.
     *
     * @return the processor
     */
    StageTestSupport.TestProcessor processor()
    {
        return new StageTestSupport.TestProcessor(1, committed);
    }

    /**
     * An item's records, with its total last.
     *
     * @param records how many
     * @return the batch
     */
    List<BrokerMessage> batch(int records)
    {
        List<BrokerMessage> batch = new ArrayList<>();
        for (int seq = 0; seq < records; seq++)
        {
            batch.add(StageTestSupport.record(item, seq));
        }
        batch.add(StageTestSupport.total(item, records));
        return batch;
    }

    /**
     * The record messages sent, by record id. A message sent again has the
     * same id, and the stage after drops it, so each id is listed once.
     *
     * @return the ids, in the order first sent
     */
    List<String> sentRecords()
    {
        return output.opened().stream()
                .filter(RecordStored.class::isInstance)
                .map(message -> ((RecordStored) message).recordId())
                .distinct().toList();
    }

    /**
     * The item-complete messages sent.
     *
     * @return the messages, in order
     */
    List<ItemConverted> sentItems()
    {
        return output.opened().stream()
                .filter(ItemConverted.class::isInstance)
                .map(ItemConverted.class::cast).toList();
    }

    /**
     * The item-progress messages sent.
     *
     * @return the messages, in order
     */
    List<ItemProgressed> sentProgress()
    {
        return output.opened().stream()
                .filter(ItemProgressed.class::isInstance)
                .map(ItemProgressed.class::cast).toList();
    }

    /**
     * A record that fails is stored and kept in the fail store, once, and
     * not sent on; its item isn't complete while the failure is open, and
     * gets item.progress instead, once for its counts (STAGES.md §15.6).
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void keepsAFailureAndReportsItsItemInProgress()
            throws InterruptedException
    {
        StageTestSupport.TestProcessor processor = processor();
        StageWorker<String> worker = worker("pod-a", processor);
        assertThat(worker.handle(batch(5)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(committed).hasSize(5);
        assertThat(sentRecords()).hasSize(4)
                .doesNotContain("rec-" + item + "-4");
        assertThat(sentItems()).isEmpty();
        assertThat(sentProgress()).singleElement().satisfies(progress ->
        {
            assertThat(progress.itemId()).isEqualTo(item);
            assertThat(progress.recordCount()).isEqualTo(5);
            assertThat(progress.passedCount()).isEqualTo(4);
            assertThat(progress.openCount()).isEqualTo(1);
        });
        assertThat(processor.progressed).singleElement().satisfies(
                progress -> assertThat(progress.complete()).isFalse());
        assertThat(processor.completed).isEmpty();
        assertThat(audit.names()).containsExactly("failure.failed",
                "item.progress");
        FailureStore failures = StageTestSupport.registry(schema, "pod-a")
                .failureStore();
        assertThat(failures.failures(item)).singleElement().satisfies(
                stored ->
                {
                    assertThat(stored.state())
                            .isEqualTo(FailureStore.State.FAILED);
                    assertThat(stored.failure().seq()).isEqualTo(4);
                    assertThat(stored.failure().errorCode())
                            .isEqualTo("TEST_FAILED");
                    assertThat(stored.failure().version()).isEqualTo("v1");
                });

        // Delivered again: a duplicate, with nothing new to report.
        assertThat(worker.handle(batch(5)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(committed).hasSize(5);
        assertThat(sentProgress()).hasSize(1);
        assertThat(failures.counts(item))
                .isEqualTo(new FailureStore.Counts(1, 0, 0));
    }

    /**
     * Once an operator declines an item's last open failure, the worker's
     * revisit finds the item changed and completes it; a revisit with
     * nothing changed sends nothing (STAGES.md §15.3).
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void completesAnItemOnceItsFailureIsDeclined() throws InterruptedException
    {
        StageTestSupport.TestProcessor processor = processor();
        StageWorker<String> worker = worker("pod-a", processor);
        assertThat(worker.handle(batch(5)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(sentProgress()).hasSize(1);
        worker.revisit();
        assertThat(sentProgress()).hasSize(1);
        assertThat(sentItems()).isEmpty();

        FailureStore failures = StageTestSupport.registry(schema, "pod-a")
                .failureStore();
        failures.change(item, 4, Set.of(FailureStore.State.FAILED),
                FailureStore.State.DECLINED, "declined", "alice", null);
        worker.revisit();
        assertThat(sentItems()).singleElement().satisfies(done ->
        {
            assertThat(done.itemId()).isEqualTo(item);
            assertThat(done.recordCount()).isEqualTo(5);
        });
        // The producer had the item's result once, in progress; the
        // decline sends it nothing (STAGES.md §15.8.7).
        assertThat(processor.progressed).hasSize(1);
        assertThat(processor.completed).isEmpty();

        // Complete: not revisited again.
        worker.revisit();
        assertThat(sentItems()).hasSize(1);
        assertThat(failures.counts(item))
                .isEqualTo(new FailureStore.Counts(0, 1, 0));
    }

    /**
     * An item complete here whose failure an operator reopens is
     * incomplete again (STAGES.md §15.6e): the worker reports it in
     * progress, reopening its first completion, and once the failure is
     * declined again completes it a second time, under a new message ID.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void completesAgainAnItemWhoseFailureIsReopened()
            throws InterruptedException
    {
        StageTestSupport.TestProcessor processor = processor();
        StageWorker<String> worker = worker("pod-a", processor);
        assertThat(worker.handle(batch(5)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        FailureStore failures = StageTestSupport.registry(schema, "pod-a")
                .failureStore();
        failures.change(item, 4, Set.of(FailureStore.State.FAILED),
                FailureStore.State.DECLINED, "declined", "alice", null);
        worker.revisit();
        assertThat(sentItems()).singleElement().satisfies(done ->
                assertThat(done.completion()).isEqualTo(1));
        String first = sentItems().get(0).messageId();

        failures.change(item, 4, Set.of(FailureStore.State.DECLINED),
                FailureStore.State.FAILED, "reopened", "alice", null);
        worker.revisit();
        assertThat(audit.names()).contains("stage.item_reopened");
        assertThat(sentProgress()).last().satisfies(progress ->
        {
            assertThat(progress.completion()).isEqualTo(1);
            assertThat(progress.openCount()).isEqualTo(1);
            assertThat(progress.messageId()).endsWith("~c1");
        });
        assertThat(sentItems()).hasSize(1);

        failures.change(item, 4, Set.of(FailureStore.State.FAILED),
                FailureStore.State.DECLINED, "declined", "alice", null);
        worker.revisit();
        assertThat(sentItems()).hasSize(2).last().satisfies(done ->
        {
            assertThat(done.completion()).isEqualTo(2);
            assertThat(done.messageId()).isNotEqualTo(first)
                    .endsWith("~c2");
        });
        // Reported to the producer once, in progress, before any operator
        // action (STAGES.md §15.8.7).
        assertThat(processor.progressed).hasSize(1);
        assertThat(processor.completed).isEmpty();

        // Complete again: nothing more.
        worker.revisit();
        assertThat(sentItems()).hasSize(2);
    }

    /**
     * An operator's correction is processed by a worker (STAGES.md
     * §15.6c) as the next revision of its record's place (§15.8.5): one
     * that fails supersedes the failure, and is a failure of its own, open,
     * so the item stays incomplete, sending nothing; one that passes is
     * stored and sent on with its revision, supersedes the failure, and the
     * item completes with every record passed. The producer's result is
     * sent only for the item's first report, not after the correction. A
     * second correction while one is pending is refused.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void appliesAnOperatorsCorrection() throws InterruptedException
    {
        StageTestSupport.TestProcessor processor = processor();
        StageWorker<String> worker = worker("pod-a", processor);
        assertThat(worker.handle(batch(5)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        StageRegistry registry = StageTestSupport.registry(schema, "pod-a");
        CorrectionStore corrections = registry.correctionStore();
        FailureStore failures = registry.failureStore();

        assertThat(corrections.submit(item, 4, "still bad".getBytes(US_ASCII),
                StageTestSupport.CORRECTION_KEYS,
                StageTestSupport.CORRECTION_KEK, "alice")).isEqualTo(1);
        assertThatThrownBy(() -> corrections.submit(item, 4,
                "again".getBytes(US_ASCII), StageTestSupport.CORRECTION_KEYS,
                StageTestSupport.CORRECTION_KEK, "alice"))
                .isInstanceOf(FailureStore.RefusedException.class);
        worker.applyCorrections();
        worker.revisit();
        Lineage second = Lineage.FIRST.nextRevision(Lineage.CONVERT);
        assertThat(failures.failure(item, 4)).get().satisfies(stored ->
        {
            assertThat(stored.state()).isEqualTo(FailureStore.State.FAILED);
            assertThat(stored.failure().lineage()).isEqualTo(second);
        });
        assertThat(failures.failures(item)).extracting(
                FailureStore.Stored::state).containsExactlyInAnyOrder(
                        FailureStore.State.FAILED,
                        FailureStore.State.SUPERSEDED);
        assertThat(sentRecords()).hasSize(4);
        assertThat(sentItems()).isEmpty();
        assertThat(audit.names()).contains("failure.correction_submitted",
                "failure.correction_failed");

        assertThat(corrections.submit(item, 4, "fixed".getBytes(US_ASCII),
                StageTestSupport.CORRECTION_KEYS,
                StageTestSupport.CORRECTION_KEK, "alice")).isEqualTo(2);
        worker.applyCorrections();
        worker.revisit();
        assertThat(sentRecords()).hasSize(5)
                .contains("rec-" + item + "-4-c2");
        assertThat(failures.failure(item, 4)).get()
                .extracting(FailureStore.Stored::state)
                .isEqualTo(FailureStore.State.SUPERSEDED);
        assertThat(failures.failures(item)).extracting(
                FailureStore.Stored::state).containsOnly(
                        FailureStore.State.SUPERSEDED);
        assertThat(corrections.list(item, 4)).extracting(
                CorrectionStore.Listed::state).containsExactly(
                        CorrectionStore.State.FAILED,
                        CorrectionStore.State.PASSED);
        assertThat(corrections.list(item, 4).get(1).recordId())
                .isEqualTo("rec-" + item + "-4-c2");
        assertThat(sentItems()).singleElement().satisfies(done ->
        {
            assertThat(done.recordCount()).isEqualTo(5);
            assertThat(done.failedRecordCount()).isZero();
        });
        // Reported to the producer once, in progress, before the
        // corrections (STAGES.md §15.8.7).
        assertThat(processor.progressed).hasSize(1);
        assertThat(processor.completed).isEmpty();

        // Nothing left: a later interval does nothing more.
        worker.applyCorrections();
        worker.revisit();
        assertThat(sentRecords()).hasSize(5);
        assertThat(sentItems()).hasSize(1);
    }

    /**
     * A retry (STAGES.md §15.6e) is processed as a correction, the next
     * revision of its place (§15.8.5): one that fails supersedes the
     * failure, and its own failure is the one open, with the retry's
     * error kept on its row; one that passes supersedes that, and
     * completes the item.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void appliesARetry() throws InterruptedException
    {
        StageTestSupport.TestProcessor processor = processor();
        StageWorker<String> worker = worker("pod-a", processor);
        assertThat(worker.handle(batch(5)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        StageRegistry registry = StageTestSupport.registry(schema, "pod-a");
        CorrectionStore corrections = registry.correctionStore();
        FailureStore failures = registry.failureStore();

        assertThat(corrections.submit(item, 4, "still bad".getBytes(US_ASCII),
                StageTestSupport.CORRECTION_KEYS,
                StageTestSupport.CORRECTION_KEK, "alice",
                CorrectionStore.Kind.RETRY)).isEqualTo(1);
        worker.applyCorrections();
        worker.revisit();
        assertThat(failures.failure(item, 4)).get()
                .extracting(FailureStore.Stored::state)
                .isEqualTo(FailureStore.State.FAILED);
        assertThat(corrections.list(item, 4)).singleElement()
                .satisfies(retry ->
                {
                    assertThat(retry.kind())
                            .isEqualTo(CorrectionStore.Kind.RETRY);
                    assertThat(retry.state())
                            .isEqualTo(CorrectionStore.State.FAILED);
                    assertThat(retry.errorCode()).isNotNull();
                });
        assertThat(sentItems()).isEmpty();
        assertThat(audit.names()).contains("failure.retry_submitted",
                "failure.retry_failed");

        assertThat(corrections.submit(item, 4, "same".getBytes(US_ASCII),
                StageTestSupport.CORRECTION_KEYS,
                StageTestSupport.CORRECTION_KEK, "alice",
                CorrectionStore.Kind.RETRY)).isEqualTo(2);
        worker.applyCorrections();
        worker.revisit();
        assertThat(failures.failure(item, 4)).get().satisfies(stored ->
        {
            assertThat(stored.state())
                    .isEqualTo(FailureStore.State.SUPERSEDED);
            assertThat(stored.failure().lineage()).isEqualTo(Lineage.FIRST
                    .nextRevision(Lineage.CONVERT));
        });
        assertThat(sentRecords()).contains("rec-" + item + "-4-c2");
        assertThat(audit.names()).contains("failure.retried");
        assertThat(sentItems()).singleElement().satisfies(done ->
                assertThat(done.failedRecordCount()).isZero());
    }

    /**
     * An item the stage before still has failures open for comes with its
     * item.progress: the records passed so far are handled, and the item
     * reported in progress, but not completed until its final total comes
     * (STAGES.md §15.6).
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void waitsForTheStageBeforeToCompleteAnItem() throws InterruptedException
    {
        StageTestSupport.TestProcessor processor = processor();
        StageWorker<String> worker = worker("pod-a", processor);
        List<BrokerMessage> partial = new ArrayList<>();
        for (int seq = 0; seq < 3; seq++)
        {
            partial.add(StageTestSupport.record(item, seq));
        }
        partial.add(StageTestSupport.received(new ItemProgressed(item,
                "convert", "before", 4, 3, 1, 0, null, null, null,
                java.time.Instant.EPOCH, null)));
        assertThat(worker.handle(partial))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(sentItems()).isEmpty();
        assertThat(sentProgress()).singleElement().satisfies(progress ->
        {
            assertThat(progress.passedCount()).isEqualTo(3);
            assertThat(progress.openCount()).isZero();
        });
        assertThat(processor.progressed).singleElement().satisfies(
                progress -> assertThat(progress.upstreamOpen()).isTrue());

        // The stage before resolved its failure: one more record, and its
        // final total.
        assertThat(worker.handle(List.of(StageTestSupport.record(item, 3),
                StageTestSupport.total(item, 4))))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(sentItems()).singleElement().satisfies(done ->
                assertThat(done.recordCount()).isEqualTo(4));
        // Its result went to the producer in progress; what the stage
        // before's operator resolved sends it nothing (STAGES.md §15.8.7).
        assertThat(processor.completed).isEmpty();
    }

    /**
     * A batch is processed, committed once, sent, counted as stored, and
     * its item completed with its counts.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void storesSendsAndCompletesAnItem() throws InterruptedException
    {
        StageWorker<String> worker = worker("pod-a", processor());
        assertThat(worker.handle(batch(4)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(committed).hasSize(4).doesNotHaveDuplicates();
        assertThat(sentRecords()).containsExactlyInAnyOrderElementsOf(
                committed);
        assertThat(sentItems()).singleElement().satisfies(done ->
        {
            assertThat(done.itemId()).isEqualTo(item);
            assertThat(done.recordCount()).isEqualTo(4);
            assertThat(done.failedRecordCount()).isZero();
        });
        assertThat(sentProgress()).isEmpty();
        assertThat(audit.counter("sdh.records.stored")).isEqualTo(4);
        assertThat(audit.names()).containsExactly("stage.item_completed");
        assertThat(audit.attributes("stage.item_completed"))
                .containsEntry("sdh.stage", "convert")
                .containsEntry("sdh.result", "COMPLETED")
                .containsKey("sdh.count")
                .containsKey("sdh.failed_count");
    }

    /**
     * An item's end sent again for the stage after (STAGES.md §13.2) has
     * the id, counts and number of the one sent, so the stage after drops a
     * repeat; nothing is audited as completed again. An item not ended here
     * has nothing sent.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void sendsAnItemsEndAgainUnderItsId() throws Exception
    {
        StageWorker<String> worker = worker("pod-a", processor());
        assertThat(worker.resendEnd(item)).isFalse();
        assertThat(worker.handle(batch(4)))
                .isEqualTo(BatchHandler.Outcome.DONE);

        assertThat(worker.resendEnd(item)).isTrue();
        assertThat(sentItems()).hasSize(2);
        ItemConverted first = sentItems().get(0);
        assertThat(sentItems().get(1)).satisfies(again ->
        {
            assertThat(again.messageId()).isEqualTo(first.messageId());
            assertThat(again.recordCount()).isEqualTo(4);
            assertThat(again.failedRecordCount()).isZero();
            assertThat(again.completion()).isEqualTo(first.completion());
            assertThat(again.generation()).isEqualTo(first.generation());
        });
        assertThat(audit.names()).containsExactly("stage.item_completed");
        assertThat(worker.resendEnd(UUID.randomUUID())).isFalse();
    }

    /**
     * An item whose failure here is open has its last {@code item.progress}
     * sent again, under its id; it isn't completed.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void sendsAnOpenItemsProgressAgain() throws Exception
    {
        StageWorker<String> worker = worker("pod-a", processor());
        assertThat(worker.handle(batch(5)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(sentProgress()).hasSize(1);

        assertThat(worker.resendEnd(item)).isTrue();
        assertThat(sentProgress()).hasSize(2).extracting(
                ItemProgressed::messageId).containsOnly(
                        sentProgress().get(0).messageId());
        assertThat(sentItems()).isEmpty();
    }

    /**
     * An item's total coming before its records, in another batch, and a
     * record twice in one batch, change nothing.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void takesTheTotalBeforeTheRecords() throws InterruptedException
    {
        StageWorker<String> worker = worker("pod-a", processor());
        assertThat(worker.handle(List.of(StageTestSupport.total(item, 2))))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(sentItems()).isEmpty();
        assertThat(worker.handle(List.of(StageTestSupport.record(item, 0),
                StageTestSupport.record(item, 0),
                StageTestSupport.record(item, 1))))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(committed).hasSize(2);
        assertThat(sentItems()).hasSize(1);
    }

    /**
     * A batch delivered again to another worker of the same version is
     * recognised without processing it again: nothing is committed, sent or
     * counted as stored again, each record is audited as a duplicate, and
     * nothing is flushed.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void dropsDuplicates() throws InterruptedException
    {
        worker("pod-a", processor()).handle(batch(3));
        int sent = output.sent.size();
        StageTestSupport.TestProcessor again = processor();
        assertThat(worker("pod-b", again).handle(batch(3)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(again.processed).hasValue(0);
        assertThat(committed).hasSize(3);
        assertThat(output.sent).hasSize(sent);
        assertThat(audit.counter("sdh.records.stored")).isEqualTo(3);
        assertThat(audit.names()).containsExactly("stage.item_completed",
                "record.duplicate", "record.duplicate", "record.duplicate");
        assertThat(audit.flushes()).isZero();
        assertThat(audit.attributes("record.duplicate"))
                .containsEntry("sdh.version", "v1")
                .containsEntry("sdh.stored_version", "v1")
                .containsEntry("sdh.state", "SENT");
    }

    /**
     * A record received again under another version is a duplicate, never
     * processed again (STAGES.md §14.3): the first output stays, nothing
     * goes to the dead-letter queue, and the version that differs is
     * audited, {@code record.version_differs}, with what an operator needs
     * to find the record. A later version can't stop the worker on a record
     * stored under an earlier one.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void takesARecordUnderAnotherVersionAsADuplicateUnprocessed()
            throws InterruptedException
    {
        worker("pod-a", processor()).handle(batch(1));
        int sent = output.sent.size();
        StageTestSupport.TestProcessor changed =
                new StageTestSupport.TestProcessor(2, committed);
        assertThat(worker("pod-b", changed).handle(batch(1)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(changed.processed).hasValue(0);
        assertThat(committed).hasSize(1);
        assertThat(output.sent).hasSize(sent);
        assertThat(audit.names()).containsSubsequence(
                "record.version_differs", "record.duplicate");
        assertThat(audit.names()).doesNotContain("record.compare_started",
                "record.conflict");
        assertThat(audit.flushes()).isZero();
        assertThat(audit.attributes("record.version_differs"))
                .containsEntry("sdh.stage", "convert")
                .containsEntry("sdh.item_id", item.toString())
                .containsEntry("sdh.seq", 0L)
                .containsEntry("sdh.broker_message_id",
                        StageTestSupport.record(item, 0).messageId())
                .containsEntry("sdh.version", "v2")
                .containsEntry("sdh.stored_version", "v1")
                .containsEntry("sdh.state", "SENT");
    }

    /**
     * A send that fails leaves the records stored but unsent: the batch is
     * tried again, sends them (again, for those the broker took) without
     * committing them again, and then completes the item.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void sendsAgainWhatWasStoredButNotSent() throws InterruptedException
    {
        StageWorker<String> worker = worker("pod-a", processor());
        output.failures.set(1);
        assertThat(worker.handle(batch(3)))
                .isEqualTo(BatchHandler.Outcome.RETRY);
        assertThat(committed).hasSize(3);
        assertThat(sentItems()).isEmpty();

        assertThat(worker.handle(batch(3)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(committed).hasSize(3);
        assertThat(sentRecords()).containsExactlyInAnyOrderElementsOf(
                committed);
        assertThat(sentItems()).hasSize(1);

        // Another worker that receives them later finds them sent.
        int sent = output.sent.size();
        worker("pod-b", processor()).handle(batch(3));
        assertThat(output.sent).hasSize(sent);
    }

    /**
     * Another worker's redelivery of a record stored but never sent sends
     * it, as the worker that stored it would have.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void anotherWorkerSendsWhatWasNeverSent() throws InterruptedException
    {
        output.failures.set(1);
        worker("pod-a", processor()).handle(batch(2));
        assertThat(worker("pod-b", processor()).handle(batch(2)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(committed).hasSize(2);
        assertThat(sentRecords()).containsExactlyInAnyOrderElementsOf(
                committed);
        assertThat(sentItems()).hasSize(1);
    }

    /**
     * A record another worker holds is waited for, after the rest of the
     * batch is stored and sent, and taken over once that claim expires,
     * as a second attempt.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void waitsForAnotherWorkersClaim() throws InterruptedException
    {
        StageRegistry stalled = StageTestSupport.registry(schema, "pod-z");
        String held = "rec-" + item + "-1";
        stalled.claim(held, item, Duration.ofMillis(500));
        StageTestSupport.TestProcessor processor = processor();
        long start = System.nanoTime();
        assertThat(worker("pod-a", processor).handle(batch(3)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(Duration.ofNanos(System.nanoTime() - start))
                .isGreaterThanOrEqualTo(Duration.ofMillis(400));
        assertThat(committed).hasSize(3);
        assertThat(committed.get(2)).isEqualTo(held);
        assertThat(processor.attempts).containsEntry(held, 2);
        assertThat(sentItems()).hasSize(1);
    }

    /**
     * Two workers given the same batch at once store each record once,
     * and between them send every record that passed and report the item
     * in progress, its failures open.
     *
     * @throws Exception if a worker fails
     */
    @Test
    void twoWorkersAtOnceStoreEachRecordOnce() throws Exception
    {
        List<BrokerMessage> batch = batch(40);
        List<StageWorker<String>> both = List.of(
                worker("pod-a", processor()), worker("pod-b", processor()));
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try
        {
            List<Future<BatchHandler.Outcome>> outcomes = new ArrayList<>();
            for (StageWorker<String> worker : both)
            {
                outcomes.add(pool.submit(() -> worker.handle(batch)));
            }
            for (Future<BatchHandler.Outcome> outcome : outcomes)
            {
                assertThat(outcome.get())
                        .isEqualTo(BatchHandler.Outcome.DONE);
            }
        }
        finally
        {
            pool.shutdownNow();
        }
        assertThat(committed).hasSize(40).doesNotHaveDuplicates();
        // Every record but the 8 that failed, which are in the fail store.
        assertThat(sentRecords()).hasSize(32);
        assertThat(committed).containsAll(sentRecords());
        assertThat(sentItems()).isEmpty();
        assertThat(sentProgress()).isNotEmpty().allSatisfy(progress ->
        {
            assertThat(progress.recordCount()).isEqualTo(40);
            assertThat(progress.openCount()).isEqualTo(8);
        });
        assertThat(StageTestSupport.registry(schema, "pod-a").failureStore()
                .counts(item)).isEqualTo(new FailureStore.Counts(8, 0, 0));
    }

    /**
     * A worker handed two batches at once, as by two of a pod's consumers
     * (docs/PERFORMANCE.md §3.4), processes the second's records while the
     * first commits; the commits still go one at a time, and both items
     * complete, each record stored once.
     *
     * @throws Exception if a worker fails
     */
    @Test
    void processesOneBatchWhileAnotherCommits() throws Exception
    {
        CountDownLatch committing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger inCommit = new AtomicInteger();
        AtomicInteger mostInCommit = new AtomicInteger();
        StageTestSupport.TestProcessor processor =
                new StageTestSupport.TestProcessor(1, committed)
                {
                    @Override
                    public List<ConnectorMessage> commit(
                            List<StageOutput<String>> outputs)
                    {
                        mostInCommit.accumulateAndGet(
                                inCommit.incrementAndGet(), Math::max);
                        try
                        {
                            committing.countDown();
                            if (!release.await(10, TimeUnit.SECONDS))
                            {
                                throw new IllegalStateException(
                                        "Not released");
                            }
                            return super.commit(outputs);
                        }
                        catch (InterruptedException interrupted)
                        {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(interrupted);
                        }
                        finally
                        {
                            inCommit.decrementAndGet();
                        }
                    }
                };
        StageWorker<String> worker = worker("pod-a", processor);
        UUID other = UUID.randomUUID();
        List<BrokerMessage> second = new ArrayList<>();
        for (int seq = 0; seq < 4; seq++)
        {
            second.add(StageTestSupport.record(other, seq));
        }
        second.add(StageTestSupport.total(other, 4));
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try
        {
            Future<BatchHandler.Outcome> first =
                    pool.submit(() -> worker.handle(batch(4)));
            assertThat(committing.await(10, TimeUnit.SECONDS)).isTrue();
            Future<BatchHandler.Outcome> next =
                    pool.submit(() -> worker.handle(second));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (processor.processed.get() < 8
                    && System.nanoTime() < until)
            {
                Thread.sleep(10);
            }
            // The second batch's records are processed with the first's
            // commit still waiting.
            assertThat(processor.processed).hasValue(8);
            assertThat(first.isDone()).isFalse();
            release.countDown();
            assertThat(first.get(10, TimeUnit.SECONDS))
                    .isEqualTo(BatchHandler.Outcome.DONE);
            assertThat(next.get(10, TimeUnit.SECONDS))
                    .isEqualTo(BatchHandler.Outcome.DONE);
        }
        finally
        {
            release.countDown();
            pool.shutdownNow();
        }
        assertThat(mostInCommit).hasValue(1);
        assertThat(committed).hasSize(8).doesNotHaveDuplicates();
        assertThat(sentRecords()).containsExactlyInAnyOrderElementsOf(
                committed);
        assertThat(sentItems()).extracting(ItemConverted::itemId)
                .containsExactlyInAnyOrder(item, other);
    }

    /**
     * A batch gives each item it touches one root span in the item's own
     * trace, however many records the item has, with one span beneath it
     * for each step; the attributes are counts and codes only.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void tracesEachItemOfABatchInItsOwnTrace() throws InterruptedException
    {
        UUID other = UUID.randomUUID();
        List<BrokerMessage> batch = new ArrayList<>(batch(4));
        batch.add(StageTestSupport.record(other, 0));
        assertThat(worker("pod-a", processor()).handle(batch))
                .isEqualTo(BatchHandler.Outcome.DONE);

        List<SpanData> trace = trace(item);
        assertThat(trace).extracting(SpanData::getName)
                .containsExactlyInAnyOrder("record.process",
                        "storage.commit", "publish.batch",
                        "convert.item");
        SpanData root = trace.getLast();
        assertThat(root.getParentSpanContext().isValid()).isFalse();
        assertThat(attributes(root)).isEqualTo(Map.of(
                "sdh.item_id", item.toString(), "sdh.stage", "convert",
                "sdh.count", 4L, "sdh.failed_count", 0L,
                "sdh.result", "COMPLETED"));
        assertThat(trace.subList(0, 3)).allSatisfy(step ->
        {
            assertThat(step.getParentSpanId()).isEqualTo(root.getSpanId());
            assertThat(attributes(step))
                    .isEqualTo(Map.of("sdh.stage", "convert"));
            assertThat(step.getStartEpochNanos())
                    .isBetween(root.getStartEpochNanos(),
                            step.getEndEpochNanos());
            assertThat(step.getEndEpochNanos())
                    .isLessThanOrEqualTo(root.getEndEpochNanos());
        });
        assertThat(attributes(trace(other).getLast()))
                .containsEntry("sdh.count", 1L)
                .containsEntry("sdh.result", "INCOMPLETE");
    }

    /**
     * An item with a failed record has its error's code; a batch that
     * fails marks its items' spans, with the exception's class and never
     * its message, and the batch tried again joins the same trace.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void tracesFailuresByCodeAndClassOnly() throws InterruptedException
    {
        StageTestSupport.TestProcessor processor = processor();
        processor.failures.set(1);
        StageWorker<String> worker = worker("pod-a", processor);
        assertThat(worker.handle(batch(5)))
                .isEqualTo(BatchHandler.Outcome.RETRY);
        SpanData abandoned = trace(item).getLast();
        assertThat(abandoned.getStatus().getStatusCode())
                .isEqualTo(StatusCode.ERROR);
        assertThat(attributes(abandoned))
                .containsEntry("sdh.result", "abandoned")
                .containsEntry("sdh.reason", "ExecutionException");

        assertThat(worker.handle(batch(5)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        SpanData root = trace(item).getLast();
        assertThat(root.getSpanId()).isNotEqualTo(abandoned.getSpanId());
        assertThat(root.getStatus().getStatusCode())
                .isEqualTo(StatusCode.ERROR);
        assertThat(attributes(root)).containsEntry("sdh.count", 5L)
                .containsEntry("sdh.failed_count", 1L)
                .containsEntry("sdh.error_code", "TEST_FAILED")
                .containsEntry("sdh.result", "INCOMPLETE");
        assertThat(audit.spans().toString())
                .doesNotContain("A dependency is down");
    }

    /**
     * The spans of an item's trace.
     *
     * @param itemId the item
     * @return the spans, in the order they ended
     */
    private List<SpanData> trace(UUID itemId)
    {
        return audit.spans().stream().filter(span -> span.getTraceId()
                .equals(itemId.toString().replace("-", ""))).toList();
    }

    /**
     * A span's attributes.
     *
     * @param span the span
     * @return the values, by key
     */
    private static Map<String, Object> attributes(SpanData span)
    {
        Map<String, Object> values = new HashMap<>();
        span.getAttributes().forEach(
                (key, value) -> values.put(key.getKey(), value));
        return values;
    }

    /**
     * A processor that fails holds the batch back to be tried again, and
     * the retry completes it.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void triesAgainWhenTheProcessorFails() throws InterruptedException
    {
        StageTestSupport.TestProcessor processor = processor();
        processor.failures.set(1);
        StageWorker<String> worker = worker("pod-a", processor);
        assertThat(worker.handle(batch(3)))
                .isEqualTo(BatchHandler.Outcome.RETRY);
        assertThat(committed).isEmpty();
        assertThat(audit.names()).containsExactly("stage.batch_failed");
        assertThat(audit.attributes("stage.batch_failed"))
                .containsEntry("sdh.reason", "ExecutionException")
                .containsEntry("sdh.causes",
                        "ExecutionException,IllegalStateException")
                .hasEntrySatisfying("sdh.thrown_at", where -> assertThat(
                        (String) where).startsWith(
                                StageTestSupport.TestProcessor.class.getName()
                                        + ".process:"))
                .doesNotContainValue("A dependency is down");
        assertThat(worker.handle(batch(3)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(committed).hasSize(3);
    }

    /**
     * A batch that fails releases its claims at once, though its worker
     * runs on: another worker its messages come to takes them over, as
     * second attempts, rather than waiting on claims the first would
     * otherwise renew for as long as it ran (docs/PERFORMANCE.md §10, run
     * 49). The first worker renews no claim once no batch has it.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void releasesAFailedBatchsClaimsAtOnce() throws InterruptedException
    {
        StageTestSupport.TestProcessor failing = processor();
        failing.failures.set(1);
        StageWorker<String> first = worker("pod-a", failing);
        assertThat(first.handle(batch(3)))
                .isEqualTo(BatchHandler.Outcome.RETRY);
        assertThat(audit.names()).contains("stage.batch_failed");
        StageTestSupport.TestProcessor processor = processor();
        long start = System.nanoTime();
        assertThat(worker("pod-b", processor).handle(batch(3)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(Duration.ofNanos(System.nanoTime() - start))
                .isLessThan(Duration.ofSeconds(10));
        assertThat(committed).hasSize(3);
        assertThat(processor.attempts.values()).containsOnly(2);
    }

    /**
     * A worker closed with records claimed but not stored releases them:
     * another worker takes them over at once, as second attempts, rather
     * than after the claims' 30 seconds.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void releasesItsClaimsWhenClosed() throws InterruptedException
    {
        StageTestSupport.TestProcessor failing = processor();
        failing.failures.set(1);
        StageWorker<String> stopping = worker("pod-a", failing);
        assertThat(stopping.handle(batch(3)))
                .isEqualTo(BatchHandler.Outcome.RETRY);
        stopping.close();
        StageTestSupport.TestProcessor processor = processor();
        long start = System.nanoTime();
        assertThat(worker("pod-b", processor).handle(batch(3)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(Duration.ofNanos(System.nanoTime() - start))
                .isLessThan(Duration.ofSeconds(10));
        assertThat(committed).hasSize(3);
        assertThat(processor.attempts.values()).containsOnly(2);
    }

    /**
     * A worker stopped mid-batch, as a pod scaled in or drained (run 54),
     * hands its claims back with their attempt taken back, whether its
     * close or the failed batch releases them first: the next worker takes
     * them over as first attempts, so pods stopped under a record never get
     * it stored unprocessed.
     *
     * @throws Exception if a worker fails
     */
    @Test
    void aBatchFailedByStoppingCountsNoAttempt() throws Exception
    {
        CountDownLatch processing = new CountDownLatch(1);
        StageTestSupport.TestProcessor blocking =
                new StageTestSupport.TestProcessor(1, committed)
                {
                    @Override
                    public StageOutput<String> process(
                            ConnectorMessage message, int attempt)
                    {
                        processing.countDown();
                        try
                        {
                            Thread.sleep(TimeUnit.SECONDS.toMillis(30));
                        }
                        catch (InterruptedException interrupted)
                        {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(interrupted);
                        }
                        return super.process(message, attempt);
                    }
                };
        StageWorker<String> stopping = worker("pod-a", blocking);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try
        {
            Future<BatchHandler.Outcome> batch =
                    pool.submit(() -> stopping.handle(batch(3)));
            assertThat(processing.await(10, TimeUnit.SECONDS)).isTrue();
            stopping.close();
            assertThat(batch.get(10, TimeUnit.SECONDS))
                    .isEqualTo(BatchHandler.Outcome.RETRY);
        }
        finally
        {
            pool.shutdownNow();
        }
        assertThat(audit.names()).contains("stage.batch_failed");
        StageTestSupport.TestProcessor processor = processor();
        assertThat(worker("pod-b", processor).handle(batch(3)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(committed).hasSize(3);
        assertThat(processor.attempts.values()).containsOnly(1);
    }

    /**
     * A batch failed by its pod stopping, though its worker isn't closed
     * yet, takes its attempt back too: at SIGTERM the commit pool can stop
     * first, and its batches fail with the work rejected (run 55). The next
     * worker takes the records over as first attempts.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void aBatchFailedByItsPodStoppingCountsNoAttempt()
            throws InterruptedException
    {
        StageTestSupport.TestProcessor rejecting =
                new StageTestSupport.TestProcessor(1, committed)
                {
                    @Override
                    public StageOutput<String> process(
                            ConnectorMessage message, int attempt)
                    {
                        throw new RejectedExecutionException("stopping");
                    }
                };
        assertThat(worker("pod-a", rejecting).handle(batch(3)))
                .isEqualTo(BatchHandler.Outcome.RETRY);
        assertThat(audit.names()).contains("stage.batch_failed");
        StageTestSupport.TestProcessor processor = processor();
        assertThat(worker("pod-b", processor).handle(batch(3)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(committed).hasSize(3);
        assertThat(processor.attempts.values()).containsOnly(1);
    }

    /**
     * Once the item-complete message is sent, the processor's step gets the
     * message that gave the total; if the step fails, the batch is tried
     * again and the item isn't marked complete until it succeeds.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void runsTheItemCompletedStepWithTheTotal() throws InterruptedException
    {
        StageTestSupport.TestProcessor processor = processor();
        processor.completedFailures.set(1);
        StageWorker<String> worker = worker("pod-a", processor);
        assertThat(worker.handle(batch(2)))
                .isEqualTo(BatchHandler.Outcome.RETRY);
        assertThat(processor.completed).isEmpty();
        assertThat(sentItems()).hasSize(1);

        assertThat(worker.handle(batch(2)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(processor.completed).singleElement().satisfies(done ->
        {
            assertThat(done.done()).isEqualTo(2);
            assertThat(done.total()).isInstanceOfSatisfying(
                    ItemConverted.class, total ->
                    {
                        assertThat(total.itemId()).isEqualTo(item);
                        assertThat(total.recordCount()).isEqualTo(2);
                    });
        });
        assertThat(sentItems()).hasSize(2);
        assertThat(worker.handle(batch(2)))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(processor.completed).hasSize(1);
    }

    /**
     * An interrupted generation's end is an open total (STAGES.md
     * §15.8.6): its records are counted, but no item end is sent and the
     * processor's steps don't run. The newer generation's end completes
     * the item, and, the item never reported before, is its first report,
     * so the processor's step runs for it (§15.8.7).
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void takesAnInterruptedGenerationsEndAsAnOpenTotal()
            throws InterruptedException
    {
        StageTestSupport.TestProcessor processor = processor();
        StageWorker<String> worker = worker("pod-a", processor);
        List<BrokerMessage> first = new ArrayList<>(List.of(
                StageTestSupport.record(item, 0),
                StageTestSupport.record(item, 1)));
        first.add(StageTestSupport.received(splitEnd(2, 1, true)));

        assertThat(worker.handle(first))
                .isEqualTo(BatchHandler.Outcome.DONE);

        assertThat(sentItems()).isEmpty();
        assertThat(sentProgress()).isEmpty();
        assertThat(processor.completed).isEmpty();
        assertThat(processor.progressed).isEmpty();
        assertThat(audit.attributes("item.progress"))
                .containsEntry("sdh.result", "INTERRUPTED");

        Lineage second = Lineage.of(2, List.of());
        List<BrokerMessage> next = new ArrayList<>();
        for (int seq = 0; seq < 3; seq++)
        {
            next.add(StageTestSupport.received(new RecordStored("rec-" + item
                    + "-" + seq, item, seq, seq * 10L, 10, "csv",
                    "application/json", "csv-row/2", 10, 1,
                    StageTestSupport.REF, null, null, null, second, false)));
        }
        next.add(StageTestSupport.received(splitEnd(3, 2, false)));

        assertThat(worker.handle(next)).isEqualTo(BatchHandler.Outcome.DONE);

        assertThat(sentItems()).singleElement().satisfies(done ->
                assertThat(done.recordCount()).isEqualTo(3));
        assertThat(processor.completed).singleElement().satisfies(done ->
                assertThat(done.generation()).isEqualTo(2));
    }

    /**
     * The split stage's end of a generation of this test's item.
     *
     * @param records     how many records it cut
     * @param generation  the generation
     * @param interrupted whether a newer one stopped it
     * @return the message
     */
    ConnectorMessage.ItemSplit splitEnd(long records, int generation,
            boolean interrupted)
    {
        return new ConnectorMessage.ItemSplit(item, "claims", records, 0, 99,
                "digest", null, null, null, Instant.EPOCH, Instant.EPOCH,
                List.of(), 1, generation, interrupted);
    }

    /**
     * A message that can't be trusted is dropped, one of another type is
     * acknowledged unprocessed, one of a later major version holds the
     * batch back, and one of an earlier major version is rejected and
     * acknowledged.
     *
     * @throws InterruptedException if interrupted
     */
    @Test
    void dropsUntrustedMessagesAndWaitsForAnUpgrade()
            throws InterruptedException
    {
        StageWorker<String> worker = worker("pod-a", processor());
        BrokerMessage forged = new BrokerMessage(
                "not.a.message".getBytes(US_ASCII), "x", Map.of());
        BrokerMessage other = StageTestSupport.received(new ItemLanded(item,
                "claims", "file", 1, "digest", Instant.EPOCH,
                StageTestSupport.REF));
        assertThat(worker.handle(List.of(forged, other,
                StageTestSupport.record(item, 0))))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(committed).hasSize(1);
        assertThat(audit.names()).containsExactly("stage.message_rejected",
                "stage.message_unwanted");

        Map<String, Object> later = PayloadCodec.toJson(
                (ConnectorMessage) new ItemConverted(item, "convert", 1, 0,
                        Instant.EPOCH));
        later.put("v", (ContractVersion.MAJOR + 1) + ".0");
        BrokerMessage newer = new BrokerMessage(
                StageTestSupport.upstreamSealer().seal(later), "y",
                Map.of());
        assertThat(worker.handle(List.of(newer)))
                .isEqualTo(BatchHandler.Outcome.RETRY);
        assertThat(audit.names()).endsWith("stage.unreadable_version");

        // An earlier major version, which no upgrade reads, is rejected,
        // so the records behind it go on.
        Map<String, Object> earlier = PayloadCodec.toJson(
                (ConnectorMessage) new ItemConverted(item, "convert", 1, 0,
                        Instant.EPOCH));
        earlier.put("v", (ContractVersion.MAJOR - 1) + ".4");
        BrokerMessage older = new BrokerMessage(
                StageTestSupport.upstreamSealer().seal(earlier), "z",
                Map.of());
        assertThat(worker.handle(List.of(older,
                StageTestSupport.record(item, 1))))
                .isEqualTo(BatchHandler.Outcome.DONE);
        assertThat(committed).hasSize(2);
        assertThat(audit.names()).endsWith("stage.message_rejected");
    }
}
