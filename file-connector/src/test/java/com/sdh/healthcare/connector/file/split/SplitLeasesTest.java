/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.file.split;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.core.checkpoint.CheckpointTamperedException;
import com.sdh.healthcare.connector.core.checkpoint.JdbcLeaseStore;
import com.sdh.healthcare.connector.core.checkpoint.LeaseHeldException;
import com.sdh.healthcare.connector.core.checkpoint.LeaseKeeper;
import com.sdh.healthcare.connector.core.checkpoint.LeaseLostException;
import com.sdh.healthcare.connector.core.maintenance.MaintenanceSettings;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.runtime.maintenance.MaintenanceScheduler;
import com.sdh.healthcare.connector.stage.StageDuties;
import com.sdh.healthcare.connector.stage.StageProperties;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for the split stage's leases, on a real Postgres: one pod per item
 * ({@link ItemSplitter}) and one pod for the duties ({@link StageDuties}).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class SplitLeasesTest
{

    /** Short timings, so a test doesn't wait long for a lease. */
    static final LeaseKeeper.Settings TIMINGS = new LeaseKeeper.Settings(
            Duration.ofSeconds(3), Duration.ofMillis(500),
            Duration.ofMillis(500));

    /** The lease database. */
    static EmbeddedPostgres postgres;

    /** The test's lease store, in a table of its own. */
    JdbcLeaseStore leases;

    /** The duties started, by pod. */
    final List<String> started = new CopyOnWriteArrayList<>();

    /** Fatal exits asked for. */
    final List<String> fatal = new CopyOnWriteArrayList<>();

    /** Creates the tests; JUnit runs each test on a new instance. */
    SplitLeasesTest()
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
    static void stop() throws Exception
    {
        postgres.close();
    }

    /** Gives each test its own lease table. */
    @BeforeEach
    void table()
    {
        leases = new JdbcLeaseStore(postgres.getPostgresDatabase(),
                "lease_" + UUID.randomUUID().toString().replace('-', '_'),
                Duration.ofSeconds(10));
        leases.createTableIfMissing();
    }

    /**
     * An item whose lease another pod holds isn't split here: the caller
     * is told to try again later.
     *
     * @throws Exception if the lease can't be taken
     */
    @Test
    void leavesAnItemAnotherPodHolds() throws Exception
    {
        UUID item = UUID.randomUUID();
        ItemSplitter splitter = new ItemSplitter(null, null, null, leases,
                "test", TIMINGS);
        try (LeaseKeeper other = LeaseKeeper.tryAcquire(leases,
                "split/test/" + item, "pod-b", TIMINGS, lost -> { }))
        {
            assertThatThrownBy(() -> splitter.split(item, "digest"))
                    .isInstanceOf(LeaseHeldException.class);
        }
    }

    /**
     * One pod does the duties; when it stops, another takes them over,
     * and nothing stops the process.
     *
     * @throws Exception if interrupted
     */
    @Test
    void oneDutiesPodAtATimeWithTakeOver() throws Exception
    {
        StageDuties first = duties("pod-a");
        StageDuties second = duties("pod-b");
        first.start();
        awaitStarted(1);
        second.start();
        Thread.sleep(1000);
        assertThat(started).containsExactly("pod-a");

        first.close();
        awaitStarted(2);
        assertThat(started).containsExactly("pod-a", "pod-b");
        second.close();
        assertThat(fatal).isEmpty();
    }

    /**
     * A fallback pod leaves the duties to the duties pod: a restart of it,
     * quicker than the fallback's wait, doesn't move them; once it has
     * been gone that long, the fallback takes them.
     *
     * @throws Exception if interrupted
     */
    @Test
    void aFallbackWaitsForTheDutiesPod() throws Exception
    {
        StageDuties pod = duties("duties-a");
        StageDuties fallback = duties("worker").placed(
                new StageProperties.Duties(false, Duration.ofSeconds(3),
                        Duration.ofMinutes(30)));
        pod.start();
        awaitStarted(1);
        fallback.start();
        pod.close();
        Thread.sleep(500);
        StageDuties again = duties("duties-b");
        again.start();
        awaitStarted(2);
        Thread.sleep(4000);
        assertThat(started).containsExactly("duties-a", "duties-b");

        long gone = System.nanoTime();
        again.close();
        awaitStarted(3);
        assertThat(started).containsExactly("duties-a", "duties-b", "worker");
        assertThat(Duration.ofNanos(System.nanoTime() - gone))
                .isGreaterThanOrEqualTo(Duration.ofSeconds(3));
        fallback.close();
        assertThat(fatal).isEmpty();
    }

    /**
     * A fallback holder hands the duties back after a while, and the
     * duties pod, back by then, takes them; with no duties pod, the
     * fallback takes them again.
     *
     * @throws Exception if interrupted
     */
    @Test
    void aFallbackHandsTheDutiesBack() throws Exception
    {
        StageProperties.Duties after = new StageProperties.Duties(false,
                Duration.ofSeconds(1), Duration.ofSeconds(2));
        StageDuties fallback = duties("worker").placed(after);
        fallback.start();
        awaitStarted(1);
        awaitStarted(2);
        assertThat(started).containsExactly("worker", "worker");

        StageDuties pod = duties("duties");
        pod.start();
        awaitStarted(3);
        Thread.sleep(3000);
        assertThat(started).containsExactly("worker", "worker", "duties");
        pod.close();
        fallback.close();
        assertThat(fatal).isEmpty();
    }

    /** The duties pod can't also be a fallback; nor hand back at once. */
    @Test
    void refusesDutiesSettingsThatDontFit()
    {
        assertThatThrownBy(() -> new StageProperties.Duties(true,
                Duration.ofSeconds(1), Duration.ofMinutes(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StageProperties.Duties(false,
                Duration.ofSeconds(1), Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(new StageProperties.Duties(false, null, null))
                .isEqualTo(StageProperties.Duties.ANY);
    }

    /** Only errors that leave the stage unsafe stop the process. */
    @Test
    void stopsOnlyOnErrorsThatLeaveTheStageUnsafe()
    {
        assertThat(SplitHandler.fatalReason(new CheckpointTamperedException()))
                .hasValue("CHECKPOINT_TAMPERED");
        assertThat(SplitHandler.fatalReason(
                new CommitStateUnknownException(new RuntimeException())))
                .hasValue("COMMIT_STATE_UNKNOWN");
        assertThat(SplitHandler.fatalReason(new OutOfMemoryError()))
                .hasValue("OutOfMemoryError");
        assertThat(SplitHandler.fatalReason(new LeaseLostException(
                LeaseLostException.Reason.FENCED))).isEmpty();
        assertThat(SplitHandler.fatalReason(
                new IllegalStateException("database down"))).isEmpty();
    }

    /**
     * The sweep of expired claims runs at its own interval beside a slower
     * reconciler, which still runs at once and then at its own; a sweep
     * that fails doesn't stop either.
     *
     * @throws Exception if interrupted
     */
    @Test
    void sweepsAtItsOwnIntervalBesideTheReconciler() throws Exception
    {
        AtomicInteger reconciles = new AtomicInteger();
        AtomicInteger sweeps = new AtomicInteger();
        StageDuties duties = new StageDuties(leases, "split", "test",
                TIMINGS, reconciles::incrementAndGet, Duration.ofHours(1),
                () ->
                {
                    if (sweeps.incrementAndGet() == 2)
                    {
                        throw new IllegalStateException("database down");
                    }
                }, Duration.ofMillis(100), (committer, exit) ->
                {
                    started.add("pod-a");
                    return new MaintenanceScheduler(committer,
                            MaintenanceSettings.DEFAULT,
                            new MaintenanceScheduler.Schedule(false,
                                    Duration.ofHours(1), false,
                                    Duration.ofHours(1)),
                            List::of, new ReentrantLock(), exit,
                            Clock.systemUTC());
                }, fatal::add);
        duties.start();
        awaitStarted(1);
        Thread.sleep(1000);
        duties.close();
        assertThat(reconciles).hasValue(1);
        assertThat(sweeps.get()).isGreaterThanOrEqualTo(5);
        assertThat(fatal).isEmpty();
        assertThatThrownBy(() -> new StageDuties(leases, "split", "test",
                TIMINGS, null, Duration.ofHours(1), null, Duration.ZERO,
                null, fatal::add))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Each run of a duty that ends is counted, one that fails too; and
     * while the reconciler is stuck, nothing more is counted, which the
     * alert watches ({@code SdhDutiesStopped}).
     *
     * @throws Exception if interrupted
     */
    @Test
    void countsTheDutiesRunsUntilOneIsStuck() throws Exception
    {
        InMemoryMetricReader reader = InMemoryMetricReader.create();
        CountDownLatch stuck = new CountDownLatch(1);
        AtomicInteger reconciles = new AtomicInteger();
        AtomicInteger sweeps = new AtomicInteger();
        try (OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setMeterProvider(SdkMeterProvider.builder()
                        .registerMetricReader(reader).build()).build())
        {
            Telemetry.install(sdk);
            StageDuties duties = new StageDuties(leases, "split", "test",
                    TIMINGS, () ->
                    {
                        if (reconciles.incrementAndGet() == 2)
                        {
                            stuck.await();
                        }
                    }, Duration.ofMillis(300), () ->
                    {
                        if (sweeps.incrementAndGet() == 1)
                        {
                            throw new IllegalStateException("database down");
                        }
                    }, Duration.ofMillis(50), (committer, exit) ->
                            new MaintenanceScheduler(committer,
                                    MaintenanceSettings.DEFAULT,
                                    new MaintenanceScheduler.Schedule(false,
                                            Duration.ofHours(1), false,
                                            Duration.ofHours(1)),
                                    List::of, new ReentrantLock(), exit,
                                    Clock.systemUTC()), fatal::add);
            try (duties)
            {
                duties.start();
                long deadline = System.nanoTime()
                        + Duration.ofSeconds(15).toNanos();
                while (reconciles.get() < 2 && System.nanoTime() < deadline)
                {
                    Thread.sleep(20);
                }
                Map<String, Long> runs = runs(reader, null);
                assertThat(runs(reader, "failed"))
                        .containsEntry("claim_sweep", 1L)
                        .containsEntry("reconcile", 0L);
                assertThat(runs).containsEntry("reconcile", 1L)
                        .doesNotContainKey("maintenance")
                        .containsEntry("claim_sweep", (long) sweeps.get());
                Thread.sleep(500);
                assertThat(runs(reader, null)).isEqualTo(runs);
            }
        }
        finally
        {
            Telemetry.install(OpenTelemetry.noop());
        }
    }

    /**
     * The duties' runs counted.
     *
     * @param reader the metrics' reader
     * @param result the result to count; null for all
     * @return each duty's count
     */
    static Map<String, Long> runs(InMemoryMetricReader reader,
            String result)
    {
        Map<String, Long> runs = new HashMap<>();
        reader.collectAllMetrics().stream()
                .filter(metric -> metric.getName().equals("sdh.duties.runs"))
                .flatMap(metric -> metric.getLongSumData().getPoints()
                        .stream())
                .filter(point -> result == null || result.equals(
                        point.getAttributes().get(
                                AttributeKey.stringKey("sdh.result"))))
                .forEach(point -> runs.merge(point.getAttributes().get(
                        AttributeKey.stringKey("sdh.duty")),
                        point.getValue(), Long::sum));
        return runs;
    }

    /**
     * Duties for a pod that note when they start.
     *
     * @param pod the pod's name
     * @return the duties, not started
     */
    StageDuties duties(String pod)
    {
        return new StageDuties(leases, "split", "test", TIMINGS, null,
                Duration.ofMillis(100), (committer, exit) ->
                {
                    started.add(pod);
                    return new MaintenanceScheduler(committer,
                            MaintenanceSettings.DEFAULT,
                            new MaintenanceScheduler.Schedule(false,
                                    Duration.ofHours(1), false,
                                    Duration.ofHours(1)),
                            List::of, new ReentrantLock(), exit,
                            Clock.systemUTC());
                }, fatal::add);
    }

    /**
     * Waits until the duties have started a number of times.
     *
     * @param count how many
     * @throws InterruptedException if interrupted
     */
    void awaitStarted(int count) throws InterruptedException
    {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (started.size() < count && System.nanoTime() < deadline)
        {
            Thread.sleep(50);
        }
        assertThat(started).hasSize(count);
    }
}
