/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.file.config;

import com.sdh.healthcare.connector.core.landing.LandingTables;
import com.sdh.healthcare.connector.core.maintenance.MaintenanceSettings;
import com.sdh.healthcare.connector.runtime.config.CommonSettings.Compaction;
import com.sdh.healthcare.connector.runtime.config.CommonSettings.Crypto;
import com.sdh.healthcare.connector.runtime.config.CommonSettings.Lease;
import com.sdh.healthcare.connector.runtime.config.CommonSettings.Orphans;
import com.sdh.healthcare.connector.runtime.config.CommonSettings.Queue;
import com.sdh.healthcare.connector.runtime.config.CommonSettings.Replaced;
import com.sdh.healthcare.connector.runtime.config.CommonSettings.Results;
import com.sdh.healthcare.connector.runtime.config.CommonSettings.RetentionBounds;
import com.sdh.healthcare.connector.runtime.config.CommonSettings.Retry;
import com.sdh.healthcare.connector.runtime.config.CommonSettings.Telemetry;
import com.sdh.healthcare.connector.runtime.config.ConnectorSettings;
import com.sdh.healthcare.connector.runtime.maintenance.MaintenanceScheduler;
import com.sdh.healthcare.connector.stage.StageProperties;
import java.time.Duration;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.util.unit.DataSize;

/**
 * Every {@code sdh.*} setting of the split stage (design §14, STAGES.md
 * §8). The settings
 * both applications share are in
 * {@link com.sdh.healthcare.connector.runtime.config.CommonSettings}.
 * Secrets (passwords, passphrases) normally come from environment
 * variables, such as {@code SDH_CRYPTO_KEYSTORE_PASSWORD}, or a Spring
 * {@code configtree:} mount.
 *
 * @param connectorId    the stage's ID, recorded in messages and naming
 *                       its leases
 * @param landing        the intake it splits, and where its items are
 * @param split          how items are split
 * @param storage        the stage's catalog and namespace
 * @param lease          the lease database and timings, for the item and
 *                       duties leases
 * @param crypto         the keys and who holds them
 * @param stage          the broker {@code item.landed} messages come from,
 *                       where record messages go, and the Postgres schema
 *                       of the items' checkpoints
 * @param retry          how transient failures are retried
 * @param maintenance    table maintenance
 * @param telemetry      the telemetry export
 * @param encryptWorkers hash, encrypt and seal threads; 0 for one per CPU
 *                       core
 * @param results        the producer's results: only the recipient, the
 *                       producer's public key, is read here, for the
 *                       producer's failure report (STAGES.md §15.9, 4e);
 *                       the record stage sends results
 * @author Jonas Barnett
 * @since 0.1.0
 */
@ConfigurationProperties("sdh")
public record ConnectorProperties(
        @DefaultValue("file-connector") String connectorId,
        @DefaultValue Landing landing,
        @DefaultValue Split split,
        @DefaultValue Storage storage,
        @DefaultValue Lease lease,
        @DefaultValue Crypto crypto,
        @DefaultValue StageProperties stage,
        @DefaultValue Retry retry,
        @DefaultValue Maintenance maintenance,
        @DefaultValue Telemetry telemetry,
        @DefaultValue("0") int encryptWorkers,
        @DefaultValue Results results)
        implements ConnectorSettings
{

    /**
     * Where record messages go: the stage's output.
     *
     * @return the output queue; null if it isn't set
     */
    @Override
    public Queue queue()
    {
        return stage.output();
    }

    /**
     * The intake this stage serves (design §5.3.6).
     *
     * @param intake    its name; {@code item.landed} messages for any other
     *                  intake are refused
     * @param storage   where the landed items are
     * @param reconcile how the stage finds landed items whose messages were
     *                  lost
     */
    public record Landing(String intake,
            @DefaultValue LandingStorage storage,
            @DefaultValue Reconcile reconcile)
    {
    }

    /**
     * Finding landed items whose {@code item.landed} messages were lost
     * (docs/DEPLOYMENT.md).
     *
     * @param enabled  whether to look; on unless turned off
     * @param grace    how long an item may wait for its message before it
     *                 is added without it
     * @param interval how often to look, after the first time at startup
     */
    public record Reconcile(@DefaultValue("true") boolean enabled,
            @DefaultValue("10m") Duration grace,
            @DefaultValue("15m") Duration interval)
    {
    }

    /**
     * The landing catalog, read-only to the stage.
     *
     * @param catalog     Iceberg catalog properties; unset to use
     *                    {@code sdh.storage.catalog}
     * @param catalogName the catalog's name; {@code item.landed} messages
     *                    naming another are refused
     * @param namespace   the landing namespace
     */
    public record LandingStorage(Map<String, String> catalog,
            @DefaultValue("sdh") String catalogName,
            @DefaultValue(LandingTables.DEFAULT_NAMESPACE) String namespace)
    {
    }

    /**
     * How items are split. Records are converted by the convert stage.
     *
     * @param format      the format, such as {@code csv}
     * @param boundary    a boundary override, where the format has one
     * @param options     format options as in design §6.2, such as
     *                    {@code csv.header} or {@code namespace}
     * @param limits      size limits; null values keep the format's
     * @param concurrency the most items of one input batch split at once
     *                    (docs/PERFORMANCE.md §3.4); the batch should be
     *                    as large
     * @param consumers   how many input batches a pod handles at once, each
     *                    on a Kafka consumer of its own, so that one slow
     *                    item holds back only its own batch; so a pod splits
     *                    up to {@code concurrency × consumers} items at
     *                    once. Above 1 on Kafka only, whose topic needs a
     *                    partition per consumer of every pod
     * @param commit      how the records' files are committed
     * @param registryBatch the most items whose registry statements of one
     *                    kind (a lease, a checkpoint write, a read) a pod
     *                    gathers into one statement, when they are asked
     *                    for at the same time (STAGES.md §18.3, part B);
     *                    1 runs each alone
     */
    public record Split(String format, String boundary,
            Map<String, String> options, @DefaultValue Limits limits,
            @DefaultValue("4") int concurrency,
            @DefaultValue("1") int consumers,
            @DefaultValue SplitCommit commit,
            @DefaultValue("64") int registryBatch)
    {

        /**
         * Checks the counts.
         *
         * @param format      the format
         * @param boundary    a boundary override
         * @param options     format options
         * @param limits      size limits
         * @param concurrency items of one batch split at once
         * @param consumers   batches handled at once
         * @param commit      how files are committed
         * @param registryBatch items' statements gathered into one
         * @throws IllegalArgumentException if a count is under 1
         */
        public Split
        {
            commit = commit == null
                    ? new SplitCommit(true, Duration.ZERO, 1) : commit;
            if (concurrency < 1 || consumers < 1)
            {
                throw new IllegalArgumentException("sdh.split.concurrency"
                        + " and sdh.split.consumers must be at least 1");
            }
            if (registryBatch < 1)
            {
                throw new IllegalArgumentException(
                        "sdh.split.registry-batch must be at least 1");
            }
        }

        /**
         * The most items a pod splits at once.
         *
         * @return {@code concurrency × consumers}
         */
        public int itemsAtOnce()
        {
            return Math.multiplyExact(concurrency, consumers);
        }
    }

    /**
     * How split's pods commit the records' files to {@code split_records}
     * (docs/PERFORMANCE.md §3.7).
     *
     * @param shared   whether every pod's files are committed together, a
     *                 pod at a time taking all that wait, through the stage
     *                 database; if not, each pod commits its own, and the
     *                 pods' commits conflict
     * @param interval the least time between two of the table's commits,
     *                 so that fewer snapshots are kept; zero for none
     * @param groupsAtOnce how many of a pod's groups may wait for a turn at
     *                 once, when shared: with one, a pod's next group waits
     *                 behind its last; with more, beside it, and a turn
     *                 commits them together (docs/PERFORMANCE.md §10,
     *                 2026-11-18)
     */
    public record SplitCommit(@DefaultValue("true") boolean shared,
            @DefaultValue("0s") Duration interval,
            @DefaultValue("1") int groupsAtOnce)
    {

        /**
         * Checks the interval and the count.
         *
         * @param shared       whether the pods commit together
         * @param interval     the least time between commits
         * @param groupsAtOnce a pod's groups waiting at once
         * @throws IllegalArgumentException if the interval is negative, the
         *                                  count under 1, or over 1 when
         *                                  not shared
         */
        public SplitCommit
        {
            interval = interval == null ? Duration.ZERO : interval;
            if (interval.isNegative())
            {
                throw new IllegalArgumentException(
                        "sdh.split.commit.interval can't be negative");
            }
            if (groupsAtOnce < 1)
            {
                throw new IllegalArgumentException(
                        "sdh.split.commit.groups-at-once must be at least 1");
            }
            if (groupsAtOnce > 1 && !shared)
            {
                // A pod's own commits would conflict with each other.
                throw new IllegalArgumentException(
                        "sdh.split.commit.groups-at-once over 1 needs"
                                + " sdh.split.commit.shared");
            }
        }
    }

    /**
     * Size limits (design §6.3). Null values keep the format's defaults.
     *
     * @param maxItemBytes      the largest item
     * @param maxRecordBytes    the largest record
     * @param maxRecordsPerItem the most records in one item
     */
    public record Limits(DataSize maxItemBytes, DataSize maxRecordBytes,
            Long maxRecordsPerItem)
    {
    }

    /**
     * The stage's catalog.
     *
     * @param catalog     Iceberg catalog properties, passed through as they
     *                    are: {@code type}, {@code uri}, {@code warehouse},
     *                    {@code io-impl}, and so on
     * @param catalogName the catalog's name, also put in messages
     * @param namespace   the stage's namespace, holding
     *                    {@code split_records}
     * @param commit      when a batch of records is committed
     */
    public record Storage(Map<String, String> catalog,
            @DefaultValue("sdh") String catalogName,
            @DefaultValue("sdh_ingest") String namespace,
            @DefaultValue Commit commit)
    {
    }

    /**
     * When a batch of records is committed: at whichever limit comes
     * first.
     *
     * @param maxRecords  the most records in a batch
     * @param maxBytes    the most bytes in a batch
     * @param maxInterval the longest a batch stays open
     */
    public record Commit(@DefaultValue("10000") int maxRecords,
            @DefaultValue("512MB") DataSize maxBytes,
            @DefaultValue("30s") Duration maxInterval)
    {
    }

    /**
     * Table maintenance (design §8.4), run by the pod that holds the
     * duties lease.
     *
     * @param enabled           whether it runs
     * @param interval          how often it runs
     * @param snapshotRetention how long old snapshots are kept, checked
     *                          every {@code manifests} (DESIGN.md (hk))
     * @param minSnapshots      the fewest snapshots kept; retention and
     *                          this keep whichever is more
     * @param manifests         how often small manifests are rewritten
     *                          between runs (docs/PERFORMANCE.md §3.3)
     * @param compaction        compaction of small files
     * @param orphans           removal of unreferenced files
     * @param replaced          how long the files compaction replaced are
     *                          held for the stage after (DESIGN.md (hk))
     * @param retention         how long rows are kept
     * @param retentionBounds   the bounds the control API may set the
     *                          retention within
     * @param purgesFrom        the landing node's schema, whose purges, the
     *                          pipeline's, this stage carries out too; unset
     *                          for none (HIPAA.md P4)
     */
    public record Maintenance(@DefaultValue("true") boolean enabled,
            @DefaultValue("1h") Duration interval,
            @DefaultValue("1h") Duration snapshotRetention,
            @DefaultValue("100") int minSnapshots,
            @DefaultValue("5m") Duration manifests,
            @DefaultValue Compaction compaction,
            @DefaultValue Orphans orphans,
            @DefaultValue Replaced replaced,
            @DefaultValue Retention retention,
            @DefaultValue RetentionBounds retentionBounds,
            String purgesFrom)
    {

        /**
         * What each run does.
         *
         * @return the settings
         */
        public MaintenanceSettings toSettings()
        {
            return MaintenanceScheduler.settings(snapshotRetention,
                    minSnapshots, compaction, orphans);
        }

        /**
         * When it runs.
         *
         * @return the schedule
         */
        public MaintenanceScheduler.Schedule toSchedule()
        {
            return new MaintenanceScheduler.Schedule(enabled, interval,
                    orphans.enabled(), orphans.interval(), manifests);
        }
    }

    /**
     * How long to keep each table's rows, in whole days; unset keeps them
     * forever (the default).
     *
     * @param records the {@code split_records} table
     */
    public record Retention(Duration records)
    {
    }
}
