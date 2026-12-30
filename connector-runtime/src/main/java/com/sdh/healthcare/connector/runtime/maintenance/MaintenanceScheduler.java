/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.maintenance;

import com.sdh.healthcare.connector.contract.message.StageMessages;
import com.sdh.healthcare.connector.core.checkpoint.CheckpointTamperedException;
import com.sdh.healthcare.connector.core.checkpoint.LeaseLostException;
import com.sdh.healthcare.connector.core.checkpoint.TableCommitter;
import com.sdh.healthcare.connector.core.maintenance.JdbcReplacedFiles;
import com.sdh.healthcare.connector.core.maintenance.MaintenanceSettings;
import com.sdh.healthcare.connector.core.maintenance.ReplacedFiles;
import com.sdh.healthcare.connector.core.maintenance.TableMaintenance;
import com.sdh.healthcare.connector.core.telemetry.DutyResult;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.runtime.FatalExit;
import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import javax.sql.DataSource;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Runs table maintenance (design §8.4) on a connector's tables every
 * interval, between items: it only proceeds if it can take the writer lock
 * without waiting, so it never overlaps with the work that writes them.
 * Lease loss, an unknown commit outcome and a tampered checkpoint stop the
 * process; any other failure is logged and tried again next interval.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class MaintenanceScheduler implements AutoCloseable
{

    /** Its name in the counter of the stage's duties' runs. */
    private static final String DUTY = "maintenance";

    /** Logs runs and failures, with no PHI. */
    private static final Logger LOG =
            LoggerFactory.getLogger(MaintenanceScheduler.class);

    /**
     * When maintenance runs.
     *
     * @param enabled          whether it runs at all
     * @param interval         how often the full run (retention, compaction,
     *                         manifests, expiry, orphans)
     * @param orphans          whether orphan-file cleanup runs
     * @param orphanInterval   how often orphan-file cleanup runs, at most
     * @param manifestInterval how often small manifests are rewritten
     *                         between full runs (docs/PERFORMANCE.md §3.3);
     *                         no more often than the full run if not
     *                         shorter
     */
    public record Schedule(boolean enabled, Duration interval,
            boolean orphans, Duration orphanInterval,
            Duration manifestInterval)
    {

        /** How often manifests are rewritten unless set: five minutes. */
        public static final Duration MANIFEST_INTERVAL =
                Duration.ofMinutes(5);

        /**
         * Checks the schedule.
         *
         * @param enabled          whether it runs at all
         * @param interval         how often the full run
         * @param orphans          whether orphan-file cleanup runs
         * @param orphanInterval   how often orphan-file cleanup runs, at most
         * @param manifestInterval how often manifests are rewritten
         */
        public Schedule
        {
            Objects.requireNonNull(interval, "interval");
            Objects.requireNonNull(orphanInterval, "orphanInterval");
            Objects.requireNonNull(manifestInterval, "manifestInterval");
            if (interval.isNegative() || interval.isZero()
                    || manifestInterval.isNegative()
                    || manifestInterval.isZero())
            {
                throw new IllegalArgumentException(
                        "The maintenance intervals must be positive");
            }
        }

        /**
         * A schedule that rewrites manifests every
         * {@link #MANIFEST_INTERVAL}.
         *
         * @param enabled        whether it runs at all
         * @param interval       how often the full run
         * @param orphans        whether orphan-file cleanup runs
         * @param orphanInterval how often orphan-file cleanup runs, at most
         */
        public Schedule(boolean enabled, Duration interval, boolean orphans,
                Duration orphanInterval)
        {
            this(enabled, interval, orphans, orphanInterval,
                    MANIFEST_INTERVAL);
        }

        /**
         * How often the scheduler ticks: the shorter interval.
         *
         * @return the tick
         */
        Duration tick()
        {
            return manifestInterval.compareTo(interval) < 0
                    ? manifestInterval : interval;
        }
    }

    /**
     * One table to maintain.
     *
     * @param table      the table
     * @param timeColumn its partition source column, used for retention
     * @param retention  how long rows are kept; empty keeps them forever
     * @param keepFrom   moves the retention cutoff back where rows must be
     *                   kept (see {@link TableMaintenance#run(Table, String,
     *                   Optional, boolean, UnaryOperator)})
     * @param purge      removes rows the caller no longer keeps, such as
     *                   the chunks of items given up
     */
    public record Target(Table table, String timeColumn,
            Optional<Duration> retention, UnaryOperator<Instant> keepFrom,
            TableMaintenance.Purge purge)
    {

        /**
         * A table with no purge of its own.
         *
         * @param table      the table
         * @param timeColumn its partition source column
         * @param retention  how long rows are kept; empty keeps them forever
         * @param keepFrom   moves the retention cutoff back where rows must
         *                   be kept
         */
        public Target(Table table, String timeColumn,
                Optional<Duration> retention, UnaryOperator<Instant> keepFrom)
        {
            this(table, timeColumn, retention, keepFrom,
                    TableMaintenance.Purge.NONE);
        }

        /**
         * A table whose rows can be purged by day as they are.
         *
         * @param table      the table
         * @param timeColumn its partition source column
         * @param retention  how long rows are kept; empty keeps them forever
         * @return the target
         */
        public static Target of(Table table, String timeColumn,
                Optional<Duration> retention)
        {
            return new Target(table, timeColumn, retention,
                    UnaryOperator.identity());
        }
    }

    /**
     * Work asked for between scheduled runs, such as a re-key
     * (CONTROL-API-DESIGN.md §11): asked at every tick whether it is due,
     * and if so added as a purge to every table in a run at once.
     */
    public interface Pass
    {

        /** Asks for nothing. */
        Pass NONE = new Pass()
        {
            @Override
            public Optional<TableMaintenance.Purge> due()
            {
                return Optional.empty();
            }

            @Override
            public void ran(TableMaintenance.Purge purge,
                    List<TableMaintenance.Report> reports)
            {
            }

            @Override
            public void failed(TableMaintenance.Purge purge,
                    RuntimeException failure)
            {
            }
        };

        /**
         * The purge to add to every table this tick, if any is due.
         *
         * @return it; empty if nothing is
         */
        Optional<TableMaintenance.Purge> due();

        /**
         * Told once a run with the purge has run over every table.
         *
         * @param purge   the purge {@link #due} gave
         * @param reports what the run did, by table
         */
        void ran(TableMaintenance.Purge purge,
                List<TableMaintenance.Report> reports);

        /**
         * Told if a run with the purge failed; it is asked again at the
         * next tick.
         *
         * @param purge   the purge {@link #due} gave
         * @param failure why
         */
        void failed(TableMaintenance.Purge purge, RuntimeException failure);

        /**
         * Several passes, taking turns: each tick they are asked in order
         * from the one after the last that ran, and the first due runs, so
         * a long re-key doesn't hold a purge back until it ends.
         *
         * @param passes the passes
         * @return them as one
         */
        static Pass of(Pass... passes)
        {
            List<Pass> all = List.of(passes);
            Map<TableMaintenance.Purge, Pass> owners = Collections
                    .synchronizedMap(new IdentityHashMap<>());
            AtomicInteger next = new AtomicInteger();
            return new Pass()
            {
                @Override
                public Optional<TableMaintenance.Purge> due()
                {
                    int first = next.get();
                    for (int i = 0; i < all.size(); i++)
                    {
                        int at = (first + i) % all.size();
                        Pass pass = all.get(at);
                        Optional<TableMaintenance.Purge> due = pass.due();
                        if (due.isPresent())
                        {
                            owners.put(due.get(), pass);
                            next.set((at + 1) % all.size());
                            return due;
                        }
                    }
                    return Optional.empty();
                }

                @Override
                public void ran(TableMaintenance.Purge purge,
                        List<TableMaintenance.Report> reports)
                {
                    Pass owner = owners.remove(purge);
                    if (owner != null)
                    {
                        owner.ran(purge, reports);
                    }
                }

                @Override
                public void failed(TableMaintenance.Purge purge,
                        RuntimeException failure)
                {
                    Pass owner = owners.remove(purge);
                    if (owner != null)
                    {
                        owner.failed(purge, failure);
                    }
                }
            };
        }
    }

    /** Runs maintenance on one table. */
    private final TableMaintenance maintenance;

    /** When it runs. */
    private final Schedule schedule;

    /** The tables, asked for at each run. */
    private final Supplier<List<Target>> targets;

    /** Held by whatever writes the tables; taken only if free. */
    private final ReentrantLock writer;

    /** Stops the process on a fatal error. */
    private final FatalExit fatal;

    /** The time. */
    private final Clock clock;

    /** Work asked for between scheduled runs. */
    private final Pass pass;

    /** Runs the ticks; null until started, or if disabled. */
    private ScheduledExecutorService executor;

    /** When orphan cleanup last ran. */
    private Instant lastOrphanRun = Instant.EPOCH;

    /** When the full run last ran; null before the first. */
    private Instant lastFullRun;

    /**
     * Creates a scheduler; {@link #start} starts it.
     *
     * @param committer fences the commits with the lease
     * @param settings  what each run does
     * @param schedule  when it runs
     * @param targets   the tables, asked for at each run
     * @param writer    held by whatever writes the tables
     * @param fatal     stops the process on a fatal error
     * @param clock     the time
     * @throws IllegalArgumentException if orphan cleanup could delete files
     *                                  less than an hour old
     */
    public MaintenanceScheduler(TableCommitter committer,
            MaintenanceSettings settings, Schedule schedule,
            Supplier<List<Target>> targets, ReentrantLock writer,
            FatalExit fatal, Clock clock)
    {
        this(committer, settings, schedule, targets, writer, fatal, clock,
                Pass.NONE);
    }

    /**
     * Creates a scheduler with work asked for between its runs, such as a
     * re-key; {@link #start} starts it.
     *
     * @param committer fences the commits with the lease
     * @param settings  what each run does
     * @param schedule  when it runs
     * @param targets   the tables, asked for at each run
     * @param writer    held by whatever writes the tables
     * @param fatal     stops the process on a fatal error
     * @param clock     the time
     * @param pass      asked at every tick for work to run at once
     * @throws IllegalArgumentException if orphan cleanup could delete files
     *                                  less than an hour old
     */
    public MaintenanceScheduler(TableCommitter committer,
            MaintenanceSettings settings, Schedule schedule,
            Supplier<List<Target>> targets, ReentrantLock writer,
            FatalExit fatal, Clock clock, Pass pass)
    {
        this(committer, settings, schedule, targets, writer, fatal, clock,
                pass, ReplacedFiles.NONE);
    }

    /**
     * Creates a scheduler that holds the files compaction replaced for the
     * stage after (DESIGN.md (hk)); {@link #start} starts it.
     *
     * @param committer fences the commits with the lease
     * @param settings  what each run does
     * @param schedule  when it runs
     * @param targets   the tables, asked for at each run
     * @param writer    held by whatever writes the tables
     * @param fatal     stops the process on a fatal error
     * @param clock     the time
     * @param pass      asked at every tick for work to run at once
     * @param replaced  the replaced files held
     * @throws IllegalArgumentException if orphan cleanup could delete files
     *                                  less than an hour old
     */
    public MaintenanceScheduler(TableCommitter committer,
            MaintenanceSettings settings, Schedule schedule,
            Supplier<List<Target>> targets, ReentrantLock writer,
            FatalExit fatal, Clock clock, Pass pass, ReplacedFiles replaced)
    {
        if (settings.orphanMinAge().compareTo(Duration.ofHours(1)) < 0)
        {
            throw new IllegalArgumentException(
                    "sdh.maintenance.orphans.min-age must be at least 1 hour");
        }
        this.maintenance = new TableMaintenance(committer, settings, clock,
                replaced);
        this.schedule = schedule;
        this.targets = targets;
        this.writer = writer;
        this.fatal = fatal;
        this.clock = clock;
        this.pass = Objects.requireNonNull(pass, "pass");
    }

    /**
     * What each run does, from the settings both applications share.
     *
     * @param snapshotRetention how long old snapshots are kept
     * @param minSnapshots      the fewest snapshots kept
     * @param compaction        compaction of small files
     * @param orphans           removal of unreferenced files
     * @return the settings
     */
    public static MaintenanceSettings settings(Duration snapshotRetention,
            int minSnapshots, CommonSettings.Compaction compaction,
            CommonSettings.Orphans orphans)
    {
        return new MaintenanceSettings(snapshotRetention, minSnapshots,
                compaction.enabled(), compaction.smallFileFraction(),
                compaction.minInputFiles(),
                compaction.maxBytesPerRun().toBytes(), orphans.minAge());
    }

    /**
     * The store of a stage's replaced files (DESIGN.md (hk)), its tables
     * made: held until the stage after has taken up their records, if its
     * registry is named, or for the hold alone.
     *
     * @param dataSource   connections to the database
     * @param schema       this stage's registry schema
     * @param nextSchema   the stage after's registry schema; null or blank
     *                     where none is named
     * @param stageName    this stage's name
     * @param hold         how long the files are held
     * @param queryTimeout how long a statement may run
     * @return the store; none held without a schema
     */
    public static ReplacedFiles replacedFiles(DataSource dataSource,
            String schema, String nextSchema, String stageName,
            CommonSettings.Replaced hold, Duration queryTimeout)
    {
        if (dataSource == null || schema == null || schema.isBlank())
        {
            // No schema of the stage's own to note them in.
            return ReplacedFiles.NONE;
        }
        JdbcReplacedFiles.TakenUp next = nextSchema == null
                || nextSchema.isBlank()
                ? JdbcReplacedFiles.TakenUp.none()
                : StageMessages.after(stageName)
                        .map(after -> JdbcReplacedFiles.TakenUp.records(
                                nextSchema, after))
                        .orElse(JdbcReplacedFiles.TakenUp.none());
        return new JdbcReplacedFiles(dataSource, schema, next, hold.hold(),
                hold.maxHold(), queryTimeout).createTablesIfMissing();
    }

    /**
     * Checks a retention setting.
     *
     * @param name      the setting's name, for the message
     * @param retention the setting; null keeps rows forever
     * @param minimum   the shortest allowed
     * @return the setting
     * @throws IllegalArgumentException if it is shorter than the minimum
     */
    public static Optional<Duration> retention(String name,
            Duration retention, Duration minimum)
    {
        if (retention != null && retention.compareTo(minimum) < 0)
        {
            throw new IllegalArgumentException(name + " must be at least "
                    + minimum.toDays() + " day(s)");
        }
        return Optional.ofNullable(retention);
    }

    /** Starts the ticks, unless maintenance is disabled. */
    public void start()
    {
        if (!schedule.enabled())
        {
            LOG.info("maintenance.disabled");
            return;
        }
        executor = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().name("sdh-maintenance").daemon(true)
                        .factory());
        Telemetry.get().dutyAtZero(DUTY);
        long every = schedule.tick().toMillis();
        lastFullRun = clock.instant();
        executor.scheduleWithFixedDelay(this::tick, every, every,
                TimeUnit.MILLISECONDS);
    }

    /**
     * One tick, if the writer lock is free: the full run if its interval
     * has passed, otherwise only the manifests' rewrite.
     */
    private void tick()
    {
        if (!writer.tryLock())
        {
            LOG.info("maintenance.skipped reason=item_in_progress");
            Telemetry.get().dutyRan(DUTY, DutyResult.SKIPPED);
            return;
        }
        DutyResult result = DutyResult.FAILED;
        try
        {
            Instant now = clock.instant();
            Optional<TableMaintenance.Purge> asked = asked();
            // A tick a little early still counts: ticks are a fixed delay
            // apart, after runs of their own length.
            if (asked.isPresent())
            {
                try
                {
                    List<TableMaintenance.Report> reports =
                            runOnce(asked.get());
                    lastFullRun = now;
                    pass.ran(asked.get(), reports);
                }
                catch (RuntimeException failure)
                {
                    pass.failed(asked.get(), failure);
                    throw failure;
                }
            }
            else if (!now.plus(schedule.tick().dividedBy(2))
                    .isBefore(lastFullRun.plus(schedule.interval())))
            {
                runOnce();
                lastFullRun = now;
            }
            else
            {
                rewriteManifests();
                expireSnapshots();
            }
            result = DutyResult.OK;
        }
        catch (LeaseLostException | CommitStateUnknownException
                | CheckpointTamperedException failure)
        {
            String reason = failure instanceof LeaseLostException lost
                    ? "LEASE_LOST:" + lost.reason()
                    : failure.getClass().getSimpleName();
            LOG.error("maintenance.fatal reason={}", reason);
            fatal.exit(reason);
        }
        catch (RuntimeException failure)
        {
            LOG.warn("maintenance.failed error={}; retrying next interval",
                    failure.getClass().getSimpleName());
        }
        finally
        {
            writer.unlock();
            Telemetry.get().dutyRan(DUTY, result);
        }
    }

    /**
     * One maintenance pass over every table. The caller must hold the writer
     * lock, or know nothing is writing.
     *
     * @return what was done to each table, in order
     */
    public List<TableMaintenance.Report> runOnce()
    {
        return runOnce(TableMaintenance.Purge.NONE);
    }

    /**
     * Asks the pass for work due, taking a failure to answer as none.
     *
     * @return the purge to add this tick; empty for none
     */
    private Optional<TableMaintenance.Purge> asked()
    {
        try
        {
            return pass.due();
        }
        catch (RuntimeException failure)
        {
            LOG.warn("maintenance.pass_check_failed error={}",
                    failure.getClass().getSimpleName());
            return Optional.empty();
        }
    }

    /**
     * One maintenance pass over every table, with a purge added to each
     * table's own after it. The caller must hold the writer lock, or know
     * nothing is writing.
     *
     * @param extra the purge added to every table's
     * @return what was done to each table, in order
     */
    public List<TableMaintenance.Report> runOnce(TableMaintenance.Purge extra)
    {
        Instant now = clock.instant();
        boolean orphans = schedule.orphans()
                && !now.isBefore(lastOrphanRun.plus(schedule.orphanInterval()));
        List<TableMaintenance.Report> reports = new ArrayList<>();
        for (Target target : targets.get())
        {
            TableMaintenance.Purge own = target.purge();
            reports.add(maintenance.run(target.table(), target.timeColumn(),
                    target.retention(), orphans, target.keepFrom(),
                    extra == TableMaintenance.Purge.NONE ? own
                            : (table, at) -> own.purge(table, at)
                                    + extra.purge(table, at)));
        }
        if (orphans)
        {
            lastOrphanRun = now;
        }
        return reports;
    }

    /**
     * Rewrites every table's small manifests (docs/PERFORMANCE.md §3.3).
     * The caller must hold the writer lock, or know nothing is writing.
     *
     * @return how many manifests were rewritten in each table, in order
     */
    public List<Integer> rewriteManifests()
    {
        List<Integer> rewritten = new ArrayList<>();
        for (Target target : targets.get())
        {
            rewritten.add(maintenance.rewriteManifests(target.table()));
        }
        return rewritten;
    }

    /**
     * Expires every table's snapshots past the retention, between full
     * runs (DESIGN.md (hk)). The caller must hold the writer lock, or know
     * nothing is writing.
     *
     * @return how many snapshots were expired in each table, in order
     */
    public List<Integer> expireSnapshots()
    {
        List<Integer> expired = new ArrayList<>();
        for (Target target : targets.get())
        {
            expired.add(maintenance.expireSnapshots(target.table()));
        }
        return expired;
    }

    /** Stops the ticks, waiting up to a minute for a run to finish. */
    @Override
    public void close()
    {
        if (executor == null)
        {
            return;
        }
        executor.shutdown();
        try
        {
            if (!executor.awaitTermination(60, TimeUnit.SECONDS))
            {
                executor.shutdownNow();
            }
        }
        catch (InterruptedException interrupted)
        {
            Thread.currentThread().interrupt();
        }
    }
}
