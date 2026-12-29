/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record;

import com.sdh.healthcare.connector.core.restrictions.RecordCoverage;
import com.sdh.healthcare.connector.core.restrictions.RestrictionOverrides;
import com.sdh.healthcare.connector.core.restrictions.RestrictionRegister;
import com.sdh.healthcare.connector.core.storage.CommittedRecords;
import com.sdh.healthcare.connector.core.storage.PatientIdentifiers;
import com.sdh.healthcare.connector.core.storage.PatientIndex;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.reader.QueueReader;
import com.sdh.healthcare.connector.reader.RestrictionCheck;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import javax.sql.DataSource;
import org.apache.iceberg.Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The transform stage's passes over its stored records for each
 * restriction still resolving (LOCKBOX.md §6.3), run by the stage's
 * duties, on one pod at a time.
 * <p>
 * The first pass, as soon as the restriction is seen, finds its patient's
 * records through the patient index, reads each, and writes what the
 * restriction covers of it. The second does the same again, once every
 * batch that was running at the first has ended ({@link #settledBy}), or
 * one maintenance interval after it at the latest, so a record a batch
 * stored while the restriction was made, which neither that batch's
 * matching nor the first pass saw, is found; a record found twice is
 * written once. Then the
 * restriction is tested ({@link RestrictionCheck}) and made active. Until
 * then it is resolving, and every reader is refused the records it has
 * been found to cover. A test that fails leaves it resolving, alerts, and
 * is tried again at the next run.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class RestrictionPasses
{

    /** The most restrictions one run looks at. */
    static final int RESTRICTIONS_A_RUN = 50;

    /** The most rows written at once. */
    static final int ROWS_A_WRITE = 500;

    /** The covered records a test decides. */
    static final int SAMPLE = 3;

    /**
     * How long after the first pass started a batch counts as running at
     * it, for clocks that differ, and so the soonest the second runs.
     */
    static final Duration SETTLE = Duration.ofMinutes(1);

    /** Logs a run that fails, by class only. */
    private static final Logger LOG =
            LoggerFactory.getLogger(RestrictionPasses.class);

    /** The register. */
    private final RestrictionRegister register;

    /** Resolves a scope against a record. */
    private final RecordCoverage coverage;

    /** The patient index. */
    private final Table index;

    /** The sink: gold. */
    private final RecordTable sink;

    /** Reads the sink's records, as the stage's own processing. */
    private final QueueReader reader;

    /** Connections the test reads the register with. */
    private final DataSource dataSource;

    /** The transform stage's schema. */
    private final String schema;

    /** How long after the first pass the second runs, at the latest. */
    private final Duration gap;

    /** The time. */
    private final Clock clock;

    /**
     * Whether a batch that had started by a time may still be running;
     * null if it can't be told, and the second pass waits the gap.
     */
    private Predicate<Instant> running;

    /** The override grants to end at their time; null for none. */
    private RestrictionOverrides overrides;

    /** Keeps the lockbox's changes in the store; null for none. */
    private LockboxJournal journal;

    /** The consent feed read before each run; null for none. */
    private ConsentFeed feed;

    /**
     * The age, in seconds, of the oldest restriction still resolving at
     * the last run; 0 for none (LOCKBOX.md §6.10).
     */
    private final AtomicLong oldest = new AtomicLong();

    /**
     * The restrictions still resolving past two of the passes' gaps at
     * the last run: the alert's (LOCKBOX.md §6.10).
     */
    private final AtomicLong late = new AtomicLong();

    /**
     * Passes over a stage's records.
     *
     * @param register   the register
     * @param coverage   resolves a scope against a record
     * @param index      the patient index
     * @param sink       the sink
     * @param reader     reads the sink's records, within the stage
     * @param dataSource connections the test reads the register with
     * @param schema     the transform stage's schema
     * @param gap        how long after the first pass the second runs, at
     *                   the latest: the maintenance interval, longer than
     *                   any batch
     * @param clock      the time
     */
    public RestrictionPasses(RestrictionRegister register,
            RecordCoverage coverage, Table index, RecordTable sink,
            QueueReader reader, DataSource dataSource, String schema,
            Duration gap, Clock clock)
    {
        this.register = register;
        this.coverage = coverage;
        this.index = index;
        this.sink = sink;
        this.reader = reader;
        this.dataSource = dataSource;
        this.schema = schema;
        this.gap = gap;
        this.clock = clock;
    }

    /**
     * Runs the second pass as soon as every batch running at the first has
     * ended, rather than a whole gap after it.
     *
     * @param claimed whether a batch that had started by a time may still
     *                be running, as {@code StageRegistry::claimedBy} tells
     * @return this
     */
    public RestrictionPasses settledBy(Predicate<Instant> claimed)
    {
        this.running = claimed;
        return this;
    }

    /**
     * Also ends the override grants whose time is up, each run, telling
     * each end once ({@code restriction.override_ended}).
     *
     * @param grants the grants
     * @return this
     */
    public RestrictionPasses endingOverrides(RestrictionOverrides grants)
    {
        this.overrides = grants;
        return this;
    }

    /**
     * Keeps the lockbox's changes in the store's control log at each run,
     * those not kept as they were made (LOCKBOX.md §6.11).
     *
     * @param kept the journal
     * @return these passes
     */
    public RestrictionPasses journalingTo(LockboxJournal kept)
    {
        this.journal = kept;
        return this;
    }

    /**
     * Also reads the custodian's consent feed before each run's passes
     * (LOCKBOX.md §6.2, LB6), so that what it takes is passed over in the
     * same run.
     *
     * @param consents the feed
     * @return this
     */
    public RestrictionPasses feedingFrom(ConsentFeed consents)
    {
        this.feed = consents;
        return this;
    }

    /**
     * Runs once: a pass for each restriction due one, then the test of each
     * matched twice.
     *
     * @throws Exception if the register or gold can't be read; it runs
     *                   again at the next interval
     */
    public void run() throws Exception
    {
        if (overrides != null)
        {
            // The override grants whose time is up (LOCKBOX.md §6.6).
            for (RestrictionOverrides.Override ended : overrides.expire())
            {
                Telemetry.get().audit("restriction.override_ended",
                        Fields.of(Attr.OVERRIDE_ID, ended.id())
                                .with(Attr.OUTCOME, "expired")
                                .with(Attr.GROUND, ended.ground().wire()));
            }
        }
        for (RestrictionRegister.Resolving resolving
                : register.resolving(RESTRICTIONS_A_RUN))
        {
            Instant now = clock.instant();
            if (resolving.passes() == 0 || resolving.passes() == 1
                    && secondDue(resolving.matchedAt(), now))
            {
                if (!match(resolving, now) || resolving.passes() == 0)
                {
                    continue;
                }
            }
            else if (resolving.passes() < 2)
            {
                continue;
            }
            test(resolving);
        }
    }

    /**
     * Whether a restriction's second pass is due.
     *
     * @param first when its first pass started
     * @param now   the time
     * @return true once no batch running then may still be, or once the
     *         gap has passed
     */
    private boolean secondDue(Instant first, Instant now)
    {
        if (!now.isBefore(first.plus(gap)))
        {
            return true;
        }
        Instant settled = first.plus(SETTLE);
        return running != null && !now.isBefore(settled)
                && !running.test(settled);
    }

    /**
     * Runs a restriction's first pass at once, as it is received, so that
     * its stored records are held back from then rather than from the
     * duty's next run (LOCKBOX.md §6.3, LB6). A version already passed, or
     * passed by the duty meanwhile, is left to the duty.
     *
     * @param id the restriction's name
     * @return the gold records it was found to cover; empty if no first
     *         pass was run and noted here
     * @throws Exception if the index, gold or the register can't be read
     */
    public Optional<Integer> firstPass(String id) throws Exception
    {
        Optional<RestrictionRegister.Resolving> resolving =
                register.resolving(id);
        if (resolving.isEmpty() || resolving.get().passes() != 0)
        {
            return Optional.empty();
        }
        int[] found = new int[1];
        return matched(resolving.get(), clock.instant(), found)
                ? Optional.of(found[0]) : Optional.empty();
    }

    /**
     * Runs a pass and notes it, if no other pass was noted meanwhile.
     *
     * @param resolving the restriction, as it stood
     * @param now       when the pass starts
     * @return whether it was noted
     * @throws Exception if the index, gold or the register can't be read
     */
    private boolean match(RestrictionRegister.Resolving resolving,
            Instant now) throws Exception
    {
        return matched(resolving, now, new int[1]);
    }

    /**
     * Runs a pass, notes it if no other pass was noted meanwhile, and
     * tells it ({@code restriction.matched}).
     *
     * @param resolving the restriction, as it stood
     * @param now       when the pass starts
     * @param found     set to the records it was found to cover
     * @return whether it was noted
     * @throws Exception if the index, gold or the register can't be read
     */
    private boolean matched(RestrictionRegister.Resolving resolving,
            Instant now, int[] found) throws Exception
    {
        found[0] = pass(resolving);
        if (!register.passed(resolving.id(), resolving.version(),
                resolving.passes(), now))
        {
            return false;
        }
        Telemetry.get().audit("restriction.matched", Fields.of(
                Attr.RESTRICTIONS, name(resolving)).with(Attr.OUTCOME,
                        resolving.passes() == 0 ? "first" : "second")
                .with(Attr.COUNT, found[0]));
        return true;
    }

    /**
     * Finds a restriction's records through the patient index and writes
     * what it covers of each.
     *
     * @param resolving the restriction
     * @return the records it covers some of
     * @throws Exception if the index, gold or the register can't be read
     */
    int pass(RestrictionRegister.Resolving resolving) throws Exception
    {
        List<PatientIndex.Found> found = PatientIndex.find(index,
                new LinkedHashSet<>(resolving.subjectKeys()), null, null);
        if (found.isEmpty())
        {
            return 0;
        }
        sink.table().refresh();
        long snapshot = sink.table().currentSnapshot().snapshotId();
        List<RestrictionRegister.Found> rows = new ArrayList<>();
        int[] covered = new int[1];
        CommittedRecords.eachFound(sink.table(), found, (itemId, row, place) ->
        {
            if (row.errorCode() != null
                    || !PatientIdentifiers.isFhir(row.contentType()))
            {
                return;
            }
            byte[] bytes = reader.readRecord(sink.location(itemId, row, place,
                    snapshot), Integer.MAX_VALUE - 8);
            RecordCoverage.Coverage covers;
            try
            {
                covers = coverage.of(resolving.scope(), bytes, List.of());
            }
            finally
            {
                Arrays.fill(bytes, (byte) 0);
            }
            if (covers.none())
            {
                return;
            }
            covered[0]++;
            rows.add(new RestrictionRegister.Found(resolving.id(),
                    resolving.version(), row.recordId(), itemId, row.seq(),
                    row.lineage() == null ? 1 : row.lineage().generation(),
                    covers.resources(), RestrictionRegister.BY_INDEX));
            if (rows.size() >= ROWS_A_WRITE)
            {
                register.record(List.copyOf(rows));
                rows.clear();
            }
        });
        register.record(rows);
        return covered[0];
    }

    /**
     * Tests a restriction matched twice and, if it passes, makes it
     * active; else leaves it resolving and alerts.
     *
     * @param resolving the restriction
     */
    void test(RestrictionRegister.Resolving resolving)
    {
        Instant now = clock.instant();
        Instant at = resolving.effectiveAt() != null
                && resolving.effectiveAt().isAfter(now)
                        ? resolving.effectiveAt() : now;
        String outcome;
        if (resolving.endedAt() != null && !at.isBefore(resolving.endedAt()))
        {
            // Its period is over: nothing to decide, nothing it holds.
            outcome = "ended";
        }
        else
        {
            RestrictionCheck.Result result = RestrictionCheck.run(dataSource,
                    schema, resolving.id(), resolving.version(),
                    resolving.permit(), resolving.basis(), resolving.scope(),
                    register.sample(resolving.id(), resolving.version(),
                            SAMPLE), at);
            outcome = result.ok() ? "passed" : "failed";
        }
        Fields fields = Fields.of(Attr.RESTRICTIONS, name(resolving))
                .with(Attr.OUTCOME, outcome);
        if ("failed".equals(outcome))
        {
            Telemetry.get().auditWarn("restriction.tested", fields);
            return;
        }
        Telemetry.get().audit("restriction.tested", fields);
        register.activate(resolving.id(), resolving.version());
    }

    /**
     * Runs, as a duty: a run that fails is logged by class and tried again
     * at the next interval.
     *
     * @throws InterruptedException if interrupted
     */
    public void runAsDuty() throws InterruptedException
    {
        if (feed != null)
        {
            feed.runAsDuty();
        }
        try
        {
            run();
            Instant now = clock.instant();
            RestrictionRegister.Waiting waiting = register.waiting(
                    now.minus(gap.multipliedBy(2)));
            oldest.set(waiting.oldest() == null ? 0 : Math.max(0,
                    Duration.between(waiting.oldest(), now).toSeconds()));
            late.set(waiting.older());
        }
        catch (InterruptedException interrupted)
        {
            throw interrupted;
        }
        catch (Exception failed)
        {
            Telemetry.get().restrictionsUnavailable("transform");
            LOG.warn("restriction.passes_failed error={}",
                    failed.getClass().getName());
        }
        // What is sealed under a KEK other than the one set, moved to it
        // before the journal keeps the versions moved (KEYS.md §5).
        try
        {
            long moved = register.rekey();
            if (moved > 0)
            {
                Telemetry.get().audit("restriction.rekeyed", Fields.of(
                        Attr.STAGE, "transform").with(Attr.COUNT, moved));
            }
        }
        catch (RuntimeException failed)
        {
            LOG.warn("restriction.rekey_failed error={}",
                    failed.getClass().getName());
        }
        if (journal != null)
        {
            try
            {
                journal.keep();
            }
            catch (RuntimeException failed)
            {
                // Tried again at the next run: the register marks what
                // was kept.
                LOG.warn("restriction.journal_failed error={}",
                        failed.getClass().getName());
            }
        }
    }

    /**
     * The age of the oldest restriction still resolving at the last run,
     * for its gauge.
     *
     * @return seconds; 0 for none
     */
    public long oldestResolving()
    {
        return oldest.get();
    }

    /**
     * The restrictions still resolving past two of the passes' gaps at
     * the last run, for the alert's gauge (LOCKBOX.md §6.10).
     *
     * @return how many
     */
    public long overdue()
    {
        return late.get();
    }

    /**
     * A version's name, as the audit names it.
     *
     * @param resolving the version
     * @return {@code id/version}
     */
    private static String name(RestrictionRegister.Resolving resolving)
    {
        return resolving.id() + "/" + resolving.version();
    }
}
