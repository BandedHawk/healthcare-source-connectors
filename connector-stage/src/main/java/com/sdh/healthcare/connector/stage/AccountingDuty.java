/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import com.sdh.healthcare.connector.core.accounting.AccountingCloses;
import com.sdh.healthcare.connector.core.accounting.AccountingCounts;
import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import com.sdh.healthcare.connector.core.accounting.PointCount;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.BooleanSupplier;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Counts a stage's point of each period on a schedule and keeps the counts
 * in the pipeline's shared control schema (docs/PIPELINE-ACCOUNTING.md
 * §10.7), so a period's report is read from counts made by the pipeline,
 * the same whoever asks, rather than counted on request.
 *
 * <p>Each run counts the period now under way and every period that ended
 * within the deadline, oldest first, each in place of its last count. It
 * runs only while the stage's duties are held here, so one pod of the
 * stage counts; a count a pod made as it lost them is still a true count,
 * and the next holder's replaces it.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccountingDuty implements AutoCloseable
{
    /** How long the first run waits after start, for the stage to settle. */
    static final Duration FIRST_WAIT = Duration.ofMinutes(1);

    /** How long to wait for a run to stop at close. */
    private static final Duration STOP_WAIT = Duration.ofSeconds(30);

    /** The log. */
    private static final Logger LOG =
            LoggerFactory.getLogger(AccountingDuty.class);

    /** Counts a stage's points of one period. */
    @FunctionalInterface
    public interface Counter
    {

        /**
         * Counts.
         *
         * @param span       the period
         * @param clock      the time, for ages
         * @param grace      when an open item is late
         * @param stuckAfter when it is stuck
         * @return the stage's points' counts
         * @throws Exception if they can't be counted
         */
        List<PointCount> count(AccountingPeriod.Span span, Clock clock,
                Duration grace, Duration stuckAfter) throws Exception;
    }

    /** The stage, in the log. */
    private final String stage;

    /** Counts the stage's points. */
    private final Counter counter;

    /** Where the counts are kept. */
    private final AccountingCounts kept;

    /** The periods' standing; null if not counting. */
    private final AccountingCloses closes;

    /**
     * Runs after each count: the landing node's closer; null at every
     * other stage.
     */
    private volatile Closing closing;

    /** What closing the duty closes, such as the closer's key. */
    private final List<AutoCloseable> owned = new ArrayList<>();

    /** The settings. */
    private final AccountingSettings settings;

    /** Whether this pod holds the stage's duties. */
    private final BooleanSupplier holding;

    /** The time. */
    private final Clock clock;

    /** Whether the table has been looked for. */
    private boolean tableReady;

    /** The thread; null until started. */
    private Thread thread;

    /** False once closed. */
    private volatile boolean running = true;

    /**
     * Makes the duty, not yet started.
     *
     * @param stage    the stage, in the log
     * @param counter  counts the stage's points
     * @param kept     where the counts are kept; null if not counting
     * @param settings the settings
     * @param holding  whether this pod holds the stage's duties
     * @param clock    the time
     */
    public AccountingDuty(String stage, Counter counter, AccountingCounts kept,
            AccountingSettings settings, BooleanSupplier holding, Clock clock)
    {
        this(stage, counter, kept, null, settings, holding, clock);
    }

    /**
     * Makes the duty, not yet started, which skips the periods closed and
     * counts those late.
     *
     * @param stage    the stage, in the log
     * @param counter  counts the stage's points
     * @param kept     where the counts are kept; null if not counting
     * @param closes   the periods' standing; null for none
     * @param settings the settings
     * @param holding  whether this pod holds the stage's duties
     * @param clock    the time
     */
    public AccountingDuty(String stage, Counter counter, AccountingCounts kept,
            AccountingCloses closes, AccountingSettings settings,
            BooleanSupplier holding, Clock clock)
    {
        this.stage = stage;
        this.counter = counter;
        this.kept = kept;
        this.closes = closes;
        this.settings = settings;
        this.holding = holding;
        this.clock = clock;
    }

    /**
     * Makes the duty, not yet started: off, with a warning, where the
     * shared control schema isn't given.
     *
     * @param stage        the stage, in the log
     * @param counter      counts the stage's points
     * @param database     the stage's database, where the counts are kept
     * @param sharedSchema the pipeline's shared control schema; null if
     *                     unset
     * @param settings     the settings
     * @param holding      whether this pod holds the stage's duties
     * @param clock        the time
     * @return the duty
     */
    public static AccountingDuty of(String stage, Counter counter,
            DataSource database, String sharedSchema,
            AccountingSettings settings, BooleanSupplier holding, Clock clock)
    {
        if (sharedSchema == null || sharedSchema.isBlank())
        {
            if (settings.scheduled())
            {
                LOG.warn("accounting.no_shared_schema stage={}: without"
                        + " sdh.control.shared-schema nothing is counted"
                        + " on a schedule", stage);
            }
            return new AccountingDuty(stage, counter, null, settings.off(),
                    holding, clock);
        }
        return new AccountingDuty(stage, counter,
                new AccountingCounts(database, sharedSchema),
                new AccountingCloses(database, sharedSchema), settings,
                holding, clock);
    }

    /**
     * Sets what runs after each count: at the landing node, the closer
     * (PIPELINE-ACCOUNTING.md §12).
     *
     * @param after it; null for nothing
     */
    public void closeWith(Closing after)
    {
        this.closing = after;
    }

    /**
     * Closes something with the duty, such as the closer's key and store.
     *
     * @param resource it
     */
    public synchronized void own(AutoCloseable resource)
    {
        owned.add(resource);
    }

    /**
     * Where the counts are kept, for the closer.
     *
     * @return them; null if not counting
     */
    public AccountingCounts counts()
    {
        return kept;
    }

    /**
     * The periods' standing, for the closer.
     *
     * @return it; null if not counting
     */
    public AccountingCloses closes()
    {
        return closes;
    }

    /**
     * Runs after the counts.
     */
    @FunctionalInterface
    public interface Closing
    {

        /**
         * Runs.
         *
         * @throws Exception if it fails; the next run tries again
         */
        void run() throws Exception;
    }

    /**
     * The periods a run counts: those {@link #spans} gives that haven't
     * closed, and after them each counted before that is still open, late,
     * so that it is counted until it closes (§4.1).
     *
     * @param periods  the periods
     * @param now      the time
     * @param deadline how long a period is counted after it ends
     * @param unclosed the periods counted and not closed, by name
     * @param closed   of the recent periods, those closed
     * @return the periods, oldest first
     */
    static List<AccountingPeriod.Span> due(AccountingPeriod periods,
            Instant now, Duration deadline, List<String> unclosed,
            List<String> closed)
    {
        List<AccountingPeriod.Span> recent = spans(periods, now, deadline);
        List<AccountingPeriod.Span> due = new ArrayList<>();
        Instant oldest = recent.get(0).start();
        for (String name : unclosed)
        {
            AccountingPeriod.Span span = periods.containing(
                    Instant.parse(name));
            if (span.name().equals(name) && span.start().isBefore(oldest))
            {
                due.add(span);
            }
        }
        for (AccountingPeriod.Span span : recent)
        {
            if (!closed.contains(span.name()))
            {
                due.add(span);
            }
        }
        return due;
    }

    /**
     * The periods a run counts: the one under way at {@code now}, and each
     * that ended no longer than {@code deadline} before it, oldest first.
     *
     * @param periods  the periods
     * @param now      the time
     * @param deadline how long a period is counted after it ends
     * @return the periods
     */
    static List<AccountingPeriod.Span> spans(AccountingPeriod periods,
            Instant now, Duration deadline)
    {
        List<AccountingPeriod.Span> spans = new ArrayList<>();
        Instant oldestEnd = now.minus(deadline);
        AccountingPeriod.Span span = periods.containing(now);
        while (!span.end().isBefore(oldestEnd))
        {
            spans.add(span);
            span = periods.containing(span.start().minusMillis(1));
        }
        Collections.reverse(spans);
        return spans;
    }

    /** Starts counting on the schedule, on a thread of its own. */
    public synchronized void start()
    {
        if (!settings.scheduled())
        {
            LOG.info("accounting.schedule_off stage={}", stage);
            return;
        }
        thread = Thread.ofPlatform().daemon().name("sdh-" + stage
                + "-accounting").start(this::loop);
    }

    /** The thread's loop: a run each interval, while not closed. */
    private void loop()
    {
        Duration wait = FIRST_WAIT.compareTo(settings.interval()) < 0
                ? FIRST_WAIT : settings.interval();
        while (running)
        {
            try
            {
                Thread.sleep(wait.toMillis());
            }
            catch (InterruptedException interrupted)
            {
                return;
            }
            wait = settings.interval();
            if (!holding.getAsBoolean())
            {
                continue;
            }
            try
            {
                runOnce();
            }
            catch (InterruptedException interrupted)
            {
                return;
            }
            catch (Exception failure)
            {
                LOG.warn("accounting.count_failed stage={} error={}"
                        + " next_in_s={}", stage,
                        failure.getClass().getSimpleName(),
                        settings.interval().toSeconds());
            }
        }
    }

    /**
     * Counts each period due once.
     *
     * @return the periods counted
     * @throws Exception if one can't be counted or kept; those before it
     *                   are kept
     */
    public int runOnce() throws Exception
    {
        if (!tableReady)
        {
            // Made here only where the shared schema's tables aren't laid
            // out beforehand, as the sandbox's aren't.
            kept.createIfMissing();
            if (closes != null)
            {
                closes.createIfMissing();
            }
            tableReady = true;
        }
        List<AccountingPeriod.Span> spans;
        if (closes == null)
        {
            spans = spans(settings.periods(), clock.instant(),
                    settings.deadline());
        }
        else
        {
            List<AccountingPeriod.Span> recent = spans(settings.periods(),
                    clock.instant(), settings.deadline());
            spans = due(settings.periods(), clock.instant(),
                    settings.deadline(), closes.unclosed(),
                    closes.closedOf(recent.stream()
                            .map(AccountingPeriod.Span::name).toList()));
        }
        for (AccountingPeriod.Span span : spans)
        {
            if (Thread.currentThread().isInterrupted())
            {
                throw new InterruptedException();
            }
            long started = System.nanoTime();
            List<PointCount> counts = counter.count(span, clock,
                    settings.grace(), settings.stuck());
            for (PointCount count : counts)
            {
                kept.put(count);
                LOG.info("accounting.counted stage={} point={} period={}"
                        + " items={} unbalanced={} in_progress={} ms={}",
                        stage, count.stage(), count.period(), count.items(),
                        count.unbalanced(), count.inProgress(),
                        Duration.ofNanos(System.nanoTime() - started)
                                .toMillis());
            }
        }
        Closing after = closing;
        if (after != null)
        {
            after.run();
        }
        return spans.size();
    }

    /** Stops counting; a run under way is interrupted. */
    @Override
    public void close()
    {
        running = false;
        Thread counting;
        synchronized (this)
        {
            counting = thread;
        }
        if (counting != null)
        {
            counting.interrupt();
            try
            {
                counting.join(STOP_WAIT.toMillis());
            }
            catch (InterruptedException interrupted)
            {
                Thread.currentThread().interrupt();
            }
        }
        List<AutoCloseable> closing;
        synchronized (this)
        {
            closing = List.copyOf(owned);
            owned.clear();
        }
        for (AutoCloseable resource : closing.reversed())
        {
            try
            {
                resource.close();
            }
            catch (Exception failure)
            {
                LOG.warn("accounting.close_failed stage={} error={}", stage,
                        failure.getClass().getSimpleName());
            }
        }
    }
}
