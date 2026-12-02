/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.control;

import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.stage.StageReleases;
import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Keeps a control pod out of service while its release isn't its
 * workers' (UPGRADES.md §3, step 5): its {@code /readyz} answers
 * {@code 503} until its release is the stage's current one, or the one
 * before, which the workers are leaving during a rollout, or one an
 * operator accepted ({@code version --accept}) since the current one was
 * let in. That acceptance is what serves the current release's control
 * pods on a database restored to a time before it was let in
 * (HIPAA-OPERATIONS.md §7 step 4): the restored database never let it in,
 * and its workers are stopped. An acceptance older than the current
 * release's letting in counts for nothing, so a release accepted once
 * isn't served again two releases on. A stage that has let in no release
 * yet, or keeps no releases (the landing node), is never held. It looks
 * again every minute, so a pod left behind by a second upgrade is taken
 * out of service too.
 *
 * <p>Held, its control API answers {@code 503} to all but the probes and
 * the release listing, and it takes up no approved operation (one already
 * running is let finish); it audits {@code control.version_held}; let
 * back in, {@code control.version_matched}, with how. A look that fails,
 * such as when the database can't be reached, keeps what was last found,
 * and a pod that has never looked is held.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class ControlReleaseCheck implements AutoCloseable
{

    /** How often it looks. */
    static final Duration EVERY = Duration.ofMinutes(1);

    /** The log, for looks that fail, by the failure's class. */
    private static final Logger LOG =
            LoggerFactory.getLogger(ControlReleaseCheck.class);

    /** What a look finds. */
    enum Verdict
    {

        /** The pod's release is the stage's current one. */
        CURRENT,

        /** It is the one before: a rollout is under way. */
        PREVIOUS,

        /**
         * An operator accepted it since the current one was let in: an
         * upgrade forced, or a restore to a time before it.
         */
        ACCEPTED,

        /** The stage has let in no release, or keeps none. */
        NOT_CHECKED,

        /** It is neither: the pod is held. */
        HELD;

        /**
         * Whether a pod with this verdict serves.
         *
         * @return true unless held
         */
        boolean serves()
        {
            return this != HELD;
        }

        /**
         * The name audited.
         *
         * @return the name, in lower case
         */
        String wireName()
        {
            return name().toLowerCase(java.util.Locale.ROOT).replace('_',
                    '-');
        }
    }

    /**
     * What a look found: the verdict, and this pod's release.
     *
     * @param verdict what it found
     * @param release this pod's release's digest; null if not checked
     */
    record Look(Verdict verdict, String release)
    {
    }

    /** The stage, for the audit. */
    private final String stage;

    /** Looks at the stage's releases. */
    private final Callable<Look> look;

    /** Runs the looks; null until started. */
    private ScheduledExecutorService looker;

    /** What was last found; null before the first look succeeds. */
    private volatile Look last;

    /**
     * Creates the check.
     *
     * @param stage the stage, for the audit
     * @param look  looks at the stage's releases
     */
    ControlReleaseCheck(String stage, Callable<Look> look)
    {
        this.stage = stage;
        this.look = look;
    }

    /**
     * What this pod's release is, judged against the stage's.
     *
     * @param mine     this pod's release
     * @param current  the stage's current release; null if none was let in
     * @param previous the one before it; null if none
     * @param accepted the newest acceptance of this pod's release; null if
     *                 none
     * @return the verdict
     */
    static Verdict judge(StageReleases.Release mine,
            StageReleases.LetIn current, StageReleases.LetIn previous,
            StageReleases.Accepted accepted)
    {
        if (current == null)
        {
            return Verdict.NOT_CHECKED;
        }
        if (current.release().digest().equals(mine.digest()))
        {
            return Verdict.CURRENT;
        }
        if (previous != null
                && previous.release().digest().equals(mine.digest()))
        {
            return Verdict.PREVIOUS;
        }
        if (accepted != null
                && accepted.release().digest().equals(mine.digest())
                && accepted.at().isAfter(current.at()))
        {
            return Verdict.ACCEPTED;
        }
        return Verdict.HELD;
    }

    /** Looks once now, then every minute. */
    synchronized void start()
    {
        lookNow();
        looker = Executors.newSingleThreadScheduledExecutor(runnable ->
        {
            Thread thread = new Thread(runnable, "control-release-check");
            thread.setDaemon(true);
            return thread;
        });
        looker.scheduleWithFixedDelay(this::lookNow, EVERY.toMillis(),
                EVERY.toMillis(), TimeUnit.MILLISECONDS);
    }

    /**
     * Whether the pod serves: false while held, or before a first look has
     * succeeded.
     *
     * @return true if it serves
     */
    boolean serves()
    {
        Look found = last;
        return found != null && found.verdict().serves();
    }

    /**
     * Looks at the stage's releases, and audits a change between serving
     * and held.
     */
    void lookNow()
    {
        Look found;
        try
        {
            found = look.call();
        }
        catch (Exception failure)
        {
            LOG.warn("control.release_check_failed stage={} error={}", stage,
                    failure.getClass().getSimpleName());
            return;
        }
        Look before = last;
        last = found;
        boolean wasServing = before != null && before.verdict().serves();
        if (!found.verdict().serves() && (before == null || wasServing))
        {
            Telemetry.get().auditWarn("control.version_held", Fields
                    .of(Attr.STAGE, stage)
                    .with(Attr.RELEASE, found.release()));
        }
        else if (found.verdict().serves() && before != null && !wasServing)
        {
            Telemetry.get().audit("control.version_matched", Fields
                    .of(Attr.STAGE, stage)
                    .with(Attr.RELEASE, found.release())
                    .with(Attr.LET_IN_BY, found.verdict().wireName()));
        }
    }

    /** Stops looking. */
    @Override
    public synchronized void close()
    {
        if (looker != null)
        {
            looker.shutdownNow();
        }
    }
}
