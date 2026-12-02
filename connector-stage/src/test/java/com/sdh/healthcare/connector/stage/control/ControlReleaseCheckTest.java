/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.control;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.stage.AuditCapture;
import com.sdh.healthcare.connector.stage.StageReleases;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * A control pod held out of service while its release isn't its workers'
 * (UPGRADES.md §3, step 5).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ControlReleaseCheckTest
{

    /** The release before. */
    private static final StageReleases.Release OLD =
            StageReleases.Release.of(List.of("v1"));

    /** The release the workers run. */
    private static final StageReleases.Release NEW =
            StageReleases.Release.of(List.of("v2"));

    /** A release the workers have never run. */
    private static final StageReleases.Release NEWER =
            StageReleases.Release.of(List.of("v3"));

    /** Captures each test's audit events. */
    @RegisterExtension
    final AuditCapture audit = new AuditCapture();

    /** Creates the tests; JUnit runs each test on a new instance. */
    ControlReleaseCheckTest()
    {
    }

    /**
     * The workers' current release and the one before serve; any other is
     * held; a stage that has let none in isn't checked.
     */
    @Test
    void judgesAReleaseAgainstTheWorkers()
    {
        StageReleases.LetIn current = letIn(NEW);
        StageReleases.LetIn previous = letIn(OLD);

        assertThat(ControlReleaseCheck.judge(NEW, current, previous, null))
                .isEqualTo(ControlReleaseCheck.Verdict.CURRENT);
        assertThat(ControlReleaseCheck.judge(OLD, current, previous, null))
                .isEqualTo(ControlReleaseCheck.Verdict.PREVIOUS);
        assertThat(ControlReleaseCheck.judge(NEWER, current, previous, null))
                .isEqualTo(ControlReleaseCheck.Verdict.HELD);
        assertThat(ControlReleaseCheck.judge(OLD, current, null, null))
                .isEqualTo(ControlReleaseCheck.Verdict.HELD);
        assertThat(ControlReleaseCheck.judge(NEWER, null, null, null))
                .isEqualTo(ControlReleaseCheck.Verdict.NOT_CHECKED);
    }

    /**
     * A release an operator accepted after the current one was let in
     * serves, as on a database restored to a time before it was let in
     * (HIPAA-OPERATIONS.md §7 step 4); one accepted before, or another
     * release's acceptance, counts for nothing.
     */
    @Test
    void servesAReleaseAcceptedSinceTheCurrentOne()
    {
        Instant letInAt = Instant.parse("2026-12-01T22:00:00Z");
        StageReleases.LetIn current = new StageReleases.LetIn(OLD, "drained",
                letInAt);

        assertThat(ControlReleaseCheck.judge(NEW, current, null,
                accepted(NEW, letInAt.plusSeconds(3600))))
                .isEqualTo(ControlReleaseCheck.Verdict.ACCEPTED);
        assertThat(ControlReleaseCheck.Verdict.ACCEPTED.serves()).isTrue();
        assertThat(ControlReleaseCheck.judge(NEW, current, null,
                accepted(NEW, letInAt.minusSeconds(3600))))
                .isEqualTo(ControlReleaseCheck.Verdict.HELD);
        assertThat(ControlReleaseCheck.judge(NEW, current, null,
                accepted(NEWER, letInAt.plusSeconds(3600))))
                .isEqualTo(ControlReleaseCheck.Verdict.HELD);
        assertThat(ControlReleaseCheck.judge(NEW, current, null, null))
                .isEqualTo(ControlReleaseCheck.Verdict.HELD);
    }

    /**
     * Let in by an acceptance, the pod audits how.
     */
    @Test
    void auditsALetInByAcceptance()
    {
        Deque<ControlReleaseCheck.Look> looks = new ArrayDeque<>(List.of(
                look(ControlReleaseCheck.Verdict.HELD),
                look(ControlReleaseCheck.Verdict.ACCEPTED)));
        ControlReleaseCheck check = new ControlReleaseCheck("split",
                looks::pop);

        check.lookNow();
        check.lookNow();

        assertThat(check.serves()).isTrue();
        assertThat(audit.attributes("control.version_matched"))
                .containsEntry("sdh.let_in_by", "accepted");
    }

    /**
     * A pod held audits it once; let in, it audits that and serves again;
     * a failed look keeps what was found; one that never looked is held.
     */
    @Test
    void holdsAndLetsInWithTheAudit()
    {
        Deque<Object> looks = new ArrayDeque<>(List.of(
                new IllegalStateException("database"),
                look(ControlReleaseCheck.Verdict.HELD),
                look(ControlReleaseCheck.Verdict.HELD),
                new IllegalStateException("database"),
                look(ControlReleaseCheck.Verdict.CURRENT)));
        ControlReleaseCheck check = new ControlReleaseCheck("split", () ->
        {
            Object next = looks.pop();
            if (next instanceof Exception failure)
            {
                throw failure;
            }
            return (ControlReleaseCheck.Look) next;
        });

        check.lookNow();
        assertThat(check.serves()).isFalse();
        assertThat(audit.names()).isEmpty();
        check.lookNow();
        check.lookNow();
        assertThat(check.serves()).isFalse();
        assertThat(audit.names()).containsExactly("control.version_held");
        assertThat(audit.attributes("control.version_held"))
                .containsEntry("sdh.stage", "split")
                .containsEntry("sdh.release", NEWER.digest());
        check.lookNow();
        assertThat(check.serves()).isFalse();
        check.lookNow();
        assertThat(check.serves()).isTrue();
        assertThat(audit.names()).containsExactly("control.version_held",
                "control.version_matched");
    }

    /**
     * A release as let in.
     *
     * @param release the release
     * @return it, let in
     */
    private static StageReleases.LetIn letIn(StageReleases.Release release)
    {
        return new StageReleases.LetIn(release, "drained", Instant.now());
    }

    /**
     * An operator's acceptance of a release.
     *
     * @param release the release
     * @param at      when
     * @return the acceptance
     */
    private static StageReleases.Accepted accepted(
            StageReleases.Release release, Instant at)
    {
        return new StageReleases.Accepted(UUID.randomUUID(), release,
                "operator", at);
    }

    /**
     * A look that found a verdict for the newest release.
     *
     * @param verdict the verdict
     * @return the look
     */
    private static ControlReleaseCheck.Look look(
            ControlReleaseCheck.Verdict verdict)
    {
        return new ControlReleaseCheck.Look(verdict, NEWER.digest());
    }
}
