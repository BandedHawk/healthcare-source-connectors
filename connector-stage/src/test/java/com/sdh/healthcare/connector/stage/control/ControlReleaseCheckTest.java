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

        assertThat(ControlReleaseCheck.judge(NEW, current, previous))
                .isEqualTo(ControlReleaseCheck.Verdict.CURRENT);
        assertThat(ControlReleaseCheck.judge(OLD, current, previous))
                .isEqualTo(ControlReleaseCheck.Verdict.PREVIOUS);
        assertThat(ControlReleaseCheck.judge(NEWER, current, previous))
                .isEqualTo(ControlReleaseCheck.Verdict.HELD);
        assertThat(ControlReleaseCheck.judge(OLD, current, null))
                .isEqualTo(ControlReleaseCheck.Verdict.HELD);
        assertThat(ControlReleaseCheck.judge(NEWER, null, null))
                .isEqualTo(ControlReleaseCheck.Verdict.NOT_CHECKED);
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
