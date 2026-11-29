/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.landing.web;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * Each sender's pushes a minute (NETWORK.md §9).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class PushRateLimitTest
{

    /** Nanoseconds in a second. */
    private static final long SECOND = 1_000_000_000L;

    /** Creates the tests; JUnit runs each test on a new instance. */
    PushRateLimitTest()
    {
    }

    /**
     * A sender may push a tenth of a minute's pushes at once, then is
     * turned away, the first of the run marked, until its bucket fills
     * again at the minute's rate; another sender has its own bucket.
     */
    @Test
    void aSenderPastItsRateIsTurnedAway()
    {
        AtomicLong now = new AtomicLong();
        PushRateLimit limit = new PushRateLimit(60, now::get);
        for (int i = 0; i < 6; i++)
        {
            assertThat(limit.take("a")).isEqualTo(
                    PushRateLimit.Verdict.ALLOWED);
        }
        assertThat(limit.take("a"))
                .isEqualTo(PushRateLimit.Verdict.LIMITED_FIRST);
        assertThat(limit.take("a")).isEqualTo(PushRateLimit.Verdict.LIMITED);
        assertThat(limit.secondsUntilNext("a")).isEqualTo(1);
        assertThat(limit.take("b")).isEqualTo(PushRateLimit.Verdict.ALLOWED);

        now.addAndGet(SECOND);
        assertThat(limit.take("a")).isEqualTo(PushRateLimit.Verdict.ALLOWED);
        assertThat(limit.take("a"))
                .isEqualTo(PushRateLimit.Verdict.LIMITED_FIRST);

        now.addAndGet(60 * SECOND);
        for (int i = 0; i < 6; i++)
        {
            assertThat(limit.take("a")).isEqualTo(
                    PushRateLimit.Verdict.ALLOWED);
        }
    }

    /**
     * A slow rate still lets one push through, and says how long until the
     * next.
     */
    @Test
    void aSlowRateSaysWhenToTryAgain()
    {
        AtomicLong now = new AtomicLong();
        PushRateLimit limit = new PushRateLimit(2, now::get);
        assertThat(limit.take("a")).isEqualTo(PushRateLimit.Verdict.ALLOWED);
        assertThat(limit.take("a"))
                .isEqualTo(PushRateLimit.Verdict.LIMITED_FIRST);
        assertThat(limit.secondsUntilNext("a")).isEqualTo(30);
    }

    /** With no limit set, every push goes ahead. */
    @Test
    void noLimitAllowsEveryPush()
    {
        PushRateLimit limit = new PushRateLimit(0, () -> 0);
        for (int i = 0; i < 1000; i++)
        {
            assertThat(limit.take("a")).isEqualTo(
                    PushRateLimit.Verdict.ALLOWED);
        }
    }
}
