/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link Caller#signedInAgain(Instant)}: whether a caller may put a
 * lockbox override grant in force on their own (LOCKBOX.md §6.6, L7).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class CallerTest
{

    /** The time the tests run at. */
    private static final Instant NOW = Instant.parse("2026-12-22T10:00:00Z");

    /** Creates the tests. */
    CallerTest()
    {
    }

    /**
     * A token signed in within five minutes counts; an older one, one
     * without {@code auth_time}, and one from the future don't.
     */
    @Test
    void countsATokenSignedInWithinFiveMinutes()
    {
        assertThat(new Caller("alice", Caller.Auth.JWT,
                NOW.minus(Duration.ofMinutes(4))).signedInAgain(NOW))
                .isTrue();
        assertThat(new Caller("alice", Caller.Auth.JWT,
                NOW.minus(Duration.ofMinutes(6))).signedInAgain(NOW))
                .isFalse();
        assertThat(new Caller("alice", Caller.Auth.JWT, null)
                .signedInAgain(NOW)).isFalse();
        assertThat(new Caller("alice", Caller.Auth.JWT,
                NOW.plus(Duration.ofMinutes(1))).signedInAgain(NOW))
                .isFalse();
    }

    /** A client certificate counts; the CLI's asserted name never does. */
    @Test
    void countsACertificateAndNeverTheCli()
    {
        assertThat(new Caller("alice", Caller.Auth.MTLS)
                .signedInAgain(NOW)).isTrue();
        assertThat(new Caller("alice", Caller.Auth.CLI, NOW)
                .signedInAgain(NOW)).isFalse();
    }
}
