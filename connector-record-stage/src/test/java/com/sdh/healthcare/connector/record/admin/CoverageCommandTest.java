/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record.admin;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.stage.admin.AdminArgs;
import org.junit.jupiter.api.Test;

/**
 * Tests how {@link CoverageCommand} reads a signed set given after the key.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class CoverageCommandTest
{

    /** Creates the tests; JUnit runs each test on a new instance. */
    CoverageCommandTest()
    {
    }

    /**
     * The signature is the first line, its line end dropped; the set is the
     * rest, byte for byte, line ends and all.
     */
    @Test
    void splitsTheSignatureFromTheSet()
    {
        byte[] set = {0x1f, (byte) 0x8b, '\n', '\r', 0};
        byte[] given = join("TUVVQ0lRPT0=\r\n".getBytes(UTF_8), set);
        CoverageCommand.Signed signed = CoverageCommand.signed(given);
        assertThat(new String(signed.signature(), UTF_8))
                .isEqualTo("TUVVQ0lRPT0=");
        assertThat(signed.set()).containsExactly(set);
    }

    /** A signature with no set after it, or none at all, is refused. */
    @Test
    void refusesASignatureWithoutASet()
    {
        assertThatThrownBy(() -> CoverageCommand.signed(
                "TUVVQ0lRPT0=".getBytes(UTF_8)))
                .isInstanceOf(AdminArgs.UsageException.class);
        assertThatThrownBy(() -> CoverageCommand.signed(
                "TUVVQ0lRPT0=\n".getBytes(UTF_8)))
                .isInstanceOf(AdminArgs.UsageException.class);
        assertThatThrownBy(() -> CoverageCommand.signed(
                "\nset".getBytes(UTF_8)))
                .isInstanceOf(AdminArgs.UsageException.class);
    }

    /**
     * Two arrays, one after the other.
     *
     * @param first  the first
     * @param second the second
     * @return them joined
     */
    private static byte[] join(byte[] first, byte[] second)
    {
        byte[] joined = new byte[first.length + second.length];
        System.arraycopy(first, 0, joined, 0, first.length);
        System.arraycopy(second, 0, joined, first.length, second.length);
        return joined;
    }
}
