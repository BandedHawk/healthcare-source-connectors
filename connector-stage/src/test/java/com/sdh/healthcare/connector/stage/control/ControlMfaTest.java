/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.control;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.security.oauth2.jwt.Jwt;

/**
 * The control API's check that a token shows a multi-factor sign-in
 * ({@code sdh.control.auth.jwt.mfa}, IDENTITY.md §3.1).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ControlMfaTest
{

    /** Creates the tests; JUnit runs each test on a new instance. */
    ControlMfaTest()
    {
    }

    /** With nothing required, any token passes. */
    @Test
    void nothingRequiredPassesAll()
    {
        assertThat(passes(Map.of(), new ControlSettings.Mfa(null, null, null,
                null)))
                .isTrue();
        assertThat(passes(Map.of(), new ControlSettings.Mfa(List.of(" "),
                List.of(), null, null))).isTrue();
    }

    /**
     * An accepted {@code amr} method among the token's passes, listed or
     * alone; a password alone, an object, or no {@code amr}, doesn't.
     */
    @Test
    void amrMethodsAreChecked()
    {
        ControlSettings.Mfa mfa = new ControlSettings.Mfa(null,
                List.of("mfa", "hwk"), null, null);

        assertThat(passes(Map.of("amr", List.of("pwd", "mfa")), mfa))
                .isTrue();
        assertThat(passes(Map.of("amr", List.of("pwd")), mfa)).isFalse();
        assertThat(passes(Map.of("amr", "mfa"), mfa)).isTrue();
        assertThat(passes(Map.of("amr", Map.of("mfa", true)), mfa))
                .isFalse();
        assertThat(passes(Map.of(), mfa)).isFalse();
    }

    /** An accepted {@code acr} value passes, and either way will do. */
    @Test
    void acrValuesAreChecked()
    {
        ControlSettings.Mfa mfa = new ControlSettings.Mfa(List.of("gold"),
                List.of("mfa"), " ", null);

        assertThat(passes(Map.of("acr", "gold"), mfa)).isTrue();
        assertThat(passes(Map.of("acr", "silver"), mfa)).isFalse();
        assertThat(passes(Map.of("acr", "silver", "amr", List.of("mfa")),
                mfa)).isTrue();
    }

    /**
     * Entra ID's authentication contexts, a list in {@code acrs}, pass
     * when one is accepted; the {@code acr} claim is then not read.
     */
    @Test
    void entraIdContextsAreChecked()
    {
        ControlSettings.Mfa mfa = new ControlSettings.Mfa(List.of("c1"),
                null, "acrs", null);

        assertThat(passes(Map.of("acrs", List.of("c2", "c1")), mfa))
                .isTrue();
        assertThat(passes(Map.of("acrs", List.of("c2")), mfa)).isFalse();
        assertThat(passes(Map.of("acr", "c1"), mfa)).isFalse();
    }

    /**
     * An {@code amr} claim of another name, such as one an Okta token
     * inline hook adds, is read in place of {@code amr}.
     */
    @Test
    void anAmrClaimMayHaveAnotherName()
    {
        ControlSettings.Mfa mfa = new ControlSettings.Mfa(null,
                List.of("mfa"), null, "session_amr");

        assertThat(passes(Map.of("session_amr", List.of("pwd", "mfa")),
                mfa)).isTrue();
        assertThat(passes(Map.of("amr", List.of("mfa")), mfa)).isFalse();
    }

    /**
     * Whether a token with these claims passes.
     *
     * @param claims the claims
     * @param mfa    what is accepted
     * @return true if it passes
     */
    private static boolean passes(Map<String, Object> claims,
            ControlSettings.Mfa mfa)
    {
        Jwt.Builder token = Jwt.withTokenValue("token").header("alg", "ES256")
                .subject("operator");
        claims.forEach(token::claim);
        return !ControlConfiguration.mfa(token.build(), mfa).hasErrors();
    }
}
