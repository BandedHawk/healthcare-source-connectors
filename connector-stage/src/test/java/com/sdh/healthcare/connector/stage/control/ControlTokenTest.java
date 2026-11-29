/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.control;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtValidationException;
import org.springframework.security.oauth2.server.resource.InvalidBearerTokenException;

/**
 * The control API's token checks that depend on the identity provider
 * (IDENTITY-PROVIDER.md §8): the audience's claim, the roles claim's path,
 * and the class of a refusal's reason.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ControlTokenTest
{

    /** The issuer the tests' tokens name. */
    private static final String ISSUER = "https://issuer.example";

    /** The audience the tests' tokens name. */
    private static final String AUDIENCE = "sdh-control";

    /** Creates the tests; JUnit runs each test on a new instance. */
    ControlTokenTest()
    {
    }

    /**
     * {@code aud} may be a list or a single name; a Cognito access token's
     * {@code client_id} names the audience when the settings say so, and
     * an {@code aud} is then not read.
     */
    @Test
    void theAudienceIsReadFromItsClaim()
    {
        assertThat(audience(Map.of("aud", List.of("other", AUDIENCE)),
                "aud")).isTrue();
        assertThat(audience(Map.of("aud", AUDIENCE), "aud")).isTrue();
        assertThat(audience(Map.of("aud", List.of("other")), "aud"))
                .isFalse();
        assertThat(audience(Map.of("client_id", AUDIENCE), "aud"))
                .isFalse();
        assertThat(audience(Map.of("client_id", AUDIENCE), "client_id"))
                .isTrue();
        assertThat(audience(Map.of("aud", AUDIENCE), "client_id"))
                .isFalse();
    }

    /**
     * The roles claim is found by its name, a URL with dots of its own
     * among them, or else by a path into an object, such as Keycloak's
     * {@code realm_access.roles}; a path through a value that isn't an
     * object finds nothing.
     */
    @Test
    void theRolesClaimMayBeAPath()
    {
        Map<String, Object> claims = Map.of(
                "realm_access", Map.of("roles", List.of("viewers")),
                "https://example.com/roles", "operators",
                "groups", "admins");

        assertThat(roles(claims, "realm_access.roles"))
                .containsExactly("role:viewers");
        assertThat(roles(claims, "https://example.com/roles"))
                .containsExactly("role:operators");
        assertThat(roles(claims, "groups")).containsExactly("role:admins");
        assertThat(roles(claims, "groups.name")).isEmpty();
        assertThat(roles(claims, "realm_access.missing")).isEmpty();
    }

    /**
     * Each failed check is named by its reason's class, the first failed
     * check's when more than one fails; a failure no check made is named
     * by its type.
     */
    @Test
    void aRefusalNamesItsReasonsClass()
    {
        Instant now = Instant.now();
        assertThat(reason(token(ISSUER, AUDIENCE, now, now.plusSeconds(300),
                "operator", List.of("mfa")))).isNull();
        assertThat(reason(token("https://other.example", AUDIENCE, now,
                now.plusSeconds(300), "operator", List.of("mfa"))))
                .isEqualTo("issuer");
        assertThat(reason(token(ISSUER, "other", now, now.plusSeconds(300),
                "operator", List.of("mfa")))).isEqualTo("audience");
        assertThat(reason(token(ISSUER, AUDIENCE, now.minusSeconds(900),
                now.minusSeconds(600), "operator", List.of("mfa"))))
                .isEqualTo("expired");
        assertThat(reason(token(ISSUER, AUDIENCE, now,
                now.plus(Duration.ofHours(2)), "operator",
                List.of("mfa")))).isEqualTo("lifetime");
        assertThat(reason(token(ISSUER, AUDIENCE, now, now.plusSeconds(300),
                "operator", List.of("pwd")))).isEqualTo("mfa");
        assertThat(reason(token(ISSUER, AUDIENCE, now, now.plusSeconds(300),
                "bad\nname", List.of("mfa")))).isEqualTo("principal");
        assertThat(reason(token("https://other.example", "other", now,
                now.plusSeconds(300), "operator", List.of("pwd"))))
                .isEqualTo("issuer");

        assertThat(ControlConfiguration.Refusal.of(
                new InvalidBearerTokenException("unreadable")))
                .isEqualTo("signature");
    }

    /**
     * Whether a token with these claims names the audience.
     *
     * @param claims the claims
     * @param claim  the claim that names the audience
     * @return true if it does
     */
    private static boolean audience(Map<String, Object> claims,
            String claim)
    {
        Jwt.Builder token = Jwt.withTokenValue("token")
                .header("alg", "ES256").subject("operator");
        claims.forEach(token::claim);
        return !ControlConfiguration.audience(token.build(), claim,
                AUDIENCE).hasErrors();
    }

    /**
     * The authorities a roles claim gives.
     *
     * @param claims the token's claims
     * @param path   the roles claim's name or path
     * @return the authorities' names
     */
    private static List<String> roles(Map<String, Object> claims,
            String path)
    {
        return ControlConfiguration.roles(ControlConfiguration.claim(claims,
                path)).stream().map(GrantedAuthority::getAuthority)
                .toList();
    }

    /**
     * A token.
     *
     * @param issuer    the issuer it names
     * @param audience  the audience it names
     * @param issued    when it was issued
     * @param expires   when it expires
     * @param principal the caller it names
     * @param amr       its sign-in's methods
     * @return the token
     */
    private static Jwt token(String issuer, String audience, Instant issued,
            Instant expires, String principal, List<String> amr)
    {
        return Jwt.withTokenValue("token").header("alg", "ES256")
                .issuer(issuer).audience(List.of(audience))
                .issuedAt(issued).expiresAt(expires).subject(principal)
                .claim("amr", amr).build();
    }

    /**
     * The class of the reason the API's checks refuse a token for.
     *
     * @param token the token
     * @return the class; null if the token passes
     */
    private static String reason(Jwt token)
    {
        ControlSettings.Jwt jwt = new ControlSettings.Jwt(ISSUER, null,
                AUDIENCE, "aud", "sub", "groups", Duration.ofHours(1),
                new ControlSettings.Mfa(null, List.of("mfa"), null, null));
        OAuth2TokenValidatorResult result = ControlConfiguration
                .validator(jwt).validate(token);
        if (!result.hasErrors())
        {
            return null;
        }
        return ControlConfiguration.Refusal.of(
                new InvalidBearerTokenException("refused",
                        new JwtValidationException("refused",
                                result.getErrors())));
    }
}
