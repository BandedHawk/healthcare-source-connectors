/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import java.time.Duration;
import java.time.Instant;

/**
 * Who runs an operation, and how that was proved (CONTROL-API-DESIGN.md
 * §2). From the control API, the authenticated principal; from the CLI,
 * the operator's name as given, which only the platform's audit of
 * {@code exec} proves (HIPAA.md §8.1 item 3).
 *
 * @param principal  the caller's name, recorded as {@code sdh.operator}
 * @param auth       how it was proved
 * @param signedInAt when the caller last signed in, from an OIDC token's
 *                   {@code auth_time}; null if not known
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record Caller(String principal, Auth auth, Instant signedInAt)
{

    /**
     * How recently a caller must have signed in for an act that asks them
     * to sign in again (LOCKBOX.md §6.6, L7).
     */
    public static final Duration SIGNED_IN_AGAIN = Duration.ofMinutes(5);

    /** How a caller's name was proved. */
    public enum Auth
    {

        /** Given to the CLI: self-asserted. */
        CLI,

        /** An OIDC bearer token, checked. */
        JWT,

        /** A client certificate, checked. */
        MTLS
    }

    /**
     * A caller whose last sign-in isn't known.
     *
     * @param principal the caller's name
     * @param auth      how it was proved
     */
    public Caller(String principal, Auth auth)
    {
        this(principal, auth, null);
    }

    /**
     * Whether the caller signed in again just now, as an override grant
     * on a single person's word asks: an OIDC token issued on a sign-in
     * within {@link #SIGNED_IN_AGAIN}, or a client certificate, which
     * proves its key on each connection. Never the CLI.
     *
     * @param now the time
     * @return true if so
     */
    public boolean signedInAgain(Instant now)
    {
        return switch (auth)
        {
            case MTLS -> true;
            case JWT -> signedInAt != null && !signedInAt.isAfter(now)
                    && Duration.between(signedInAt, now)
                            .compareTo(SIGNED_IN_AGAIN) <= 0;
            case CLI -> false;
        };
    }

    /**
     * The operator of a CLI run.
     *
     * @param operator the name given
     * @return the caller
     */
    public static Caller cli(String operator)
    {
        return new Caller(operator, Auth.CLI);
    }
}
