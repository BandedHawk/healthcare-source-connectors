/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.control;

import com.sdh.healthcare.connector.stage.admin.ShapeCommand;
import com.sdh.healthcare.connector.stage.admin.StatedLocation;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A control API path and the operation it serves (CONTROL-API-DESIGN.md
 * §5). A request is bound into the operation's own request exactly as the
 * CLI binds its options, so the API and the CLI check the same things; a
 * route names which of the command's options it takes, so a path that
 * only reads can't be given an option that acts.
 *
 * <p>A query takes its options from the path and the query string. An
 * action takes them from the path and its JSON body, which always holds a
 * {@code reason}; what the CLI reads from standard input, the reason or a
 * corrected record, it reads from the body too ({@link Input}). A sealed
 * route (build step C4) names the caller's registered key to seal to,
 * {@code sealTo}, and its answer is a stream of sealed parts. An action
 * whose operation needs a second person (C5) is recorded to wait for one,
 * and a break-glass route's plaintext result is held for its requester.
 *
 * @param method    the HTTP method
 * @param path      the path, with {@code {name}} for a path variable
 * @param operation the operation's name, as the CLI names it
 * @param options   each of the command's options, by the path variable,
 *                  query parameter or body field that gives it
 * @param flags     each of the command's flags, by the query parameter or
 *                  body field that sets it ({@code true})
 * @param fixed     the flags always set, such as {@code status} for a
 *                  run's status
 * @param streamed  whether the result is rows streamed as JSON lines,
 *                  rather than one answer
 * @param input     what of the body the command reads in place of
 *                  standard input
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record ControlRoute(String method, String path, String operation,
        Map<String, String> options, Map<String, String> flags,
        Set<String> fixed, boolean streamed, Input input)
{

    /** The API's version prefix. */
    public static final String PREFIX = "/api/v1";

    /** The body field every action needs. */
    public static final String REASON = "reason";

    /** The body field naming the caller's key to seal a result to. */
    public static final String SEAL_TO = "sealTo";

    /** The body field a public key is given in, PEM. */
    public static final String PUBLIC_KEY = "publicKey";

    /**
     * The body field an unsigned WSTL set is given in for a fix check's
     * replay, as a {@code .tar.gz}, base64.
     */
    public static final String SET = "set";

    /**
     * The body field a signed WSTL set's signature is given in, beside
     * {@value #SET}, for read coverage with a set not yet deployed: as the
     * stage's signature file holds it, base64.
     */
    public static final String SIGNATURE = "signature";

    /** The body field the patient lookup's identifiers are given in. */
    public static final String IDENTIFIERS = "identifiers";

    /** The field holding a delivery's receipts. */
    public static final String RECEIPTS = "receipts";

    /** The field holding a FHIR {@code Consent} (LOCKBOX.md §6.2). */
    public static final String CONSENT = "consent";

    /** The body field naming the change or incident an operation is for. */
    public static final String TICKET = "ticket";

    /**
     * The body field asking a tier 0 route for tier 0x, the export form
     * (DEBUG-ACCESS.md §5.2); the API adds its sign-off's reference.
     */
    private static final Map<String, String> EXPORT = Map.of("exportForm",
            "export-form");

    /** The flag set on a break-glass route: its result is plaintext. */
    static final String PLAINTEXT = "plaintext";

    /** What of an action's body the command reads as standard input. */
    public enum Input
    {

        /** Nothing. */
        NONE,

        /** The reason, which the command keeps encrypted. */
        REASON,

        /** A public key, {@value ControlRoute#PUBLIC_KEY}, PEM. */
        PUBLIC_KEY,

        /**
         * The caller's key named by {@value ControlRoute#SEAL_TO}: the
         * result is sealed to it.
         */
        SEAL,

        /**
         * The caller's key named by {@value ControlRoute#SEAL_TO}, then
         * the identifiers looked for, {@value ControlRoute#IDENTIFIERS},
         * one a line.
         */
        SEAL_LOOKUP,

        /**
         * The caller's key named by {@value ControlRoute#SEAL_TO}, then
         * the unsigned set, {@value ControlRoute#SET}, if one is given.
         */
        SEAL_SET,

        /**
         * The caller's key named by {@value ControlRoute#SEAL_TO}, then,
         * if a set is given, its signature,
         * {@value ControlRoute#SIGNATURE}, on a line, and the set,
         * {@value ControlRoute#SET}.
         */
        SEAL_SIGNED_SET,

        /**
         * The caller's key named by {@value ControlRoute#SEAL_TO}, kept
         * with an action that waits for a second person: once approved,
         * its result, sealed to that key, is held for its requester to
         * fetch (a span's access log, ACCESS-LOG.md §6.1).
         */
        HELD_SEAL,

        /**
         * The buyer's delivery receipts, {@value ControlRoute#RECEIPTS}:
         * each a record ID, accepted or rejected, and the HTTP status, one
         * a line (PIPELINE-ACCOUNTING.md §15).
         */
        RECEIPTS,

        /**
         * A FHIR R4 {@code Consent}, {@value ControlRoute#CONSENT}, a JSON
         * object, read as the command reads it from standard input
         * (LOCKBOX.md §6.2).
         */
        CONSENT
    }

    /**
     * Whether the route takes a JSON body, with a reason: an action or a
     * sealed route.
     *
     * @return true for {@code POST} and {@code DELETE}
     */
    public boolean hasBody()
    {
        return !"GET".equals(method);
    }

    /**
     * Whether the route's answer is a result sealed to the caller's key.
     *
     * @return true for a sealed route
     */
    public boolean seals()
    {
        return input == Input.SEAL || input == Input.SEAL_LOOKUP
                || input == Input.SEAL_SET || input == Input.SEAL_SIGNED_SET;
    }

    /**
     * Whether the route acts: it needs an idempotency key, and is answered
     * once per key. A sealed route isn't: its answer, sealed parts, isn't
     * kept, and asking again reads again, audited again.
     *
     * @return true for an action
     */
    public boolean acts()
    {
        return hasBody() && !seals();
    }

    /**
     * Whether the route is a plaintext break-glass request
     * (CONTROL-API-DESIGN.md §6), whose result is held for its requester
     * once a second person approves it.
     *
     * @return true for a break-glass route
     */
    public boolean breakGlass()
    {
        return fixed.contains(PLAINTEXT);
    }

    /**
     * Whether the command's output goes to the caller, not to a file:
     * sealed parts, or a break-glass result.
     *
     * @return true for a sealed, break-glass or held sealed route
     */
    public boolean toCaller()
    {
        return seals() || breakGlass() || heldSealed();
    }

    /**
     * Whether the route is an action whose result, sealed to the caller's
     * key, is held for its requester once a second person approves it.
     *
     * @return true for such a route
     */
    public boolean heldSealed()
    {
        return input == Input.HELD_SEAL;
    }

    /**
     * The route's method and path, which name it in an operation's record.
     *
     * @return them, such as {@code POST /api/v1/audit/prune}
     */
    public String key()
    {
        return method + " " + path;
    }

    /**
     * Whether the route is one of the control API's own operations, on
     * the sealing keys or the debug cases, rather than one of the stage's
     * commands.
     *
     * @return true for the operator keys' and the debug cases' routes
     */
    public boolean own()
    {
        return operation.startsWith("operator-key")
                || operation.startsWith("debug-");
    }

    /**
     * Every route: the queries (build step C2), the actions (C3), and the
     * sealed routes and the sealing keys' (C4).
     *
     * @return them
     */
    public static List<ControlRoute> all()
    {
        List<ControlRoute> all = new ArrayList<>(queries());
        all.addAll(actions());
        all.addAll(sealed());
        all.addAll(keys());
        all.addAll(debug());
        all.addAll(overrides());
        all.addAll(restrictions());
        return all;
    }

    /**
     * The lockbox register's routes for a person's restrictions added by
     * hand (LOCKBOX.md §6.2, LB6): the transform stage's.
     *
     * @return them
     */
    public static List<ControlRoute> restrictions()
    {
        String restrictions = "/restrictions";
        return List.of(
                query(restrictions, "restrictions", Map.of("limit",
                        "limit"), Map.of()),
                query("/consent-feed", "consent-feed", Map.of("limit",
                        "limit"), Map.of()),
                action("POST", restrictions, "restriction-add", Map.of(),
                        Map.of(), Set.of(), Input.CONSENT),
                // A restriction's name, system|value, holds slashes: it
                // is given in the body.
                action("POST", restrictions + "/withdraw",
                        "restriction-withdraw", Map.of("restriction",
                                "restriction"), Map.of(), Set.of(),
                        Input.NONE),
                // Matched again: one, or all active (LOCKBOX.md §6.11).
                action("POST", restrictions + "/rematch",
                        "restriction-rematch", Map.of("restriction",
                                "restriction"), Map.of(), Set.of(),
                        Input.NONE));
    }

    /**
     * The lockbox's override grants' routes (LOCKBOX.md §6.6, LB5): the
     * transform stage's, which holds the register.
     *
     * @return them
     */
    public static List<ControlRoute> overrides()
    {
        String grants = "/restriction-overrides";
        Map<String, String> one = Map.of("overrideId", "override");
        return List.of(
                query(grants, "overrides", Map.of("unreviewed",
                        "unreviewed", "limit", "limit"), Map.of()),
                action("POST", grants, "override-request", Map.of(
                        "restriction", "restriction", "records", "records",
                        "granteeKind", "grantee-kind", "grantee", "grantee",
                        "ground", "ground", "minutes", "minutes",
                        "consentFrom", "consent-from"), Map.of(), Set.of(),
                        Input.REASON),
                action("POST", grants + "/{overrideId}/approve",
                        "override-approve", one, Map.of(), Set.of(),
                        Input.NONE),
                action("POST", grants + "/{overrideId}/reject",
                        "override-reject", one, Map.of(), Set.of(),
                        Input.NONE),
                action("POST", grants + "/{overrideId}/revoke",
                        "override-revoke", one, Map.of(), Set.of(),
                        Input.NONE),
                action("POST", grants + "/{overrideId}/review",
                        "override-review", one, Map.of(), Set.of(),
                        Input.NONE));
    }

    /**
     * The query routes (build step C2).
     *
     * @return them
     */
    public static List<ControlRoute> queries()
    {
        return List.of(
                query("/status", "status", Map.of(), Map.of()),
                query("/items/{itemId}/status", "status",
                        Map.of("itemId", "item"), Map.of()),
                query("/stuck", "stuck", Map.of("idle", "idle"), Map.of()),
                query("/drain", "drain-check", Map.of(), Map.of()),
                query("/version", "version", Map.of(), Map.of()),
                query("/control-state", "control-state", Map.of(),
                        Map.of()),
                query("/keys", "keys", Map.of(), Map.of()),
                query("/retention", "retention", Map.of(), Map.of()),
                query("/health", "health", Map.of(), Map.of()),
                query("/settings", "settings", Map.of(), Map.of()),
                query("/compliance", "compliance", Map.of(), Map.of()),
                query("/locations", "locations", Map.of(), Map.of()),
                query("/support-bundle", "support-bundle", Map.of(),
                        Map.of()),
                query("/purges", "purges", Map.of("limit", "limit"),
                        Map.of()),
                query("/restore/check", "restore-check", Map.of(), Map.of()),
                query("/failures", "failures",
                        Map.of("itemId", "item-id", "state", "state",
                                "category", "category"),
                        Map.of("all", "all")),
                query("/accounting", "accounting", Map.of("period",
                        "period", "zone", "zone", "length", "length"),
                        Map.of()),
                query("/accounting/periods", "accounting-periods",
                        Map.of("limit", "limit"), Map.of()),
                query("/accounting/periods/{period}/gold", "accounting-gold",
                        Map.of("period", "period", "zone", "zone",
                                "length", "length", "after", "after",
                                "limit", "limit"), Map.of()),
                query("/accounting/periods/{period}/buckets/{bucket}",
                        "accounting-bucket", Map.of("period", "period",
                                "bucket", "bucket", "zone", "zone",
                                "length", "length"), Map.of()),
                query("/accounting/periods/{period}", "accounting-report",
                        Map.of("period", "period"), Map.of()),
                query("/failures/waiting", "waiting",
                        Map.of("days", "days"), Map.of()),
                query("/failures/report", "producer-report",
                        Map.of("from", "from", "to", "to"),
                        Map.of("csv", "csv", "warnings", "warnings")),
                new ControlRoute("GET", PREFIX + "/reprocess-runs/{runId}",
                        "reprocess", Map.of("runId", "run"), Map.of(),
                        Set.of("status"), false, Input.NONE),
                new ControlRoute("GET", PREFIX + "/retry-runs/{runId}",
                        "retry-run", Map.of("runId", "run"), Map.of(),
                        Set.of("status"), false, Input.NONE),
                query("/audit/verify", "audit-verify",
                        Map.of("from", "from", "to", "to", "stale", "stale"),
                        Map.of("archive", "archive")),
                new ControlRoute("GET", PREFIX + "/audit/events",
                        "audit-export", Map.of("from", "from", "to", "to"),
                        Map.of(), Set.of(), true, Input.NONE));
    }

    /**
     * The action routes (build step C3), with the approved ones (C5) and
     * the pause's (C6).
     *
     * @return them
     */
    public static List<ControlRoute> actions()
    {
        Map<String, String> failure = Map.of("itemId", "item-id", "seq",
                "seq");
        return List.of(
                action("POST", "/reprocess-runs", "reprocess", Map.of(
                        "itemIds", "item-id", "seq", "seq", "madeBy",
                        "made-by", "landedFrom", "landed-from", "landedTo",
                        "landed-to", "intake", "intake"),
                        Map.of("dryRun", "dry-run"), Set.of(), Input.REASON),
                action("DELETE", "/reprocess-runs/{runId}", "reprocess",
                        Map.of("runId", "run"), Map.of(), Set.of("cancel"),
                        Input.NONE),
                action("POST", "/failures/{itemId}/{seq}/retry", "retry",
                        failure, Map.of(), Set.of(), Input.NONE),
                action("POST", "/failures/{itemId}/{seq}/decline",
                        "decline", Map.of("itemId", "item-id", "seq", "seq",
                                "category", "category"), Map.of(), Set.of(),
                        Input.REASON),
                action("POST", "/failures/{itemId}/{seq}/reopen", "reopen",
                        failure, Map.of(), Set.of(), Input.REASON),
                action("POST", "/failures/{itemId}/{seq}/resolve",
                        "resolve", Map.of("itemId", "item-id", "seq", "seq",
                                "by", "by"), Map.of(), Set.of(),
                        Input.REASON),
                action("POST", "/failures/{itemId}/{seq}/close", "close",
                        failure, Map.of(), Set.of("agreed"), Input.REASON),
                action("POST", "/retry-runs", "retry-run", Map.of("code",
                        "code", "failedBy", "failed-by", "failedFrom",
                        "failed-from", "failedTo", "failed-to", "limit",
                        "limit"), Map.of("dryRun", "dry-run"), Set.of(),
                        Input.REASON),
                action("POST", "/version/accept", "version", Map.of(),
                        Map.of(), Set.of("accept"), Input.REASON),
                action("POST", "/items/{itemId}/release", "release",
                        Map.of("itemId", "item-id"),
                        Map.of("resume", "resume", "close", "close"),
                        Set.of(), Input.REASON),
                action("POST", "/items/{itemId}/resubmit", "resubmit",
                        Map.of("itemId", "item-id"),
                        Map.of("again", "again"), Set.of(), Input.NONE),
                action("POST", "/pause", "pause", Map.of(), Map.of(),
                        Set.of(), Input.REASON),
                action("POST", "/resume", "resume", Map.of(), Map.of(),
                        Set.of(), Input.NONE),
                action("POST", "/drain", "drain", Map.of(), Map.of(),
                        Set.of(), Input.REASON),
                action("POST", "/keys/rotate", "rotate",
                        Map.of("kek", "kek"), Map.of(), Set.of(),
                        Input.NONE),
                action("POST", "/keys/rekey", "rekey",
                        Map.of("from", "from", "to", "to"), Map.of(),
                        Set.of(), Input.NONE),
                action("PUT", "/retention", "retention-set",
                        Map.of("days", "days"), Map.of("forever", "forever"),
                        Set.of(), Input.NONE),
                action("POST", "/items/{itemId}/purge", "purge",
                        Map.of("itemId", "item-id", TICKET, "ticket"),
                        Map.of(), Set.of(), Input.NONE),
                action("POST", "/erase", "erase", Map.of(TICKET, "ticket"),
                        Map.of(), Set.of(), Input.NONE),
                action("POST", "/patients/index", "patients-index",
                        Map.of("from", "from", "to", "to"), Map.of(),
                        Set.of(), Input.NONE),
                action("POST", "/restore/repair", "restore-repair",
                        Map.of(TICKET, "ticket"), Map.of(), Set.of(),
                        Input.NONE),
                action("POST", "/restore/release", "restore-release",
                        Map.of(TICKET, "ticket"), Map.of(), Set.of(),
                        Input.NONE),
                action("POST", "/accounting/periods/{period}/acknowledge",
                        "accounting-acknowledge", Map.of("period", "period",
                                TICKET, "ticket"), Map.of(), Set.of(),
                        Input.NONE),
                action("POST", "/accounting/periods/{period}/delivered",
                        "accounting-delivered", Map.of("period", "period",
                                "zone", "zone", "length", "length"),
                        Map.of(), Set.of(), Input.RECEIPTS),
                action("POST", "/accounting/periods/{period}/drill",
                        "accounting-drill", Map.of("period", "period",
                                "zone", "zone", "length", "length",
                                "itemId", "item", TICKET, "ticket"),
                        Map.of(), Set.of(), Input.NONE),
                action("POST", "/accounting/counts", "accounting-count",
                        Map.of("period", "period", "zone", "zone", "length",
                                "length", "grace", "grace", "stuck",
                                "stuck"), Map.of(), Set.of(), Input.NONE),
                action("POST", "/audit/prune", "audit-prune",
                        Map.of("before", "before"), Map.of(), Set.of(),
                        Input.NONE),
                action("POST", "/access-log/span", "access-log",
                        Map.of("from", "from", "to", "to", TICKET, "ticket",
                                "form", "form"),
                        Map.of("archive", "archive"), Set.of(),
                        Input.HELD_SEAL),
                action("POST", "/items/{itemId}/restore/plaintext",
                        "restore", Map.of("itemId", "item-id", "fromOffset",
                                "from-offset", TICKET, "ticket"),
                        Map.of("unprocessed", "unprocessed"),
                        Set.of(PLAINTEXT), Input.NONE));
    }

    /**
     * The sealed routes (build step C4), each streamed as sealed parts.
     *
     * @return them
     */
    public static List<ControlRoute> sealed()
    {
        return List.of(
                new ControlRoute("POST", PREFIX
                        + "/failures/{itemId}/{seq}/export", "export",
                        Map.of("itemId", "item-id", "seq", "seq"), Map.of(),
                        Set.of(), true, Input.SEAL),
                new ControlRoute("POST", PREFIX
                        + "/failures/{itemId}/{seq}/shape", "shape",
                        exported("itemId", "item-id", "seq", "seq"), EXPORT,
                        Set.of(), true, Input.SEAL),
                new ControlRoute("POST", PREFIX + "/items/{itemId}/coverage",
                        "coverage", exported("itemId", "item-id", "seq",
                                "seq"), EXPORT, Set.of(), true,
                        Input.SEAL_SIGNED_SET),
                new ControlRoute("POST", PREFIX + "/items/{itemId}/lineage",
                        "lineage", Map.of("itemId", "item-id", "seq", "seq",
                                "caseId", "case-id", "tier", "tier"),
                        Map.of(), Set.of(), true, Input.SEAL),
                new ControlRoute("POST", PREFIX + "/items/{itemId}/replay",
                        "replay", Map.of("itemId", "item-id", "seq", "seq",
                                "caseId", "case-id"),
                        Map.of(), Set.of(), true, Input.SEAL_SET),
                new ControlRoute("POST", PREFIX + "/failures/shape", "shape",
                        exported("from", "from", "to", "to", "errorCode",
                                "error-code"), EXPORT, Set.of(), true,
                        Input.SEAL),
                new ControlRoute("POST", PREFIX + "/items/coverage",
                        "coverage", exported("from", "from", "to", "to"),
                        EXPORT, Set.of(), true, Input.SEAL),
                new ControlRoute("POST", PREFIX + "/items/find",
                        "find-items", Map.of("from", "from", "to", "to",
                                "resource", "resource"), Map.of(), Set.of(),
                        true, Input.SEAL_LOOKUP),
                new ControlRoute("POST", PREFIX + "/audit/find",
                        "audit-find", Map.of("from", "from", "to", "to"),
                        Map.of("archive", "archive"), Set.of(), true,
                        Input.SEAL_LOOKUP),
                new ControlRoute("POST", PREFIX + "/access-log/patient",
                        "access-log", Map.of("from", "from", "to", "to",
                                "form", "form"),
                        Map.of("archive", "archive"), Set.of("patient"),
                        true, Input.SEAL_LOOKUP),
                new ControlRoute("POST", PREFIX + "/access-log/review",
                        "access-log", Map.of("from", "from", "to", "to",
                                "threshold", "threshold", "purposes",
                                "purposes"),
                        Map.of("archive", "archive"), Set.of("review"),
                        true, Input.SEAL),
                new ControlRoute("POST", PREFIX + "/patients/lookup",
                        "patients", Map.of("itemIds", "item-id", "from",
                                "from", "to", "to"), Map.of(), Set.of(),
                        true, Input.SEAL_LOOKUP),
                new ControlRoute("POST", PREFIX + "/items/{itemId}/restore",
                        "restore", Map.of("itemId", "item-id", "fromOffset",
                                "from-offset"),
                        Map.of("unprocessed", "unprocessed"), Set.of(), true,
                        Input.SEAL));
    }

    /**
     * The sealing keys' routes (build step C4): the control API's own.
     *
     * @return them
     */
    public static List<ControlRoute> keys()
    {
        return List.of(
                query("/operator-keys", "operator-keys",
                        Map.of("principal", "principal"), Map.of()),
                action("POST", "/operator-keys", "operator-key-register",
                        Map.of("principal", "principal", "expiresAt",
                                "expires"), Map.of(), Set.of(),
                        Input.PUBLIC_KEY),
                action("DELETE", "/operator-keys/{fingerprint}",
                        "operator-key-revoke",
                        Map.of("fingerprint", "fingerprint"), Map.of(),
                        Set.of(), Input.NONE));
    }

    /**
     * The debug cases' routes (DEBUG-ACCESS.md §6, §7; build step DA5):
     * the control API's own.
     *
     * @return them
     */
    public static List<ControlRoute> debug()
    {
        Map<String, String> one = Map.of("caseId", "case");
        Map<String, String> grant = Map.of("caseId", "case", "grantId",
                "grant");
        String cases = "/debug-cases";
        String grants = cases + "/{caseId}/grants";
        return List.of(
                query(cases, "debug-cases",
                        Map.of("state", "state", "limit", "limit"),
                        Map.of()),
                query(cases + "/{caseId}", "debug-case", one, Map.of()),
                action("POST", cases, "debug-case-open", Map.of(TICKET,
                        "ticket", "stages", "stage", "items", "item"),
                        Map.of(), Set.of(), Input.REASON),
                action("POST", cases + "/{caseId}/approve",
                        "debug-case-approve", one, Map.of(), Set.of(),
                        Input.NONE),
                action("POST", cases + "/{caseId}/reject",
                        "debug-case-reject", one, Map.of(), Set.of(),
                        Input.NONE),
                action("POST", cases + "/{caseId}/review",
                        "debug-case-review", one, Map.of(), Set.of(),
                        Input.NONE),
                action("POST", cases + "/{caseId}/waive", "debug-case-waive",
                        Map.of("caseId", "case", "rule", "rule"), Map.of(),
                        Set.of(), Input.REASON),
                action("POST", cases + "/{caseId}/close", "debug-case-close",
                        one, Map.of(), Set.of(), Input.NONE),
                action("POST", grants, "debug-grant-request", Map.of(
                        "caseId", "case", "grantee", "grantee", "tier",
                        "tier", "phase", "phase", "hours", "hours",
                        "granteeLocation", "grantee-location",
                        "locationBasis", StatedLocation.BASIS_OPTION),
                        Map.of(), Set.of(), Input.REASON),
                action("POST", grants + "/{grantId}/approve",
                        "debug-grant-approve", grant, Map.of(), Set.of(),
                        Input.NONE),
                action("POST", grants + "/{grantId}/reject",
                        "debug-grant-reject", grant, Map.of(), Set.of(),
                        Input.NONE),
                action("POST", grants + "/{grantId}/revoke",
                        "debug-grant-revoke", grant, Map.of(), Set.of(),
                        Input.NONE),
                action("POST", grants + "/{grantId}/attest",
                        "debug-grant-attest", grant, Map.of(), Set.of(),
                        Input.NONE));
    }

    /**
     * The options of a route that takes the export form: its own, and
     * where who gets the form is.
     *
     * @param own its own options: each path variable or body field, then
     *            its option
     * @return them, by path variable or body field
     */
    private static Map<String, String> exported(String... own)
    {
        Map<String, String> options = new LinkedHashMap<>();
        for (int at = 0; at < own.length; at += 2)
        {
            options.put(own[at], own[at + 1]);
        }
        options.put("recipientLocation", ShapeCommand.RECIPIENT);
        options.put("locationBasis", StatedLocation.BASIS_OPTION);
        return options;
    }

    /**
     * A query route, answered with one result.
     *
     * @param path      the path, after the prefix
     * @param operation the operation's name
     * @param options   its options, by parameter
     * @param flags     its flags, by parameter
     * @return the route
     */
    private static ControlRoute query(String path, String operation,
            Map<String, String> options, Map<String, String> flags)
    {
        return new ControlRoute("GET", PREFIX + path, operation, options,
                flags, Set.of(), false, Input.NONE);
    }

    /**
     * An action route.
     *
     * @param method    the HTTP method
     * @param path      the path, after the prefix
     * @param operation the operation's name
     * @param options   its options, by path variable or body field
     * @param flags     its flags, by body field
     * @param fixed     the flags always set
     * @param input     what of the body is read as standard input
     * @return the route
     */
    private static ControlRoute action(String method, String path,
            String operation, Map<String, String> options,
            Map<String, String> flags, Set<String> fixed, Input input)
    {
        return new ControlRoute(method, PREFIX + path, operation, options,
                flags, fixed, false, input);
    }
}
