/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

/**
 * What a caller must be granted to run an operation (CONTROL-API.md,
 * CONTROL-API-DESIGN.md §4). Each {@link Operation} names the permissions
 * it needs; the control API checks them against the caller's roles, as
 * the customer's settings map them. The CLI, run through {@code kubectl
 * exec}, is guarded by the platform's access control instead.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public enum Permission
{

    /** Sees the pipeline's state: never PHI, never a change. */
    PIPELINE_VIEW("pipeline.view"),

    /** Acts on the pipeline: pause, reprocess, failures, resubmit. */
    PIPELINE_OPERATE("pipeline.operate"),

    /**
     * Reads a record's tier 0 view, its shape with every value masked
     * (DEBUG-ACCESS.md §5.1): handled as PHI, so sealed to the caller's
     * registered key.
     */
    DATA_SHAPE("data.shape"),

    /**
     * Opens a debug case and asks for a grant in one (DEBUG-ACCESS.md
     * §6, §7).
     */
    DEBUG_REQUEST("debug.request"),

    /**
     * Approves a debug case or a grant, reviews, waives, attests and
     * closes a case.
     */
    DEBUG_APPROVE("debug.approve"),

    /**
     * Reads tier 1 and tier 2, only inside an active grant naming the
     * caller (DEBUG-ACCESS.md §8).
     */
    PHI_DEBUG("phi.debug"),

    /** Reads PHI, sealed to the caller's registered key. */
    PHI_EXPORT("phi.export"),

    /** Reads PHI in plaintext, with a ticket and a second person. */
    PHI_BREAK_GLASS("phi.break-glass"),

    /** Reads and checks the audit journal. */
    AUDIT_READ("audit.read"),

    /** Deletes old chains of the audit journal. */
    AUDIT_ADMIN("audit.admin"),

    /** Rotates keys and re-keys stored data. */
    KEYS_ADMIN("keys.admin"),

    /** Sets retention, purges items and erases a pipeline. */
    DATA_ADMIN("data.admin"),

    /**
     * Acknowledges a period closed with exceptions, with a ticket; with a
     * second person where it had an unexplained line
     * (PIPELINE-ACCOUNTING.md §13).
     */
    ACCOUNTING_ACKNOWLEDGE("accounting.acknowledge"),

    /**
     * Lists gold's records of a period for the buyer's loader, and takes
     * its receipts of what the buyer's FHIR server did with them
     * (PIPELINE-ACCOUNTING.md §15): for the loader's service identity only.
     */
    ACCOUNTING_DELIVER("accounting.deliver"),

    /**
     * Asks for a lockbox override grant (LOCKBOX.md §6.6): one on consent
     * or an emergency is in force at once, the caller having signed in
     * again; any other waits for a second person.
     */
    RESTRICTION_OVERRIDE("restriction.override"),

    /**
     * Approves, refuses and revokes lockbox override grants, and reviews
     * them afterwards from the custodian's review list (LOCKBOX.md §6.6):
     * the privacy official's.
     */
    RESTRICTION_REVIEW("restriction.review"),

    /**
     * Lists, adds and withdraws a person's restrictions in the lockbox's
     * register by hand, for a custodian whose consent system doesn't feed
     * the pipeline (LOCKBOX.md §6.2, L10).
     */
    CONSENT_MANAGE("consent.manage");

    /** The permission's name, as the customer's settings give it. */
    private final String key;

    /**
     * Names a permission.
     *
     * @param key its name in settings
     */
    Permission(String key)
    {
        this.key = key;
    }

    /**
     * The permission's name, as the customer's settings give it.
     *
     * @return the name, such as {@code pipeline.view}
     */
    public String key()
    {
        return key;
    }
}
