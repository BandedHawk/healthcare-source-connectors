/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import java.util.Optional;
import java.util.UUID;

/**
 * The debug grants a read at tier 1 or 2 is let by (DEBUG-ACCESS.md §7,
 * build step DA6), as the control API keeps them. A stage's operation asks
 * through its {@link Invocation}; the CLI has none, so such a read is the
 * control API's alone.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public interface DebugGrants
{

    /**
     * The grant that lets a principal read an item at a stage and tier
     * now: active, naming the principal, of that tier or above, in an open
     * case whose review isn't overdue and that covers the stage and the
     * item.
     *
     * @param caseId    the case
     * @param principal who reads
     * @param tier      the tier read at: 1 or 2
     * @param stage     the stage read, as its fail store names it
     * @param itemId    the item
     * @param seq       its record; null for the item as a whole
     * @return the grant; empty if none lets it
     */
    default Optional<Access> access(UUID caseId, String principal, int tier,
            String stage, UUID itemId, Long seq)
    {
        return access(caseId, principal, tier, stage, itemId, seq, null);
    }

    /**
     * The grant that lets a principal read an item at a stage and tier
     * now, as {@link #access(UUID, String, int, String, UUID, Long)}, and
     * of one phase: a replay with an unsigned set needs a fix check's
     * (DEBUG-ACCESS.md §8.2).
     *
     * @param caseId    the case
     * @param principal who reads
     * @param tier      the tier read at: 1 or 2
     * @param stage     the stage read, as its fail store names it
     * @param itemId    the item
     * @param seq       its record; null for the item as a whole
     * @param phase     the grant's phase, such as {@code fix-check}; null
     *                  for any
     * @return the grant; empty if none lets it
     */
    Optional<Access> access(UUID caseId, String principal, int tier,
            String stage, UUID itemId, Long seq, String phase);

    /**
     * A grant that lets a read, to record each read under it.
     */
    interface Access
    {

        /**
         * The grant's case.
         *
         * @return its ID
         */
        UUID caseId();

        /**
         * The grant.
         *
         * @return its ID
         */
        UUID grantId();

        /**
         * The grant's phase.
         *
         * @return {@code diagnose}, {@code fix-check} or {@code verify}
         */
        String phase();

        /**
         * Records a read under the grant, before what is read is sent:
         * refused once the grant has ended, so nothing is read after.
         *
         * @param operation the operation that reads
         * @param itemId    the item read
         * @param seq       its record; null for the item as a whole
         * @throws RuntimeException if the grant has ended
         */
        void read(String operation, UUID itemId, Long seq);
    }
}
