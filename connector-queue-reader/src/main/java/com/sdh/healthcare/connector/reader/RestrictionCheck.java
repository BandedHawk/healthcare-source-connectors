/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.reader;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;

/**
 * Tests a restriction once matched, before it is made active (LOCKBOX.md
 * §6.3, as Ontario Health tests each directive): the decision a reader
 * makes for a sample of the records it covers, as a reader it covers, and
 * for a record it doesn't cover. The version is decided as though active.
 * <p>
 * For a deny, each sampled record must be held back, in whole or in part,
 * by it, and the record it doesn't cover must not be. For a permit, each
 * sampled record, closed as the permit's basis closes records, must be
 * opened, and the one it doesn't cover must stay closed. The reader taken
 * is the first recipient and purpose the restriction names, or one naming
 * itself by neither, declaring {@code TREAT}. The test decides from the
 * register, as {@code QueueReader} does; what is left out of a record is
 * {@link BundleFilter}'s, tested apart.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class RestrictionCheck
{

    /** The purpose declared when the restriction names none. */
    static final String DEFAULT_PURPOSE = "TREAT";

    /** Not instantiated. */
    private RestrictionCheck()
    {
    }

    /**
     * What the test found.
     *
     * @param sampled the covered records decided
     * @param passed  how many of them were decided as the restriction asks
     * @param control whether the record it doesn't cover was decided as
     *                the restriction asks
     */
    public record Result(int sampled, int passed, boolean control)
    {

        /**
         * Whether the test passed.
         *
         * @return true if every record was decided as asked
         */
        public boolean ok()
        {
            return passed == sampled && control;
        }
    }

    /**
     * Tests a version.
     *
     * @param register connections that read the register
     * @param schema   the transform stage's schema
     * @param id       the restriction's name
     * @param version  the version
     * @param permit   true if it permits
     * @param basis    its basis's code
     * @param scope    what it covers, JSON, as kept
     * @param sample   records it covers
     * @param at       a time within its period
     * @return what the test found
     * @throws RestrictionsUnavailableException if the register can't be
     *                                          read
     */
    public static Result run(DataSource register, String schema, String id,
            int version, boolean permit, String basis, String scope,
            List<String> sample, Instant at)
    {
        JsonNode provision = Lockbox.scopeOf(scope);
        String purpose = DEFAULT_PURPOSE;
        for (JsonNode listed : provision.path("purposes"))
        {
            String text = listed.asText();
            purpose = text.substring(text.lastIndexOf('|') + 1);
            break;
        }
        List<String> identifiers = List.of();
        for (JsonNode recipient : provision.path("recipients"))
        {
            identifiers = List.of(recipient.path("identifier").asText());
            break;
        }
        boolean part2 = Lockbox.PART2_CONSENT.equals(basis);
        Lockbox lockbox = new Lockbox(register, schema, identifiers,
                purpose, part2, false, List.of(), id + "/" + version);
        String policy = !permit ? null : part2 ? Lockbox.PART2 : "NODSCLCDS";
        int passed = 0;
        for (String recordId : sample)
        {
            if (asked(lockbox.decide(recordId, policy, null, at), id,
                    version, permit, true))
            {
                passed++;
            }
        }
        // A record ID no record has: the register lists nothing for it.
        String other = "sdh-restriction-check-" + UUID.randomUUID();
        boolean control = asked(lockbox.decide(other, policy, null, at), id,
                version, permit, false);
        return new Result(sample.size(), passed, control);
    }

    /**
     * Whether a decision is the one the restriction asks of a record.
     *
     * @param decision the decision
     * @param id       the restriction's name
     * @param version  the version
     * @param permit   true if it permits
     * @param covered  whether it covers the record
     * @return true if so
     */
    private static boolean asked(Lockbox.Decision decision, String id,
            int version, boolean permit, boolean covered)
    {
        if (permit)
        {
            return covered != decision.whole();
        }
        return covered == decision.restrictions().contains(id + "/"
                + version);
    }
}
