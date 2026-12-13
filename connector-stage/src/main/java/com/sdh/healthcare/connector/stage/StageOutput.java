/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

/**
 * What a stage's processor made of one record: its output, or the record
 * as it was with the error that stopped it, either of which is stored.
 *
 * @param <O>    what the processor stores
 * @param digest the output's digest, the same for the same output each
 *               time; it must cover whatever decides the output beyond
 *               the record itself, such as the converter's version or the
 *               WSTL set's digest, so that a changed output is seen as a
 *               conflict, not a duplicate (STAGES.md §6)
 * @param failed whether the record failed, and is stored as it was
 * @param value  what is stored
 * @param errorCode why it failed, for the fail store (STAGES.md §15.3);
 *               null if it passed
 * @param provenance what the stage needs to make this output's provenance
 *               again, kept on its registry row (TRANSFORM-PROVENANCE.md
 *               §3.2); null if it keeps none
 * @param errorRule the rule ID of the check that failed it, for the fail
 *               store (STAGES.md §15.9, 4a); null if it passed or no check
 *               named one
 * @param replaces   the earlier document its producer sent the record
 *                   to correct, {@code <itemId>:<seq>} (STAGES.md §15.9),
 *                   or a message link; null if none
 * @param identity   the keyed digest of the document's own identity
 *                   (STAGES.md §15.9, 4d), kept on its registry row so a
 *                   later document of the same identity can be suggested
 *                   as its producer's resend; null if it has none that
 *                   could be read
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record StageOutput<O>(String digest, boolean failed, O value,
        String errorCode, String provenance, String errorRule,
        String replaces, String identity)
{

    /**
     * An output whose document's identity isn't known.
     *
     * @param digest     its digest
     * @param failed     whether it failed
     * @param value      what was made
     * @param errorCode  why it failed; null if it passed
     * @param provenance what makes its provenance again; null if none
     * @param errorRule  the rule ID of the check that failed it; null if
     *                   none
     * @param replaces   the earlier document it corrects; null if none
     */
    public StageOutput(String digest, boolean failed, O value,
            String errorCode, String provenance, String errorRule,
            String replaces)
    {
        this(digest, failed, value, errorCode, provenance, errorRule,
                replaces, null);
    }

    /**
     * The same output, naming the earlier document it corrects and its
     * document's identity.
     *
     * @param earlier  the earlier document, or a message link; null if
     *                 none
     * @param digested the keyed digest of its document's identity; null if
     *                 none
     * @return the output
     */
    public StageOutput<O> naming(String earlier, String digested)
    {
        return new StageOutput<>(digest, failed, value, errorCode,
                provenance, errorRule, earlier, digested);
    }

    /**
     * An output that names no earlier document.
     *
     * @param digest     its digest
     * @param failed     whether it failed
     * @param value      what was made
     * @param errorCode  why it failed; null if it passed
     * @param provenance what makes its provenance again; null if none
     * @param errorRule  the rule ID of the check that failed it; null if
     *                   none
     */
    public StageOutput(String digest, boolean failed, O value,
            String errorCode, String provenance, String errorRule)
    {
        this(digest, failed, value, errorCode, provenance, errorRule, null);
    }

    /**
     * An output whose failure no check's rule named.
     *
     * @param digest     the output's digest
     * @param failed     whether the record failed
     * @param value      what is stored
     * @param errorCode  why it failed; null if it passed
     * @param provenance what the stage needs to make its provenance again;
     *                   null if it keeps none
     */
    public StageOutput(String digest, boolean failed, O value,
            String errorCode, String provenance)
    {
        this(digest, failed, value, errorCode, provenance, null);
    }

    /**
     * An output that keeps no provenance.
     *
     * @param digest    the output's digest
     * @param failed    whether the record failed
     * @param value     what is stored
     * @param errorCode why it failed; null if it passed
     */
    public StageOutput(String digest, boolean failed, O value,
            String errorCode)
    {
        this(digest, failed, value, errorCode, null);
    }

    /**
     * An output with no error code noted: a failed one is recorded in the
     * fail store as {@code STAGE_FAILED}.
     *
     * @param digest the output's digest
     * @param failed whether the record failed
     * @param value  what is stored
     */
    public StageOutput(String digest, boolean failed, O value)
    {
        this(digest, failed, value, null);
    }
}
