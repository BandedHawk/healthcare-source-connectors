/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.pipeline;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.core.checkpoint.Checkpoint;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import com.sdh.healthcare.connector.core.landing.LandedRefs;
import com.sdh.healthcare.connector.core.landing.RecordRef;
import com.sdh.healthcare.connector.core.landing.Replacing;
import com.sdh.healthcare.connector.core.split.ResumePoint;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link SplitMessages#resends}: what an item's resent documents
 * came to at the split stage (STAGES.md §15.9).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class SplitResendsTest
{

    /** The resent item. */
    final UUID item = UUID.randomUUID();

    /** The earlier item its documents correct. */
    final UUID earlier = UUID.randomUUID();

    /** Creates the tests; JUnit runs each test on a new instance. */
    SplitResendsTest()
    {
    }

    /**
     * The item's checkpoint, split to the end with three records.
     *
     * @return it
     */
    Checkpoint completed()
    {
        return Checkpoint.start(item, "f", "xml", 100, Instant.EPOCH)
                .committed(ResumePoint.START, 2, 2)
                .withState(Checkpoint.State.COMPLETED);
    }

    /**
     * What landing kept: documents 0, 1 and 2 each correct one of the
     * earlier item.
     *
     * @return it
     */
    LandedRefs refs()
    {
        Replacing replacing = Replacing.parse("0 " + earlier + ":41\n1 "
                + earlier + ":97\n2 " + earlier + ":63\n");
        return new LandedRefs(null, null, null, null, null, null, null,
                null, replacing.records());
    }

    /**
     * A failed resend is linked to the document it corrects; the others,
     * passed, name the documents whose failures they supersede.
     */
    @Test
    void sortsTheResendsByWhetherTheyPassed()
    {
        FailureStore.Failure failed = new FailureStore.Failure(item, 1, "r1",
                "SPLIT_FAILED", 10, "v1");
        SplitMessages.Resends resends = SplitMessages.resends(completed(),
                List.of(failed), refs());
        assertThat(resends.failed()).containsExactly(
                Map.entry(failed, earlier + ":97"));
        assertThat(resends.passed()).containsExactly(
                Map.entry(new RecordRef(earlier, 41), item + ":0"),
                Map.entry(new RecordRef(earlier, 63), item + ":2"));
    }

    /**
     * An item archiving, as its end is first sent, is split to its end as
     * a complete one is, and its resends are sorted the same.
     */
    @Test
    void sortsTheResendsOfAnItemBeingArchived()
    {
        Checkpoint archiving = completed().withState(
                Checkpoint.State.ARCHIVING);
        assertThat(SplitMessages.splitToTheEnd(archiving)).isTrue();
        assertThat(SplitMessages.resends(refs())).isTrue();
        assertThat(SplitMessages.resends(LandedRefs.NONE)).isFalse();
        assertThat(SplitMessages.resends(archiving, List.of(), refs())
                .passed()).hasSize(3);
    }

    /**
     * An item that failed as a whole, or isn't split to the end, passes
     * none of its documents.
     */
    @Test
    void passesNoneOfAnItemNotSplitToTheEnd()
    {
        FailureStore.Failure whole = new FailureStore.Failure(item,
                FailureStore.WHOLE_ITEM, null, "PARSE_ERROR", 0, "v1");
        assertThat(SplitMessages.resends(completed(), List.of(whole),
                refs()).passed()).isEmpty();
        assertThat(SplitMessages.resends(Checkpoint.start(item, "f", "xml",
                100, Instant.EPOCH), List.of(), refs()).passed()).isEmpty();
    }
}
