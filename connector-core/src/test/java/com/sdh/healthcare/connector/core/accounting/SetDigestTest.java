/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link SetDigest}.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class SetDigestTest
{
    /** The same set read in another order has the same digest. */
    @Test
    void theOrderDoesntMatter()
    {
        SetDigest forward = new SetDigest();
        SetDigest backward = new SetDigest();
        for (int number = 0; number < 1000; number++)
        {
            forward.add("item-" + number);
            backward.add("item-" + (999 - number));
        }

        assertThat(forward.differingBuckets(backward)).isEmpty();
        assertThat(forward.size()).isEqualTo(1000);
    }

    /**
     * A lost identifier and an extra one, with equal counts overall, show
     * as the two buckets they fall in.
     */
    @Test
    void aSwapWithEqualCountsIsFound()
    {
        SetDigest sent = new SetDigest();
        SetDigest received = new SetDigest();
        for (int number = 0; number < 1000; number++)
        {
            sent.add("item-" + number);
            received.add(number == 500 ? "item-extra" : "item-" + number);
        }

        List<Integer> differing = sent.differingBuckets(received);

        assertThat(sent.size()).isEqualTo(received.size());
        assertThat(differing).contains(SetDigest.bucket("item-500"),
                SetDigest.bucket("item-extra"));
        assertThat(differing).hasSizeLessThanOrEqualTo(2);
    }

    /** A record count that changed is a different element. */
    @Test
    void aChangedCountIsADifference()
    {
        SetDigest split = new SetDigest();
        SetDigest convert = new SetDigest();
        split.add("item-1:12");
        convert.add("item-1:11");

        assertThat(split.differingBuckets(convert)).isNotEmpty();
    }

    /** A digest kept as bytes reads back the same. */
    /** Equal sets have one root; a changed identifier changes it. */
    @Test
    void equalSetsHaveEqualMerkleRootsAndADifferenceChangesIt()
    {
        SetDigest one = digest("a", "b", "c");
        SetDigest same = digest("c", "a", "b");
        SetDigest other = digest("a", "b", "d");

        assertThat(one.merkleRoot()).hasSize(32)
                .isEqualTo(same.merkleRoot())
                .isNotEqualTo(other.merkleRoot());
        assertThat(new SetDigest().merkleRoot())
                .isEqualTo(new SetDigest().merkleRoot());
    }

    /**
     * An identifier's bucket, recounted from that bucket's identifiers, and
     * its path give the root; a wrong count or bucket doesn't.
     */
    @Test
    void aBucketAndItsPathProveAnIdentifierWithoutTheRest()
    {
        SetDigest kept = digest("a", "b", "c", "d", "e");
        byte[] root = kept.merkleRoot();
        int bucket = SetDigest.bucket("c");
        // The bucket recounted from its identifiers alone.
        SetDigest recounted = new SetDigest();
        for (String each : List.of("a", "b", "c", "d", "e"))
        {
            if (SetDigest.bucket(each) == bucket)
            {
                recounted.add(each);
            }
        }
        List<byte[]> path = kept.merklePath(bucket);

        assertThat(path).hasSize(SetDigest.DEPTH);
        assertThat(SetDigest.verify(root, bucket, recounted.count(bucket),
                recounted.xor(bucket), path)).isTrue();
        assertThat(SetDigest.verify(root, bucket,
                recounted.count(bucket) + 1, recounted.xor(bucket), path))
                .isFalse();
        assertThat(SetDigest.verify(root, bucket ^ 1,
                recounted.count(bucket), recounted.xor(bucket), path))
                .isFalse();
        assertThatThrownBy(() -> kept.merklePath(SetDigest.BUCKETS))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void roundTripsThroughBytes()
    {
        SetDigest digest = new SetDigest();
        digest.add("item-1");
        digest.add("item-2");

        SetDigest read = SetDigest.fromBytes(digest.toBytes());

        assertThat(read.differingBuckets(digest)).isEmpty();
        assertThat(read.size()).isEqualTo(2);
        assertThatThrownBy(() -> SetDigest.fromBytes(new byte[3]))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * A digest of identifiers.
     *
     * @param identifiers the identifiers
     * @return their digest
     */
    private static SetDigest digest(String... identifiers)
    {
        SetDigest digest = new SetDigest();
        for (String identifier : identifiers)
        {
            digest.add(identifier);
        }
        return digest;
    }
}
