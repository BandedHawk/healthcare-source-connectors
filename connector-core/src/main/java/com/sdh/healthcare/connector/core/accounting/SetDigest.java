/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * A digest of a set of identifiers, in buckets, so that two stages' sets
 * can be compared without either sending the other its identifiers
 * (docs/PIPELINE-ACCOUNTING.md §10.3). Each identifier's SHA-256 picks one
 * of {@value #BUCKETS} buckets by its first 12 bits; a bucket keeps how many
 * identifiers it holds and the XOR of their hashes. Adding is order-free,
 * so the digest is the same however the identifiers are read.
 *
 * <p>Two digests of the same set are equal. Where they differ, only the
 * buckets that differ ({@link #differingBuckets}) need their identifiers
 * listed to name what is missing or extra.
 *
 * <p>Not thread-safe.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class SetDigest
{
    /** How many buckets. */
    public static final int BUCKETS = 4096;

    /** The bytes of a hash. */
    private static final int HASH_BYTES = 32;

    /** How many levels the Merkle tree has below its root. */
    public static final int DEPTH = 12;

    /** The bytes a bucket takes when written: its count, then its XOR. */
    private static final int BUCKET_BYTES = Long.BYTES + HASH_BYTES;

    /** How many identifiers each bucket holds. */
    private final long[] counts = new long[BUCKETS];

    /** Each bucket's XOR of hashes, {@value #HASH_BYTES} bytes a bucket. */
    private final byte[] xors = new byte[BUCKETS * HASH_BYTES];

    /** The hash, reused. */
    private final MessageDigest sha256;

    /** Makes an empty digest. */
    public SetDigest()
    {
        sha256 = newSha256();
    }

    /**
     * Adds an identifier.
     *
     * @param identifier the identifier: an item ID, or an item ID and its
     *                   record count as {@code <item>:<n>}
     */
    public void add(String identifier)
    {
        byte[] hash = sha256.digest(
                identifier.getBytes(StandardCharsets.UTF_8));
        int bucket = bucketOf(hash);
        counts[bucket]++;
        int base = bucket * HASH_BYTES;
        for (int position = 0; position < HASH_BYTES; position++)
        {
            xors[base + position] ^= hash[position];
        }
    }

    /**
     * The bucket an identifier falls in.
     *
     * @param identifier the identifier
     * @return its bucket, from 0 to {@value #BUCKETS} - 1
     */
    public static int bucket(String identifier)
    {
        return bucketOf(newSha256().digest(
                identifier.getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * How many identifiers the digest holds.
     *
     * @return the count
     */
    public long size()
    {
        long total = 0;
        for (long count : counts)
        {
            total += count;
        }
        return total;
    }

    /**
     * The buckets in which this digest and another differ.
     *
     * @param other the other digest
     * @return the bucket numbers, in order; empty if the sets are equal
     */
    public List<Integer> differingBuckets(SetDigest other)
    {
        List<Integer> differing = new ArrayList<>();
        for (int bucket = 0; bucket < BUCKETS; bucket++)
        {
            int base = bucket * HASH_BYTES;
            if (counts[bucket] != other.counts[bucket]
                    || !Arrays.equals(xors, base, base + HASH_BYTES,
                            other.xors, base, base + HASH_BYTES))
            {
                differing.add(bucket);
            }
        }
        return differing;
    }

    /**
     * The root of a Merkle tree over the buckets (docs/PIPELINE-ACCOUNTING.md
     * §3): a leaf is the SHA-256 of {@code 0x00}, the bucket's number in two
     * bytes, its count and its XOR; a node the SHA-256 of {@code 0x01} and
     * its two children. Equal sets have equal roots, and one identifier's
     * presence is shown by its bucket's identifiers and
     * {@link #merklePath(int)}, without the rest.
     *
     * @return the root, {@value #HASH_BYTES} bytes
     */
    public byte[] merkleRoot()
    {
        byte[][] level = leaves();
        while (level.length > 1)
        {
            level = parents(level);
        }
        return level[0];
    }

    /**
     * The sibling hashes from a bucket's leaf to the root, leaf first: with
     * the bucket's leaf, they give {@link #merkleRoot()}
     * ({@link #verify}).
     *
     * @param bucket the bucket, from 0 to {@value #BUCKETS} - 1
     * @return the {@value #DEPTH} siblings
     * @throws IllegalArgumentException if there is no such bucket
     */
    public List<byte[]> merklePath(int bucket)
    {
        if (bucket < 0 || bucket >= BUCKETS)
        {
            throw new IllegalArgumentException("No such bucket");
        }
        List<byte[]> path = new ArrayList<>(DEPTH);
        byte[][] level = leaves();
        int index = bucket;
        while (level.length > 1)
        {
            path.add(level[index ^ 1]);
            level = parents(level);
            index >>>= 1;
        }
        return path;
    }

    /**
     * Whether a bucket, as recounted from its identifiers, and its path
     * give a root.
     *
     * @param root   the root kept
     * @param bucket the bucket
     * @param count  how many identifiers it holds
     * @param xor    the XOR of their hashes, {@value #HASH_BYTES} bytes
     * @param path   its siblings, leaf first
     * @return whether they give the root
     */
    public static boolean verify(byte[] root, int bucket, long count,
            byte[] xor, List<byte[]> path)
    {
        MessageDigest sha256 = newSha256();
        byte[] hash = leaf(sha256, bucket, count, xor, 0);
        int index = bucket;
        for (byte[] sibling : path)
        {
            hash = (index & 1) == 0 ? node(sha256, hash, sibling)
                    : node(sha256, sibling, hash);
            index >>>= 1;
        }
        return MessageDigest.isEqual(root, hash);
    }

    /**
     * A bucket's count.
     *
     * @param bucket the bucket
     * @return how many identifiers it holds
     */
    public long count(int bucket)
    {
        return counts[bucket];
    }

    /**
     * A bucket's XOR of hashes.
     *
     * @param bucket the bucket
     * @return a copy, {@value #HASH_BYTES} bytes
     */
    public byte[] xor(int bucket)
    {
        return Arrays.copyOfRange(xors, bucket * HASH_BYTES,
                (bucket + 1) * HASH_BYTES);
    }

    /**
     * The tree's leaves, one a bucket.
     *
     * @return the leaves
     */
    private byte[][] leaves()
    {
        byte[][] leaves = new byte[BUCKETS][];
        for (int bucket = 0; bucket < BUCKETS; bucket++)
        {
            leaves[bucket] = leaf(sha256, bucket, counts[bucket], xors,
                    bucket * HASH_BYTES);
        }
        return leaves;
    }

    /**
     * A leaf's hash.
     *
     * @param sha256 the hash to use
     * @param bucket the bucket
     * @param count  its count
     * @param xors   where its XOR is
     * @param offset where in {@code xors}
     * @return the hash
     */
    private static byte[] leaf(MessageDigest sha256, int bucket, long count,
            byte[] xors, int offset)
    {
        ByteBuffer buffer = ByteBuffer.allocate(1 + Short.BYTES + Long.BYTES
                + HASH_BYTES);
        buffer.put((byte) 0).putShort((short) bucket).putLong(count)
                .put(xors, offset, HASH_BYTES);
        return sha256.digest(buffer.array());
    }

    /**
     * The level above.
     *
     * @param level a level of the tree
     * @return its parents, half as many
     */
    private byte[][] parents(byte[][] level)
    {
        byte[][] parents = new byte[level.length / 2][];
        for (int index = 0; index < parents.length; index++)
        {
            parents[index] = node(sha256, level[2 * index],
                    level[2 * index + 1]);
        }
        return parents;
    }

    /**
     * A node's hash.
     *
     * @param sha256 the hash to use
     * @param left   its left child
     * @param right  its right child
     * @return the hash
     */
    private static byte[] node(MessageDigest sha256, byte[] left,
            byte[] right)
    {
        sha256.update((byte) 1);
        sha256.update(left);
        return sha256.digest(right);
    }

    /**
     * The digest as bytes, to keep: each bucket's count, then its XOR.
     *
     * @return the bytes
     */
    public byte[] toBytes()
    {
        ByteBuffer buffer = ByteBuffer.allocate(BUCKETS * BUCKET_BYTES);
        for (int bucket = 0; bucket < BUCKETS; bucket++)
        {
            buffer.putLong(counts[bucket]);
            buffer.put(xors, bucket * HASH_BYTES, HASH_BYTES);
        }
        return buffer.array();
    }

    /**
     * Reads a digest kept by {@link #toBytes}.
     *
     * @param bytes the bytes
     * @return the digest
     * @throws IllegalArgumentException if they aren't a digest's length
     */
    public static SetDigest fromBytes(byte[] bytes)
    {
        if (bytes.length != BUCKETS * BUCKET_BYTES)
        {
            throw new IllegalArgumentException("Not a set digest");
        }
        SetDigest digest = new SetDigest();
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        for (int bucket = 0; bucket < BUCKETS; bucket++)
        {
            digest.counts[bucket] = buffer.getLong();
            buffer.get(digest.xors, bucket * HASH_BYTES, HASH_BYTES);
        }
        return digest;
    }

    /**
     * The bucket of a hash: its first 12 bits.
     *
     * @param hash the SHA-256
     * @return the bucket
     */
    private static int bucketOf(byte[] hash)
    {
        return ((hash[0] & 0xFF) << 4) | ((hash[1] & 0xF0) >>> 4);
    }

    /**
     * A SHA-256 hash.
     *
     * @return the hash
     * @throws IllegalStateException if the platform has none, which every
     *                               Java platform must
     */
    private static MessageDigest newSha256()
    {
        try
        {
            return MessageDigest.getInstance("SHA-256");
        }
        catch (NoSuchAlgorithmException missing)
        {
            throw new IllegalStateException("SHA-256 is missing", missing);
        }
    }
}
