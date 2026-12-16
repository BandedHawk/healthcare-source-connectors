/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Watches a stage's count as it is made, for an operator's look at one
 * period (docs/PIPELINE-ACCOUNTING.md §16): it may leave one item out, as
 * if it were lost there, for a drill, and may gather the identifiers that
 * fall in one bucket of the set digests, to name what an unexplained line
 * is about. A count made under it is never kept.
 *
 * <p>Bound for the count's own thread with {@link #during}; every
 * {@link PointTally} started there reports to it.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class CountProbe
{
    /** The probe of the count being made on this thread, if any. */
    private static final ScopedValue<CountProbe> CURRENT =
            ScopedValue.newInstance();

    /** The item to leave out; null for none. */
    private final UUID hidden;
    /** The bucket to gather; -1 for none. */
    private final int bucket;
    /** What the hidden item was, at each point. */
    private final List<Element> left = new ArrayList<>();
    /** What fell in the bucket, at each point. */
    private final List<Element> found = new ArrayList<>();
    /** The points that held the hidden item. */
    private final List<String> heldAt = new ArrayList<>();

    /**
     * One identifier at one point.
     *
     * @param stage   the point
     * @param side    {@code in} or {@code out}
     * @param element the identifier: an item ID, or {@code <item>:<n>}
     * @param bucket  its bucket
     */
    public record Element(String stage, String side, String element,
            int bucket)
    {
    }

    /**
     * Makes a probe.
     *
     * @param hidden the item to leave out, or null
     * @param bucket the bucket to gather, or -1
     * @throws IllegalArgumentException if the bucket isn't one
     */
    private CountProbe(UUID hidden, int bucket)
    {
        if (bucket < -1 || bucket >= SetDigest.BUCKETS)
        {
            throw new IllegalArgumentException("A bucket is 0 to "
                    + (SetDigest.BUCKETS - 1));
        }
        this.hidden = hidden;
        this.bucket = bucket;
    }

    /**
     * A probe that leaves one item out, for a drill.
     *
     * @param item the item
     * @return the probe
     */
    public static CountProbe hiding(UUID item)
    {
        return new CountProbe(Objects.requireNonNull(item, "item"), -1);
    }

    /**
     * A probe that gathers one bucket's identifiers.
     *
     * @param bucket the bucket, 0 to {@value SetDigest#BUCKETS} - 1
     * @return the probe
     * @throws IllegalArgumentException if it isn't a bucket
     */
    public static CountProbe gathering(int bucket)
    {
        return new CountProbe(null, bucket);
    }

    /**
     * The probe bound to this thread.
     *
     * @return it, or null if none is
     */
    static CountProbe current()
    {
        return CURRENT.isBound() ? CURRENT.get() : null;
    }

    /**
     * Runs a count with this probe watching it.
     *
     * @param <T>   what the count gives
     * @param count the count
     * @return what it gave
     * @throws Exception as the count does
     */
    public <T> T during(ScopedValue.CallableOp<T, Exception> count)
            throws Exception
    {
        return ScopedValue.where(CURRENT, this).call(count);
    }

    /**
     * Looks at an item as a tally adds it.
     *
     * @param stage the point counting
     * @param item  the item
     * @return true if it is to be left out
     */
    synchronized boolean look(String stage, PointTally.Item item)
    {
        boolean hide = item.itemId().equals(hidden);
        if (hide)
        {
            heldAt.add(stage);
        }
        List<Element> into = hide ? left : found;
        note(into, hide, stage, "in", item.inElement());
        note(into, hide, stage, "out", item.outElement());
        return hide;
    }

    /**
     * Notes an identifier, if it is to be noted.
     *
     * @param into    where to
     * @param always  true to note it whatever its bucket
     * @param stage   the point
     * @param side    in or out
     * @param element the identifier; null if there is none
     */
    private void note(List<Element> into, boolean always, String stage,
            String side, String element)
    {
        if (element == null)
        {
            return;
        }
        int its = SetDigest.bucket(element);
        if (always || its == bucket)
        {
            into.add(new Element(stage, side, element, its));
        }
    }

    /**
     * What the hidden item was, at each point counted.
     *
     * @return its identifiers; empty if no point held it
     */
    public synchronized List<Element> left()
    {
        return List.copyOf(left);
    }

    /**
     * The points counted that held the hidden item.
     *
     * @return the points; empty if none did
     */
    public synchronized List<String> heldAt()
    {
        return List.copyOf(heldAt);
    }

    /**
     * What fell in the bucket, at each point counted.
     *
     * @return the identifiers
     */
    public synchronized List<Element> found()
    {
        return List.copyOf(found);
    }
}
