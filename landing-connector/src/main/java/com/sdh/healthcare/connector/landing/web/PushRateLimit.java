/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.landing.web;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * Limits how often each sender may push (NETWORK.md §9): a bucket for each
 * sender, holding a tenth of a minute's pushes (at least one) and filled at
 * the minute's rate. A push finding its sender's bucket empty is turned
 * away with {@code 429}. Senders are only those already authenticated, so
 * the buckets are as many as the senders the intake accepts; a bucket left
 * full is dropped.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class PushRateLimit
{

    /** Nanoseconds in a minute. */
    private static final long MINUTE_NANOS = 60_000_000_000L;

    /** The most buckets kept before full ones are dropped. */
    private static final int MOST_BUCKETS = 10_000;

    /** Pushes a sender may make a minute; 0 for no limit. */
    private final int perMinute;

    /** The pushes a bucket holds. */
    private final double capacity;

    /** The clock, in nanoseconds. */
    private final LongSupplier clock;

    /** Each sender's bucket. */
    private final Map<String, Bucket> buckets = new ConcurrentHashMap<>();

    /**
     * A sender's bucket.
     *
     * @param tokens  the pushes it holds
     * @param at      when they were counted, in the clock's nanoseconds
     * @param limited whether its last push was turned away
     */
    private record Bucket(double tokens, long at, boolean limited)
    {
    }

    /** What a push finds. */
    enum Verdict
    {

        /** It may go ahead. */
        ALLOWED,

        /** It is turned away, the first of a run for its sender. */
        LIMITED_FIRST,

        /** It is turned away, after others of its sender's. */
        LIMITED
    }

    /**
     * Creates the limit.
     *
     * @param perMinute pushes a sender may make a minute; 0 for no limit
     * @param clock     the clock, in nanoseconds
     */
    PushRateLimit(int perMinute, LongSupplier clock)
    {
        this.perMinute = perMinute;
        this.capacity = Math.max(1, perMinute / 10.0);
        this.clock = clock;
    }

    /**
     * Takes a push from the sender's bucket.
     *
     * @param sender the authenticated sender
     * @return whether it may go ahead, and if not, whether it is the first
     *         of a run turned away
     */
    Verdict take(String sender)
    {
        if (perMinute == 0)
        {
            return Verdict.ALLOWED;
        }
        long now = clock.getAsLong();
        if (buckets.size() >= MOST_BUCKETS)
        {
            buckets.values().removeIf(bucket -> filled(bucket, now)
                    >= capacity);
        }
        Verdict[] verdict = new Verdict[1];
        buckets.compute(sender, (key, bucket) ->
        {
            double tokens = bucket == null ? capacity : filled(bucket, now);
            if (tokens >= 1)
            {
                verdict[0] = Verdict.ALLOWED;
                return new Bucket(tokens - 1, now, false);
            }
            verdict[0] = bucket.limited() ? Verdict.LIMITED
                    : Verdict.LIMITED_FIRST;
            return new Bucket(tokens, now, true);
        });
        return verdict[0];
    }

    /**
     * Seconds until the sender's bucket holds a push again.
     *
     * @param sender the sender
     * @return the seconds, at least one
     */
    long secondsUntilNext(String sender)
    {
        Bucket bucket = buckets.get(sender);
        if (bucket == null || perMinute == 0)
        {
            return 1;
        }
        double missing = Math.max(0, 1 - filled(bucket, clock.getAsLong()));
        return Math.max(1, (long) Math.ceil(missing * 60 / perMinute));
    }

    /**
     * A bucket's pushes now.
     *
     * @param bucket the bucket
     * @param now    the clock now
     * @return its pushes, at most its capacity
     */
    private double filled(Bucket bucket, long now)
    {
        double added = (double) (now - bucket.at()) * perMinute
                / MINUTE_NANOS;
        return Math.min(capacity, bucket.tokens() + added);
    }
}
