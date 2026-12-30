/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.telemetry;

import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.TraceId;
import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.trace.data.LinkData;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import io.opentelemetry.sdk.trace.samplers.SamplingResult;
import java.util.List;

/**
 * Keeps a share of the traces, the same ones in every stage, by trace ID.
 * OpenTelemetry's own ratio sampler takes the last 64 bits of the ID as
 * random, but the first two of those are fixed in an item's ID (a UUID's
 * variant), so under a half it would keep no item's trace at all. This one
 * leaves those two bits out.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ItemTraceSampler implements Sampler
{

    /** The bits of a UUID's last 64 that aren't its variant. */
    private static final long RANDOM_BITS = 0x3FFF_FFFF_FFFF_FFFFL;

    /** Where the last 64 bits start in a trace ID's hex. */
    private static final int LAST_HALF = 16;

    /** Decides, given an ID whose last 64 bits are random but the sign. */
    private final Sampler ratio;

    /**
     * Creates the sampler.
     *
     * @param share the share of traces to keep, from 0 to 1
     */
    public ItemTraceSampler(double share)
    {
        this.ratio = Sampler.traceIdRatioBased(share);
    }

    /**
     * Decides whether to keep a trace.
     *
     * @param parent     the parent's context
     * @param traceId    the trace's ID
     * @param name       the span's name
     * @param kind       the span's kind
     * @param attributes the span's attributes
     * @param links      the span's links
     * @return the decision
     */
    @Override
    public SamplingResult shouldSample(Context parent, String traceId,
            String name, SpanKind kind, Attributes attributes,
            List<LinkData> links)
    {
        long random = Long.parseUnsignedLong(traceId, LAST_HALF,
                traceId.length(), 16) & RANDOM_BITS;
        return ratio.shouldSample(parent, TraceId.fromLongs(1, random << 1),
                name, kind, attributes, links);
    }

    /**
     * What the sampler does.
     *
     * @return its name and share
     */
    @Override
    public String getDescription()
    {
        return "ItemTraceSampler{" + ratio.getDescription() + "}";
    }

    /**
     * As {@link #getDescription}.
     *
     * @return its name and share
     */
    @Override
    public String toString()
    {
        return getDescription();
    }
}
