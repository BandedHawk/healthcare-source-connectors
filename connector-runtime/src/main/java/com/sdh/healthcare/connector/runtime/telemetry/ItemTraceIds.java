/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.telemetry;

import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import io.opentelemetry.sdk.trace.IdGenerator;

/**
 * Gives an item's root span the item's own ID as its trace ID, in every
 * stage, so they are one trace (DESIGN.md (lx)). Any other trace, and
 * every span, gets a random ID.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ItemTraceIds implements IdGenerator
{

    /** Makes the random IDs. */
    private final IdGenerator random = IdGenerator.random();

    /** Creates the generator. */
    public ItemTraceIds()
    {
    }

    /**
     * A span's ID.
     *
     * @return a random one
     */
    @Override
    public String generateSpanId()
    {
        return random.generateSpanId();
    }

    /**
     * A trace's ID, for the root span this thread is starting.
     *
     * @return the item's, if it is an item's root span; else a random one
     */
    @Override
    public String generateTraceId()
    {
        String item = Telemetry.itemTrace();
        return item == null ? random.generateTraceId() : item;
    }
}
