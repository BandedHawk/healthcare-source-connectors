/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.telemetry;

import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import org.springframework.context.SmartLifecycle;

/**
 * Exports the metrics once, before the application takes any work. The
 * counters the alerts watch are started at 0 as the application is built;
 * without this the 0 waited for the first interval, up to a minute, and a
 * count in that minute was the series' first value, which Prometheus's
 * {@code increase} doesn't see. A pod started for a backlog takes work at
 * once, so its first minute isn't quiet.
 * <p>
 * The counters are read before {@link #start} returns; the export itself
 * isn't waited for, so a collector that doesn't answer delays nothing.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class FirstMetricsExport implements SmartLifecycle
{

    /** The metrics to export. */
    private final SdkMeterProvider meters;

    /** Whether the export was asked for. */
    private volatile boolean started;

    /**
     * Creates it.
     *
     * @param meters the metrics to export
     */
    FirstMetricsExport(SdkMeterProvider meters)
    {
        this.meters = meters;
    }

    /** Reads the counters and sends them. */
    @Override
    public void start()
    {
        meters.forceFlush();
        started = true;
    }

    /** Nothing to stop: the meter provider exports the rest as it closes. */
    @Override
    public void stop()
    {
        started = false;
    }

    /**
     * Whether it has started.
     *
     * @return true once the export was asked for
     */
    @Override
    public boolean isRunning()
    {
        return started;
    }

    /**
     * Before everything else that starts, the queues' readers among it.
     *
     * @return the earliest phase
     */
    @Override
    public int getPhase()
    {
        return Integer.MIN_VALUE;
    }
}
