/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.runtime.compliance.ComplianceConfiguration.ComplianceGuard;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Keeps where a running process's data goes, and the boundary it has, for
 * the pipeline's location report, and compares the boundary with those of
 * the pipeline's other stages (docs/security/DATA-BOUNDARY.md, B1 and B6).
 *
 * <p>It writes the process's row of {@link LocationLedger} once started,
 * and every five minutes after, so a process that has gone is told from
 * one that runs. When the stages running have different boundaries, or
 * only some have one, it audits {@code compliance.boundaries_differ}, once
 * until they agree again, and the gauge {@code sdh.compliance.boundaries}
 * is above one, for an alert. It never stops the process: a new boundary
 * is set at one stage after another. Nor does the database failing: the
 * row is written the next time.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class LocationRecorder implements AutoCloseable
{

    /** A stage's own process. */
    public static final String WORKER = "worker";

    /** A stage's control API. */
    public static final String CONTROL = "control";

    /** How often the row is written. */
    static final Duration EVERY = Duration.ofMinutes(5);

    /** Logs a failed pass, by the failure's class alone. */
    private static final Logger LOG =
            LoggerFactory.getLogger(LocationRecorder.class);

    /**
     * A boundary, and when its locations were asked for.
     *
     * @param boundary the boundary and destinations
     * @param askedAt  when the provider was asked; null if it wasn't
     */
    record Located(DataBoundary boundary, Instant askedAt)
    {
    }

    /** The pipeline's rows. */
    private final LocationLedger ledger;

    /** The stage and its connector. */
    private final String scope;

    /** The part of the stage. */
    private final String part;

    /** The boundary as last asked. */
    private final Supplier<Located> located;

    /** How many boundaries the pipeline's stages have, as last read. */
    private volatile int boundaries = 1;

    /** Whether the table is known to be there. */
    private boolean made;

    /** Runs the passes; null until started. */
    private ScheduledExecutorService runner;

    /**
     * Creates the recorder, not started.
     *
     * @param ledger  the pipeline's rows
     * @param scope   the stage and its connector
     * @param part    the part of the stage
     * @param located the boundary as last asked
     */
    LocationRecorder(LocationLedger ledger, String scope, String part,
            Supplier<Located> located)
    {
        this.ledger = ledger;
        this.scope = scope;
        this.part = part;
        this.located = located;
    }

    /**
     * Starts keeping this process's locations, as the compliance guard
     * found them, in the shared control schema its settings name. Without
     * one there is nowhere to keep them, and nothing to compare with.
     *
     * @param dataSource the pipeline's database
     * @param scope      the stage and its connector, such as
     *                   {@code convert/<connector ID>}
     * @param part       {@link #WORKER} or {@link #CONTROL}
     * @return the recorder, to close before the database
     */
    public static LocationRecorder start(DataSource dataSource, String scope,
            String part)
    {
        Located first = ComplianceGuard.lastLocated();
        String schema = ComplianceGuard.sharedSchema();
        if (first == null || schema == null || schema.isBlank())
        {
            if (first != null && first.boundary().set())
            {
                LOG.warn("compliance.no_shared_schema: without {} this"
                        + " stage's boundary isn't compared with the"
                        + " others', nor its locations reported with"
                        + " theirs", LocationLedger.SCHEMA);
            }
            return new LocationRecorder(null, scope, part, () -> first);
        }
        LocationRecorder recorder = new LocationRecorder(
                new LocationLedger(dataSource, schema.strip()), scope, part,
                ComplianceGuard::lastLocated);
        recorder.start();
        return recorder;
    }

    /** Adds the gauge, and writes the row now and after each interval. */
    private void start()
    {
        Telemetry.get().gauge("sdh.compliance.boundaries", "{boundary}",
                "Different data boundaries the pipeline's running stages"
                        + " have between them, none counting as one: 1 when"
                        + " they agree", Fields.of(), () -> boundaries);
        runner = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().name("sdh-location-ledger").daemon()
                        .factory());
        runner.scheduleWithFixedDelay(this::pass, 0, EVERY.toMillis(),
                TimeUnit.MILLISECONDS);
    }

    /**
     * Writes the row once, and compares the boundaries.
     *
     * @return how many boundaries the stages running have
     */
    int pass()
    {
        try
        {
            if (!made)
            {
                ledger.createIfMissing();
                made = true;
            }
            Located now = located.get();
            ledger.put(scope, part, now.boundary(), now.askedAt());
            List<LocationLedger.Row> rows = ledger.all();
            int found = LocationLedger.boundaries(rows);
            if (found > 1 && boundaries <= 1)
            {
                List<String> own = now.boundary().allowed();
                Telemetry.get().auditWarn("compliance.boundaries_differ",
                        Fields.of(Attr.CONTROL_SCOPE, scope)
                                .with(Attr.BOUNDARY, own.isEmpty() ? "unset"
                                        : String.join(",", own))
                                .with(Attr.COUNT, found));
            }
            boundaries = found;
        }
        catch (RuntimeException failed)
        {
            LOG.warn("compliance.locations_not_kept error={}: {}",
                    failed.getClass().getSimpleName(), failed.getMessage());
        }
        return boundaries;
    }

    /** Stops writing. */
    @Override
    public void close()
    {
        if (runner != null)
        {
            runner.shutdownNow();
        }
    }
}
