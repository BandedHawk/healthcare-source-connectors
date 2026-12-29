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
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.convert.DurationStyle;

/**
 * Asks the provider again, each day, where a running node's buckets, keys
 * and their copies are (docs/security/DATA-BOUNDARY.md, R4): a replication
 * rule, a key's replica or an access point's route may be added while it
 * runs. What changed is audited, and the gauge
 * {@code sdh.compliance.locations} counts what is outside the boundary, or
 * isn't known, for an alert. It never stops the node; the next start
 * refuses.
 *
 * <p>When the provider doesn't answer, it is asked again within the hour.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class LocationWatch implements AutoCloseable
{

    /** How often the provider is asked again. */
    static final String INTERVAL = "sdh.compliance.location-interval";

    /** How often unless set: each day. */
    private static final Duration DAILY = Duration.ofDays(1);

    /** The shortest interval accepted. */
    private static final Duration SHORTEST = Duration.ofMinutes(1);

    /** The longest wait after the provider didn't answer. */
    private static final Duration AGAIN = Duration.ofHours(1);

    /** Logs a failed pass, with nothing of a setting's value. */
    private static final Logger LOG =
            LoggerFactory.getLogger(LocationWatch.class);

    /** Asks for the boundary, with the provider's answers. */
    private final Supplier<DataBoundary> ask;

    /** How often. */
    private final Duration interval;

    /** Whether locations that aren't known are accepted, by a waiver. */
    private final boolean waived;

    /** The boundary as last asked. */
    private volatile DataBoundary last;

    /** Each destination and place the provider told, with how it stood. */
    private Map<List<String>, String> places;

    /** Runs the passes; null until started. */
    private ScheduledExecutorService runner;

    /**
     * Creates the watch.
     *
     * @param first    the boundary as the start asked for it
     * @param ask      asks for it again
     * @param interval how often
     * @param waived   whether the {@code data-location} check is waived
     */
    LocationWatch(DataBoundary first, Supplier<DataBoundary> ask,
            Duration interval, boolean waived)
    {
        this.last = first;
        this.ask = ask;
        this.interval = interval;
        this.waived = waived;
        this.places = places(first);
    }

    /**
     * The interval set.
     *
     * @param settings the node's settings
     * @return it; a day if none is
     * @throws IllegalArgumentException if it isn't a time of a minute or
     *                                  more
     */
    static Duration interval(Map<String, String> settings)
    {
        String set = settings.getOrDefault(INTERVAL, "");
        if (set == null || set.isBlank())
        {
            return DAILY;
        }
        Duration interval;
        try
        {
            interval = DurationStyle.detectAndParse(set.strip());
        }
        catch (IllegalArgumentException malformed)
        {
            throw new IllegalArgumentException(INTERVAL
                    + " must be a time, such as 24h");
        }
        if (interval.compareTo(SHORTEST) < 0)
        {
            throw new IllegalArgumentException(INTERVAL
                    + " must be a minute or more");
        }
        return interval;
    }

    /** Adds the gauges, and asks again after each interval. */
    void start()
    {
        Telemetry telemetry = Telemetry.get();
        String about = "Destinations of the node's data outside its data"
                + " boundary that no crossing allows (outside), or whose"
                + " location isn't known (unknown)";
        telemetry.gauge("sdh.compliance.locations", "{destination}", about,
                Fields.of(Attr.OUTCOME, "outside"),
                () -> last.outside().size());
        telemetry.gauge("sdh.compliance.locations", "{destination}", about,
                Fields.of(Attr.OUTCOME, "unknown"),
                () -> waived ? 0 : last.unknown().size());
        runner = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().name("sdh-locations").daemon()
                        .factory());
        next(last.answered());
    }

    /** Stops asking. */
    @Override
    public void close()
    {
        if (runner != null)
        {
            runner.shutdownNow();
        }
    }

    /**
     * Asks once more after a wait.
     *
     * @param answered whether the provider answered the last time
     */
    private void next(boolean answered)
    {
        Duration wait = answered || interval.compareTo(AGAIN) < 0 ? interval
                : AGAIN;
        if (!runner.isShutdown())
        {
            runner.schedule(() -> next(pass()), wait.toMillis(),
                    TimeUnit.MILLISECONDS);
        }
    }

    /**
     * Asks once, and audits what changed since the last time.
     *
     * @return whether the provider answered everything
     */
    boolean pass()
    {
        try
        {
            DataBoundary now = ask.get();
            Map<List<String>, String> found = places(now);
            found.forEach((place, state) ->
            {
                if (!state.equals(places.get(place)))
                {
                    changed(place, state);
                }
            });
            if (now.answered())
            {
                places.keySet().stream()
                        .filter(place -> !found.containsKey(place))
                        .forEach(place -> changed(place, "gone"));
            }
            else
            {
                // What it didn't tell of this time may be there still.
                places.forEach(found::putIfAbsent);
            }
            places = found;
            last = now;
            return now.answered();
        }
        catch (RuntimeException failed)
        {
            LOG.warn("The data boundary's locations couldn't be asked again:"
                    + " {}", failed.getClass().getSimpleName());
            return false;
        }
    }

    /**
     * Audits a place that is new, or stands otherwise than before.
     *
     * @param place the destination and its location
     * @param state how it stands
     */
    private static void changed(List<String> place, String state)
    {
        Fields fields = Fields.of(Attr.DESTINATION, place.getFirst())
                .with(Attr.LOCATION, place.getLast())
                .with(Attr.OUTCOME, state);
        if ("outside".equals(state) || "unknown".equals(state))
        {
            Telemetry.get().auditWarn("compliance.location_changed", fields);
        }
        else
        {
            Telemetry.get().audit("compliance.location_changed", fields);
        }
    }

    /**
     * Each place the provider told of, and how it stands.
     *
     * @param boundary the boundary, with its answers
     * @return by destination and location ({@code unknown} for none):
     *         {@code inside}, {@code crossing}, {@code outside} or
     *         {@code unknown}
     */
    private static Map<List<String>, String> places(DataBoundary boundary)
    {
        Map<List<String>, String> places = new LinkedHashMap<>();
        for (DataBoundary.Destination each : boundary.destinations())
        {
            if (each.location() == null)
            {
                places.put(List.of(each.id(), "unknown"), "unknown");
            }
            else if (each.source() == DataBoundary.Source.FOUND)
            {
                places.put(List.of(each.id(), each.location().name()),
                        each.inside() ? "inside" : each.crossing() == null
                                ? "outside" : "crossing");
            }
        }
        return places;
    }
}
