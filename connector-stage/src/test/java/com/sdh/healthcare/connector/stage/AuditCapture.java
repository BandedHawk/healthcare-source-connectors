/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.runtime.telemetry.ItemTraceIds;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.logs.SdkLoggerProvider;
import io.opentelemetry.sdk.logs.data.LogRecordData;
import io.opentelemetry.sdk.logs.export.SimpleLogRecordProcessor;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.data.LongPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.testing.exporter.InMemoryLogRecordExporter;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * Captures the audit events, and the counters, of one test at a time;
 * public for the tests of the control API's package.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AuditCapture implements BeforeEachCallback, AfterEachCallback
{

    /** The prefix of every audit event's name. */
    private static final String PREFIX = "sdh.audit.";

    /** Keeps the events. */
    private InMemoryLogRecordExporter events;

    /** Keeps the spans. */
    private InMemorySpanExporter spans;

    /** Reads the counters. */
    private InMemoryMetricReader metrics;

    /** The SDK installed for the test. */
    private OpenTelemetrySdk sdk;

    /** How many times telemetry was flushed. */
    private final AtomicInteger flushes = new AtomicInteger();

    /** Creates the extension; nothing is installed until a test starts. */
    public AuditCapture()
    {
    }

    /**
     * Installs a fresh SDK.
     *
     * @param context the test's context
     */
    @Override
    public void beforeEach(ExtensionContext context)
    {
        events = InMemoryLogRecordExporter.create();
        metrics = InMemoryMetricReader.create();
        spans = InMemorySpanExporter.create();
        sdk = OpenTelemetrySdk.builder()
                .setTracerProvider(SdkTracerProvider.builder()
                        .setIdGenerator(new ItemTraceIds())
                        .addSpanProcessor(SimpleSpanProcessor.create(spans))
                        .build())
                .setLoggerProvider(SdkLoggerProvider.builder()
                        .addLogRecordProcessor(
                                SimpleLogRecordProcessor.create(events))
                        .build())
                .setMeterProvider(SdkMeterProvider.builder()
                        .registerMetricReader(metrics).build())
                .build();
        flushes.set(0);
        Telemetry.install(sdk, flushes::incrementAndGet);
    }

    /**
     * Puts the no-op telemetry back and closes the SDK.
     *
     * @param context the test's context
     */
    @Override
    public void afterEach(ExtensionContext context)
    {
        Telemetry.install(OpenTelemetry.noop());
        sdk.close();
    }

    /**
     * The spans ended so far.
     *
     * @return the spans, in the order they ended
     */
    public List<SpanData> spans()
    {
        return spans.getFinishedSpanItems();
    }

    /**
     * A counter's total so far, over all its attributes.
     *
     * @param name the counter's name, such as {@code sdh.records.stored}
     * @return its total; 0 if it was never added to
     */
    public long counter(String name)
    {
        long total = 0;
        for (MetricData metric : metrics.collectAllMetrics())
        {
            if (name.equals(metric.getName()))
            {
                for (LongPointData point : metric.getLongSumData()
                        .getPoints())
                {
                    total += point.getValue();
                }
            }
        }
        return total;
    }

    /**
     * The audit events so far, by name without the prefix, in order.
     *
     * @return the names
     */
    public List<String> names()
    {
        return events.getFinishedLogRecordItems().stream()
                .map(LogRecordData::getEventName)
                .filter(name -> name != null && name.startsWith(PREFIX))
                .map(name -> name.substring(PREFIX.length()))
                .toList();
    }

    /**
     * How many times telemetry was flushed.
     *
     * @return the count
     */
    int flushes()
    {
        return flushes.get();
    }

    /**
     * The attributes of the first audit event of a name.
     *
     * @param name the event's name, without the prefix
     * @return its attributes, by key
     * @throws AssertionError if there was no such event
     */
    public Map<String, Object> attributes(String name)
    {
        return all(name).stream().findFirst()
                .orElseThrow(() -> new AssertionError("No " + name));
    }

    /**
     * The attributes of each audit event of a name, in order.
     *
     * @param name the event's name, without the prefix
     * @return their attributes, by key
     */
    List<Map<String, Object>> all(String name)
    {
        return events.getFinishedLogRecordItems().stream()
                .filter(record -> (PREFIX + name).equals(
                        record.getEventName()))
                .map(record ->
                {
                    Map<String, Object> attributes = new LinkedHashMap<>();
                    record.getAttributes().forEach((key, value) ->
                            attributes.put(key.getKey(), value));
                    return attributes;
                })
                .toList();
    }
}
