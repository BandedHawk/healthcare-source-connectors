/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.telemetry;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.IdGenerator;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.util.List;
import java.util.UUID;

/**
 * Keeps the spans made while it is open, with trace IDs given as the
 * stages' own generator does, {@code ItemTraceIds} of connector-runtime.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class SpanCapture implements AutoCloseable
{

    /** Keeps the spans. */
    private final InMemorySpanExporter spans = InMemorySpanExporter.create();

    /** The SDK installed. */
    private final OpenTelemetrySdk sdk;

    /** Installs the capture. */
    public SpanCapture()
    {
        IdGenerator random = IdGenerator.random();
        sdk = OpenTelemetrySdk.builder().setTracerProvider(SdkTracerProvider
                .builder().setIdGenerator(new IdGenerator()
                {
                    @Override
                    public String generateSpanId()
                    {
                        return random.generateSpanId();
                    }

                    @Override
                    public String generateTraceId()
                    {
                        String item = Telemetry.itemTrace();
                        return item == null ? random.generateTraceId()
                                : item;
                    }
                }).addSpanProcessor(SimpleSpanProcessor.create(spans))
                .build()).build();
        Telemetry.install(sdk);
    }

    /**
     * Every span ended so far.
     *
     * @return the spans, in the order they ended
     */
    public List<SpanData> all()
    {
        return spans.getFinishedSpanItems();
    }

    /**
     * The spans of an item's trace.
     *
     * @param itemId the item
     * @return the spans, in the order they ended
     */
    public List<SpanData> of(UUID itemId)
    {
        return all().stream().filter(span -> span.getTraceId()
                .equals(Telemetry.traceId(itemId))).toList();
    }

    /** Puts the no-op telemetry back. */
    @Override
    public void close()
    {
        Telemetry.install(OpenTelemetry.noop());
        sdk.close();
    }
}
