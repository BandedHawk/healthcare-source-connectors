/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.telemetry;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.core.pipeline.UuidV7;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link ItemTraceIds} and {@link ItemTraceSampler}: an item's root
 * spans have the item's ID as their trace ID, no other span does, and a
 * share kept is the same items in every stage.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ItemTraceIdsTest
{

    /** Creates the tests; JUnit runs each test on a new instance. */
    ItemTraceIdsTest()
    {
    }

    /** Puts the no-op telemetry back. */
    @AfterEach
    void restore()
    {
        Telemetry.install(OpenTelemetry.noop());
    }

    /**
     * Installs telemetry that samples.
     *
     * @param sampler the sampler
     * @return the SDK, to close
     */
    private static OpenTelemetrySdk install(Sampler sampler)
    {
        OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setTracerProvider(SdkTracerProvider.builder()
                        .setSampler(sampler)
                        .setIdGenerator(new ItemTraceIds()).build())
                .build();
        Telemetry.install(sdk);
        return sdk;
    }

    /**
     * Two stages' roots of an item share its trace, even one started
     * inside another span; a span of no item, started next on the same
     * thread, has a trace of its own.
     */
    @Test
    void onlyAnItemsRootsHaveItsId()
    {
        UUID item = UUID.fromString("01a2c79f-542e-7038-9c56-fb5645001078");
        try (OpenTelemetrySdk sdk = install(Sampler.alwaysOn()))
        {
            Span group = Telemetry.get().span("land.group", Fields.of());
            Span landed;
            try (Scope ignored = group.makeCurrent())
            {
                landed = Telemetry.get().itemSpan("land.item", item,
                        Fields.of(Attr.INTAKE, "claims"));
            }
            Span split = Telemetry.get().itemSpan("ingest.item", item,
                    Fields.of());
            Span other = Telemetry.get().span("maintenance", Fields.of());

            assertThat(landed.getSpanContext().getTraceId())
                    .isEqualTo("01a2c79f542e70389c56fb5645001078")
                    .isEqualTo(split.getSpanContext().getTraceId());
            assertThat(landed.getSpanContext().getSpanId())
                    .isNotEqualTo(split.getSpanContext().getSpanId());
            assertThat(group.getSpanContext().getTraceId())
                    .isNotEqualTo(landed.getSpanContext().getTraceId());
            assertThat(other.getSpanContext().isValid()).isTrue();
            assertThat(other.getSpanContext().getTraceId())
                    .isNotEqualTo(landed.getSpanContext().getTraceId());
        }
    }

    /**
     * Sampling by ratio decides by the trace ID, so every stage keeps the
     * same items, and about the share asked for, though an item ID's
     * variant bits are fixed; so too for random trace IDs.
     */
    @Test
    void aShareKeepsTheSameItemsInEveryStage()
    {
        int kept = 0;
        int others = 0;
        try (OpenTelemetrySdk sdk = install(
                Sampler.parentBased(new ItemTraceSampler(0.1))))
        {
            for (int count = 0; count < 5000; count++)
            {
                UUID item = UuidV7.next(System.currentTimeMillis());
                boolean first = sampled(item);
                assertThat(sampled(item)).isEqualTo(first);
                kept += first ? 1 : 0;
                others += Telemetry.get().span("maintenance", Fields.of())
                        .getSpanContext().isSampled() ? 1 : 0;
            }
        }
        assertThat(kept).isBetween(400, 600);
        assertThat(others).isBetween(400, 600);
    }

    /**
     * Whether an item's root span is sampled.
     *
     * @param item the item
     * @return whether it is
     */
    private static boolean sampled(UUID item)
    {
        return Telemetry.get().itemSpan("ingest.item", item, Fields.of())
                .getSpanContext().isSampled();
    }
}
