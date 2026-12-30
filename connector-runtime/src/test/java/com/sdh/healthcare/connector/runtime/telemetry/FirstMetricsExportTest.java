/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.telemetry;

import static org.assertj.core.api.Assertions.assertThat;

import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.data.LongPointData;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricExporter;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link FirstMetricsExport}: a counter started at 0 is exported as 0
 * before the application takes any work, so its first count is an increase.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class FirstMetricsExportTest
{

    /** Creates the tests; JUnit runs each test on a new instance. */
    FirstMetricsExportTest()
    {
    }

    /**
     * The 0 is exported at the start, not after the first interval, and
     * before every other part of the application starts.
     */
    @Test
    void exportsTheZerosBeforeAnythingIsCounted()
    {
        InMemoryMetricExporter exported = InMemoryMetricExporter.create();
        try (SdkMeterProvider meters = SdkMeterProvider.builder()
                .registerMetricReader(PeriodicMetricReader.builder(exported)
                        .setInterval(Duration.ofHours(1)).build())
                .build())
        {
            LongCounter counter = meters.get("test")
                    .counterBuilder("test.issues").build();
            counter.add(0);
            FirstMetricsExport first = new FirstMetricsExport(meters);

            first.start();
            counter.add(1);

            assertThat(first.isRunning()).isTrue();
            assertThat(first.getPhase()).isEqualTo(Integer.MIN_VALUE);
            List<Long> values = exported.getFinishedMetricItems().stream()
                    .flatMap(metric -> metric.getLongSumData().getPoints()
                            .stream())
                    .map(LongPointData::getValue).toList();
            assertThat(values).containsExactly(0L);
        }
    }
}
