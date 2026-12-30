/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.telemetry;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.contract.table.RecordIssue;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The counters an alert watches start at 0, so that Prometheus's {@code
 * increase()} sees a pod's first count: the sandbox's check of 2026-12-22
 * found a pod's refused files never firing {@code SdhConsentFeedRefused},
 * each series beginning at 1 (DESIGN.md (kl)).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class AlertCountersTest
{

    /** The attribute the feed's counter is kept by. */
    private static final AttributeKey<String> OUTCOME =
            AttributeKey.stringKey("sdh.outcome");

    /** The attribute the revocation counters are kept by. */
    private static final AttributeKey<String> RESULT =
            AttributeKey.stringKey("sdh.result");

    /** The attribute the failure counters are kept by. */
    private static final AttributeKey<String> STAGE =
            AttributeKey.stringKey("sdh.stage");

    /** The attribute a failed item's counter is kept by. */
    private static final AttributeKey<String> CODE =
            AttributeKey.stringKey("sdh.error_code");

    /** Creates the tests; JUnit runs each test on a new instance. */
    AlertCountersTest()
    {
    }

    /**
     * The values a reader holds of one counter, by outcome; the stage's
     * points are kept under their stage.
     *
     * @param reader the reader
     * @param name   the counter's name
     * @param key    the attribute to key by
     * @return each point's value by that attribute
     */
    private static Map<String, Long> points(InMemoryMetricReader reader,
            String name, AttributeKey<String> key)
    {
        Map<String, Long> values = new HashMap<>();
        for (MetricData metric : reader.collectAllMetrics())
        {
            if (name.equals(metric.getName()))
            {
                metric.getLongSumData().getPoints().forEach(point -> values
                        .put(point.getAttributes().get(key),
                                point.getValue()));
            }
        }
        return values;
    }

    /**
     * Each outcome and the register's failures are there at 0 from the start,
     * and a count then adds to its own.
     */
    @Test
    void startAtZeroThenCount()
    {
        InMemoryMetricReader reader = InMemoryMetricReader.create();
        try (OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setMeterProvider(SdkMeterProvider.builder()
                        .registerMetricReader(reader).build())
                .build())
        {
            Telemetry.install(sdk);
            Telemetry.get().lockboxCountersAtZero("transform",
                    List.of("taken", "unsigned", "bad_signature"));
            Telemetry.get().consentFeedFile("unsigned");
            Map<String, Long> files = points(reader,
                    "sdh.consent_feed.files", OUTCOME);
            assertThat(files).containsEntry("taken", 0L)
                    .containsEntry("unsigned", 1L)
                    .containsEntry("bad_signature", 0L);
            assertThat(points(reader, "sdh.restrictions.unavailable", STAGE))
                    .containsEntry("transform", 0L);
        }
        finally
        {
            Telemetry.install(OpenTelemetry.noop());
        }
    }

    /**
     * The revocation and failure counters three alerts watch ({@code
     * SdhClientRevocationUnavailable}, {@code SdhCrlFetchFailing}, {@code
     * SdhFailuresRising}) are there at 0 from the start.
     */
    @Test
    void revocationAndFailuresStartAtZero()
    {
        InMemoryMetricReader reader = InMemoryMetricReader.create();
        try (OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
                .setMeterProvider(SdkMeterProvider.builder()
                        .registerMetricReader(reader).build())
                .build())
        {
            Telemetry.install(sdk);
            Telemetry telemetry = Telemetry.get();
            telemetry.revocationCountersAtZero("control");
            telemetry.failuresRecordedAtZero("convert");
            telemetry.itemsFailedAtZero("split",
                    EnumSet.allOf(ErrorCode.class));
            telemetry.crlFetched("control", "failed");
            telemetry.dutyAtZero("reconcile");
            telemetry.recordIssuesAtZero("transform", "SDH-PATIENT",
                    RecordIssue.Severity.WARNING);
            assertThat(points(reader, "sdh.records.issues",
                    AttributeKey.stringKey("sdh.rule")))
                    .containsEntry("SDH-PATIENT", 0L);
            assertThat(points(reader, "sdh.duties.runs",
                    AttributeKey.stringKey("sdh.duty")))
                    .containsEntry("reconcile", 0L);
            assertThat(points(reader, "sdh.duties.runs", RESULT))
                    .containsOnlyKeys("ok", "failed", "skipped");
            assertThat(points(reader, "sdh.tls.revocation_checks", RESULT))
                    .containsEntry("unavailable_refused", 0L)
                    .containsEntry("unavailable_allowed", 0L);
            assertThat(points(reader, "sdh.tls.crl_fetches", RESULT))
                    .containsEntry("ok", 0L).containsEntry("failed", 1L);
            assertThat(points(reader, "sdh.stage.failures", STAGE))
                    .containsEntry("convert", 0L);
            assertThat(points(reader, "sdh.items.failed", CODE))
                    .hasSize(ErrorCode.values().length)
                    .containsEntry(ErrorCode.SOURCE_READ_FAILED.toString(),
                            0L);
        }
        finally
        {
            Telemetry.install(OpenTelemetry.noop());
        }
    }
}
