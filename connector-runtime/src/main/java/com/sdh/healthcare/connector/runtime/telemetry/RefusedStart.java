/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.telemetry;

import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.exporter.otlp.http.logs.OtlpHttpLogRecordExporter;
import io.opentelemetry.exporter.otlp.http.logs.OtlpHttpLogRecordExporterBuilder;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.logs.SdkLoggerProvider;
import io.opentelemetry.sdk.logs.export.BatchLogRecordProcessor;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.opentelemetry.autoconfigure.OpenTelemetryProperties;
import org.springframework.core.env.Environment;

/**
 * Sends the audit events of a start that is refused, before the process
 * stops. The application's own telemetry isn't made yet at that point, so
 * without this they would reach the pod's console only, and no alert.
 *
 * <p>It makes an exporter of its own from the same settings, which sends
 * audit events only, and waits {@link #WAIT} at most: a collector that
 * can't be reached doesn't change that the start is refused. The audit
 * journal isn't written: its database may be what is refused.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class RefusedStart
{

    /** The longest a refused start waits for the collector. */
    private static final Duration WAIT = Duration.ofSeconds(5);

    /** Says why nothing was sent. */
    private static final Logger LOG =
            LoggerFactory.getLogger(RefusedStart.class);

    /** Not made: a holder of static methods. */
    private RefusedStart()
    {
    }

    /**
     * Audits a refusal, to the console and, if a collector is set, to it.
     *
     * @param environment the application's environment, for the collector's
     *                    settings
     * @param events      emits the events to the telemetry it is given
     */
    public static void audit(Environment environment,
            Consumer<Telemetry> events)
    {
        SdkLoggerProvider provider = provider(environment);
        if (provider == null)
        {
            events.accept(Telemetry.get());
            return;
        }
        try
        {
            events.accept(Telemetry.install(OpenTelemetrySdk.builder()
                    .setLoggerProvider(provider).build()));
        }
        finally
        {
            // Sends what is waiting, too.
            provider.shutdown().join(WAIT.toMillis(),
                    TimeUnit.MILLISECONDS);
            Telemetry.install(OpenTelemetry.noop());
        }
    }

    /**
     * What sends the events.
     *
     * @param environment the application's environment
     * @return the provider; null if no collector is set, or its settings
     *         can't be used
     */
    private static SdkLoggerProvider provider(Environment environment)
    {
        try
        {
            Binder binder = Binder.get(environment);
            CommonSettings.Otlp otlp = binder.bind("sdh.telemetry.otlp",
                    CommonSettings.Otlp.class).orElse(null);
            if (otlp == null || otlp.endpoint() == null
                    || otlp.endpoint().isBlank())
            {
                return null;
            }
            OtlpHttpLogRecordExporterBuilder exporter =
                    OtlpHttpLogRecordExporter.builder()
                            .setEndpoint(TelemetryConfiguration.url(otlp,
                                    "/v1/logs"))
                            .setTimeout(WAIT);
            TelemetryConfiguration.headers(otlp)
                    .forEach(exporter::addHeader);
            TelemetryConfiguration.trust(otlp,
                    exporter::setTrustedCertificates);
            return SdkLoggerProvider.builder()
                    .setResource(TelemetryConfiguration.resource(environment,
                            binder.bindOrCreate("management.opentelemetry",
                                    OpenTelemetryProperties.class),
                            environment.getProperty(
                                    "sdh.telemetry.pipeline")))
                    .addLogRecordProcessor(BatchLogRecordProcessor.builder(
                            new AuditOnlyLogRecordExporter(exporter.build()))
                            .build())
                    .build();
        }
        catch (RuntimeException unusable)
        {
            LOG.warn("The refusal isn't sent to the collector: {}",
                    unusable.getClass().getSimpleName());
            return null;
        }
    }
}
