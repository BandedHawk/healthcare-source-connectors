/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.telemetry;

import com.sdh.healthcare.connector.core.telemetry.Expiries;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import com.sdh.healthcare.connector.runtime.config.ConnectorSettings;
import io.micrometer.registry.otlp.OtlpConfig;
import io.micrometer.registry.otlp.OtlpHttpMetricsSender;
import io.micrometer.registry.otlp.OtlpMeterRegistry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.exporter.otlp.http.logs.OtlpHttpLogRecordExporter;
import io.opentelemetry.exporter.otlp.http.logs.OtlpHttpLogRecordExporterBuilder;
import io.opentelemetry.exporter.otlp.http.metrics.OtlpHttpMetricExporter;
import io.opentelemetry.exporter.otlp.http.metrics.OtlpHttpMetricExporterBuilder;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporterBuilder;
import io.opentelemetry.sdk.logs.export.LogRecordExporter;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.resources.ResourceBuilder;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.micrometer.metrics.autoconfigure.MeterRegistryCustomizer;
import org.springframework.boot.micrometer.tracing.opentelemetry.autoconfigure.SdkTracerProviderBuilderCustomizer;
import org.springframework.boot.opentelemetry.autoconfigure.OpenTelemetryProperties;
import org.springframework.boot.opentelemetry.autoconfigure.OpenTelemetryResourceAttributes;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

/**
 * OpenTelemetry export (design §12). Spring Boot builds the SDK from these
 * beans; its own OTLP trace and log exporters are switched off in
 * {@code application.yml}, so everything leaves through the filters here.
 * The Micrometer OTLP registry exports the JVM's metrics only, through its
 * own allow-list (§12.2).
 * <p>
 * With {@code sdh.telemetry.otlp.endpoint} unset, no exporters exist:
 * telemetry stays in the process, and audit events still go to the console
 * log.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
@Configuration
public class TelemetryConfiguration
{

    /** Created by Spring. */
    public TelemetryConfiguration()
    {
    }

    /**
     * The OTLP/HTTP URL for a signal; also used by the admin commands.
     *
     * @param otlp the export settings
     * @param path the signal's path, such as {@code /v1/logs}
     * @return the endpoint, without a trailing slash, then the path
     */
    public static String url(CommonSettings.Otlp otlp, String path)
    {
        String base = otlp.endpoint().endsWith("/")
                ? otlp.endpoint().substring(0, otlp.endpoint().length() - 1)
                : otlp.endpoint();
        return base + path;
    }

    /**
     * The headers to send with each export.
     *
     * @param otlp the export settings
     * @return the headers; empty if none are set
     */
    public static Map<String, String> headers(CommonSettings.Otlp otlp)
    {
        return otlp.headers() == null ? Map.of() : otlp.headers();
    }

    /** The resource attribute that names the pipeline. */
    static final AttributeKey<String> SERVICE_NAMESPACE =
            AttributeKey.stringKey("service.namespace");

    /**
     * What every signal says about the service: Spring Boot's resource
     * ({@code service.name}, and {@code OTEL_RESOURCE_ATTRIBUTES} and
     * {@code management.opentelemetry.resource-attributes}), with the
     * pipeline's name from {@code sdh.telemetry.pipeline} as
     * {@code service.namespace} when they give none (OBSERVABILITY.md
     * §2.2). Replaces Boot's own resource bean, which it builds the same
     * way.
     *
     * @param environment the application's environment
     * @param properties  Boot's OpenTelemetry settings
     * @param settings    the application's settings
     * @return the resource
     */
    @Bean
    Resource sdhResource(Environment environment,
            OpenTelemetryProperties properties, ConnectorSettings settings)
    {
        return resource(environment, properties,
                settings.telemetry().pipeline());
    }

    /**
     * Boot's resource, with the pipeline's name added as
     * {@link #sdhResource} describes.
     *
     * @param environment the application's environment
     * @param properties  Boot's OpenTelemetry settings
     * @param pipeline    the pipeline's name, or null
     * @return the resource
     */
    static Resource resource(Environment environment,
            OpenTelemetryProperties properties, String pipeline)
    {
        ResourceBuilder builder = Resource.builder();
        new OpenTelemetryResourceAttributes(environment,
                properties.getResourceAttributes()).applyTo(builder::put);
        return withPipeline(Resource.getDefault().merge(builder.build()),
                pipeline);
    }

    /**
     * Adds the pipeline's name as {@code service.namespace}, unless the
     * resource already has one: a name given to OpenTelemetry directly
     * wins.
     *
     * @param resource the resource so far
     * @param pipeline the pipeline's name, or null for none
     * @return the resource, with the pipeline's name if it was added
     */
    public static Resource withPipeline(Resource resource, String pipeline)
    {
        if (pipeline == null || resource.getAttribute(SERVICE_NAMESPACE)
                != null)
        {
            return resource;
        }
        return resource.merge(Resource.create(
                Attributes.of(SERVICE_NAMESPACE, pipeline)));
    }

    /**
     * Gives each item's spans the item's ID as their trace ID.
     *
     * @return the customizer
     */
    @Bean
    SdkTracerProviderBuilderCustomizer sdhItemTraceIds()
    {
        return builder -> builder.setIdGenerator(new ItemTraceIds());
    }

    /**
     * Keeps the share of traces set, in place of Boot's sampler, which
     * would keep no item's under a half ({@link ItemTraceSampler}).
     *
     * @param environment the application's environment
     * @return the sampler
     */
    @Bean
    Sampler sdhSampler(Environment environment)
    {
        return Sampler.parentBased(new ItemTraceSampler(
                environment.getProperty(
                        "management.tracing.sampling.probability",
                        Double.class, 1.0)));
    }

    /**
     * Exports spans with only allow-listed attributes.
     *
     * @param settings the application's settings
     * @return the exporter
     */
    @Bean
    @ConditionalOnProperty("sdh.telemetry.otlp.endpoint")
    SpanExporter sdhSpanExporter(ConnectorSettings settings)
    {
        CommonSettings.Otlp otlp = settings.telemetry().otlp();
        OtlpHttpSpanExporterBuilder exporter = OtlpHttpSpanExporter.builder()
                .setEndpoint(url(otlp, "/v1/traces"))
                .setTimeout(otlp.timeout());
        headers(otlp).forEach(exporter::addHeader);
        trust(otlp, exporter::setTrustedCertificates);
        return new AllowListSpanExporter(exporter.build());
    }

    /**
     * Exports audit events only, with only allow-listed attributes.
     *
     * @param settings the application's settings
     * @return the exporter
     */
    @Bean
    @ConditionalOnProperty("sdh.telemetry.otlp.endpoint")
    LogRecordExporter sdhLogRecordExporter(ConnectorSettings settings)
    {
        CommonSettings.Otlp otlp = settings.telemetry().otlp();
        OtlpHttpLogRecordExporterBuilder exporter =
                OtlpHttpLogRecordExporter.builder()
                        .setEndpoint(url(otlp, "/v1/logs"))
                        .setTimeout(otlp.timeout());
        headers(otlp).forEach(exporter::addHeader);
        trust(otlp, exporter::setTrustedCertificates);
        return new AuditOnlyLogRecordExporter(exporter.build());
    }

    /**
     * Boot builds no OpenTelemetry meter provider (its metrics go through
     * Micrometer), so metrics recorded with the OpenTelemetry API need this
     * one. Every metric attribute comes from the allow-listed
     * {@code Fields}.
     *
     * @param settings the application's settings
     * @param resource describes the service
     * @return the meter provider
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnProperty("sdh.telemetry.otlp.endpoint")
    SdkMeterProvider sdhMeterProvider(ConnectorSettings settings,
            Resource resource)
    {
        CommonSettings.Otlp otlp = settings.telemetry().otlp();
        OtlpHttpMetricExporterBuilder exporter =
                OtlpHttpMetricExporter.builder()
                        .setEndpoint(url(otlp, "/v1/metrics"))
                        .setTimeout(otlp.timeout());
        headers(otlp).forEach(exporter::addHeader);
        trust(otlp, exporter::setTrustedCertificates);
        return SdkMeterProvider.builder()
                .setResource(resource)
                .registerMetricReader(
                        PeriodicMetricReader.builder(exporter.build())
                                .setInterval(
                                        settings.telemetry().metricInterval())
                                .build())
                .build();
    }

    /**
     * The Micrometer OTLP registry's settings, from {@code sdh.telemetry}
     * (design §12.2); Boot's own, from
     * {@code management.otlp.metrics.export}, back off.
     *
     * @param settings the application's settings
     * @param resource describes the service
     * @return the registry's settings
     */
    /**
     * Gives an exporter the CAs it trusts, when they are set.
     *
     * @param otlp    the export settings
     * @param trusted the exporter's {@code setTrustedCertificates}
     */
    static void trust(CommonSettings.Otlp otlp,
            Consumer<byte[]> trusted)
    {
        byte[] pem = OtlpTrust.pem(otlp);
        if (pem != null)
        {
            trusted.accept(pem);
        }
    }

    /**
     * Sends the JVM's metrics, trusting the collector's CAs when they are
     * set; Boot's own sender, which backs off for an
     * {@code OtlpHttpMetricsSender}, isn't made.
     *
     * @param settings the application's settings
     * @return the sender
     */
    @Bean
    @ConditionalOnProperty("sdh.telemetry.otlp.endpoint")
    OtlpHttpMetricsSender sdhOtlpMetricsSender(ConnectorSettings settings)
    {
        return new OtlpHttpMetricsSender(
                OtlpTrust.sender(settings.telemetry().otlp()));
    }

    @Bean
    OtlpConfig sdhOtlpConfig(ConnectorSettings settings, Resource resource)
    {
        return JvmMetricsExport.config(settings.telemetry(), resource);
    }

    /**
     * Lets only the JVM's meters, with only the JVM's tags, into the OTLP
     * registry (design §12.2).
     *
     * @return the customizer
     */
    @Bean
    MeterRegistryCustomizer<OtlpMeterRegistry> sdhJvmMetricsOnly()
    {
        return registry -> registry.config()
                .meterFilter(JvmMetricsExport.filter());
    }

    /**
     * Exports the counters' zeros before the application takes any work.
     *
     * @param meters    the metrics
     * @param telemetry installed first, so the counters exist
     * @return what does it as the application starts
     */
    @Bean
    @ConditionalOnProperty("sdh.telemetry.otlp.endpoint")
    FirstMetricsExport sdhFirstMetricsExport(SdkMeterProvider meters,
            Telemetry telemetry)
    {
        return new FirstMetricsExport(meters);
    }

    /** The longest a flush waits for the collector. */
    private static final Duration FLUSH_WAIT = Duration.ofSeconds(2);

    /**
     * Installs the SDK for connector-core. Each application adds its own
     * gauges to the result.
     *
     * @param openTelemetry the SDK Spring Boot built
     * @param settings      the application's settings
     * @return the installed telemetry
     */
    @Bean
    Telemetry telemetry(OpenTelemetry openTelemetry,
            ConnectorSettings settings)
    {
        CommonSettings.Otlp otlp = settings.telemetry().otlp();
        Expiries.watchCertificates(Expiries.TRUSTED_CA, "collector",
                otlp == null ? null : otlp.trustedCas());
        return Telemetry.install(openTelemetry, () -> flush(openTelemetry));
    }

    /**
     * Exports the SDK's buffered audit events and metrics, waiting a short
     * while at most. Spans are left to their batches: those of a process
     * that dies are of no use without their ends.
     *
     * @param openTelemetry the SDK
     */
    static void flush(OpenTelemetry openTelemetry)
    {
        if (openTelemetry instanceof OpenTelemetrySdk sdk)
        {
            sdk.getSdkLoggerProvider().forceFlush()
                    .join(FLUSH_WAIT.toMillis(), TimeUnit.MILLISECONDS);
            sdk.getSdkMeterProvider().forceFlush()
                    .join(FLUSH_WAIT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }
}
