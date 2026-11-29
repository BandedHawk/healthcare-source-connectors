/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.telemetry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.resources.Resource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.opentelemetry.autoconfigure.OpenTelemetryProperties;
import org.springframework.mock.env.MockEnvironment;

/**
 * Tests the pipeline's name in the telemetry resource
 * ({@code sdh.telemetry.pipeline}, OBSERVABILITY.md §2.2): it becomes
 * {@code service.namespace} unless OpenTelemetry's own settings give one,
 * and only a name that makes a valid namespace is accepted.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class PipelineResourceTest
{

    /** The service's name. */
    private static final AttributeKey<String> SERVICE_NAME =
            AttributeKey.stringKey("service.name");

    /** Creates the tests; JUnit runs each test on a new instance. */
    PipelineResourceTest()
    {
    }

    /** The pipeline's name is added when nothing names the namespace. */
    @Test
    void pipelineBecomesTheServiceNamespace()
    {
        Resource resource = TelemetryConfiguration.resource(
                new MockEnvironment().withProperty("spring.application.name",
                        "convert-stage"),
                new OpenTelemetryProperties(), "claims");

        assertThat(resource.getAttribute(
                TelemetryConfiguration.SERVICE_NAMESPACE)).isEqualTo("claims");
        assertThat(resource.getAttribute(SERVICE_NAME))
                .isEqualTo("convert-stage");
    }

    /** A namespace given to OpenTelemetry directly wins over the setting. */
    @Test
    void openTelemetrysOwnNamespaceWins()
    {
        OpenTelemetryProperties properties = new OpenTelemetryProperties();
        properties.getResourceAttributes().put("service.namespace", "given");

        Resource resource = TelemetryConfiguration.resource(
                new MockEnvironment(), properties, "claims");

        assertThat(resource.getAttribute(
                TelemetryConfiguration.SERVICE_NAMESPACE)).isEqualTo("given");
    }

    /** With no pipeline's name, the resource is left as it was. */
    @Test
    void noPipelineAddsNothing()
    {
        Resource base = Resource.create(Attributes.of(SERVICE_NAME, "x"));

        assertThat(TelemetryConfiguration.withPipeline(base, null))
                .isSameAs(base);
        assertThat(TelemetryConfiguration.resource(new MockEnvironment(),
                new OpenTelemetryProperties(), null).getAttribute(
                        TelemetryConfiguration.SERVICE_NAMESPACE)).isNull();
    }

    /** A blank name is none; one with spaces around it is stripped. */
    @Test
    void blankIsNoneAndSpacesAreStripped()
    {
        assertThat(telemetry("  ").pipeline()).isNull();
        assertThat(telemetry(" claims-2 ").pipeline()).isEqualTo("claims-2");
    }

    /**
     * A name that wouldn't make a valid namespace, {@code sdh-<pipeline>},
     * is refused: upper case, an underscore, a hyphen at either end, or
     * more than 59 characters.
     */
    @Test
    void namesThatMakeNoNamespaceAreRefused()
    {
        assertThat(telemetry("a".repeat(59)).pipeline()).hasSize(59);
        for (String bad : new String[] {"Claims", "claims_x", "-claims",
                "claims-", "a".repeat(60)})
        {
            assertThatThrownBy(() -> telemetry(bad))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("sdh.telemetry.pipeline");
        }
    }

    /**
     * Telemetry settings with defaults and a pipeline's name.
     *
     * @param pipeline the pipeline's name
     * @return the settings
     */
    private static CommonSettings.Telemetry telemetry(String pipeline)
    {
        return new CommonSettings.Telemetry(new CommonSettings.Otlp(null,
                null, null, null), null, true, null, pipeline);
    }
}
