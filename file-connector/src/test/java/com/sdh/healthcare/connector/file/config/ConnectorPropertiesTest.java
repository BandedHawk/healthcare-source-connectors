/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.file.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.runtime.compliance.ComplianceConfiguration;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.PropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;

/**
 * Tests for {@link ConnectorProperties}.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class ConnectorPropertiesTest
{

    /** Creates the tests; JUnit runs each test on a new instance. */
    ConnectorPropertiesTest()
    {
    }

    /**
     * A split option reaches the splitter by each name it may be set by,
     * and the HIPAA profile's check sees it by each too: in brackets, as
     * nested YAML and as an environment variable.
     */
    @Test
    void aSplitOptionIsReadByEveryName()
    {
        for (PropertySource<?> source : List.of(
                new MapPropertySource("brackets", Map.of(
                        "sdh.split.format", "csv",
                        "sdh.split.options[csv.header]", "true",
                        "sdh.split.options[csv.columns]", "mrn,policy")),
                new MapPropertySource("nested", Map.of(
                        "sdh.split.format", "csv",
                        "sdh.split.options.csv.header", "true",
                        "sdh.split.options.csv.columns", "mrn,policy")),
                new SystemEnvironmentPropertySource("systemEnvironment",
                        Map.of("SDH_SPLIT_FORMAT", "csv",
                                "SDH_SPLIT_OPTIONS_CSV_HEADER", "true",
                                "SDH_SPLIT_OPTIONS_CSV_COLUMNS",
                                "mrn,policy"))))
        {
            StandardEnvironment environment = new StandardEnvironment();
            environment.getPropertySources().addFirst(source);
            assertThat(Binder.get(environment)
                    .bindOrCreate("sdh", ConnectorProperties.class)
                    .split().options()).as(source.getName())
                    .containsEntry("csv.header", "true")
                    .containsEntry("csv.columns", "mrn,policy");
            assertThat(ComplianceConfiguration.settings(environment)
                    .values()).as(source.getName()).contains("mrn,policy");
        }
    }

    /**
     * Nested YAML keys bind as dotted catalog properties and split
     * options, record messages go to the stage's output, and unset
     * settings take their defaults.
     */
    @Test
    void nestedYamlKeysBindAsDottedCatalogPropertiesAndSplitOptions()
    {
        // What a YAML file like design §14 flattens to.
        Map<String, String> yaml = Map.of(
                "sdh.split.format", "csv",
                "sdh.split.options.csv.header", "true",
                "sdh.split.options.namespace", "urn:hl7-org:v3",
                "sdh.storage.catalog.type", "rest",
                "sdh.storage.catalog.s3.endpoint", "https://seaweedfs:8333",
                "sdh.storage.catalog.s3.path-style-access", "true",
                "sdh.storage.catalog.io-impl",
                "org.apache.iceberg.aws.s3.S3FileIO",
                "sdh.lease.ttl", "90s",
                "sdh.stage.output.type", "kafka",
                "sdh.stage.output.uri", "kafka:sdh.records");
        ConnectorProperties properties =
                new Binder(new MapConfigurationPropertySource(yaml))
                        .bindOrCreate("sdh", ConnectorProperties.class);
        assertThat(properties.split().options())
                .containsEntry("csv.header", "true")
                .containsEntry("namespace", "urn:hl7-org:v3");
        assertThat(properties.storage().catalog())
                .containsEntry("s3.endpoint", "https://seaweedfs:8333")
                .containsEntry("s3.path-style-access", "true")
                .containsEntry("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        assertThat(properties.lease().ttl()).isEqualTo(Duration.ofSeconds(90));
        assertThat(properties.lease().renewInterval())
                .isEqualTo(Duration.ofSeconds(15));
        assertThat(properties.storage().commit().maxRecords())
                .isEqualTo(10_000);
        assertThat(properties.queue().uri()).isEqualTo("kafka:sdh.records");
        assertThat(properties.stage().registrySchema())
                .isEqualTo("sdh_stage");
        assertThat(properties.landing().storage().namespace())
                .isEqualTo("sdh_landing");
        assertThat(properties.landing().reconcile().enabled()).isTrue();
        assertThat(properties.landing().reconcile().grace())
                .isEqualTo(Duration.ofMinutes(10));
        assertThat(properties.landing().reconcile().interval())
                .isEqualTo(Duration.ofMinutes(15));
    }

    /**
     * A pod splits one batch of four items at a time unless told
     * otherwise; with more consumers, as many batches at once, and its
     * limit covers them all.
     */
    @Test
    void splitsConcurrencyTimesConsumersItemsAtOnce()
    {
        ConnectorProperties defaults = new Binder(
                new MapConfigurationPropertySource(
                        Map.of("sdh.split.format", "ccda")))
                .bindOrCreate("sdh", ConnectorProperties.class);
        assertThat(defaults.split().concurrency()).isEqualTo(4);
        assertThat(defaults.split().consumers()).isEqualTo(1);
        assertThat(defaults.split().itemsAtOnce()).isEqualTo(4);
        assertThat(defaults.split().commit().shared()).isTrue();
        assertThat(defaults.split().commit().interval()).isZero();
        assertThat(defaults.split().commit().groupsAtOnce()).isEqualTo(1);

        ConnectorProperties more = new Binder(
                new MapConfigurationPropertySource(Map.of(
                        "sdh.split.format", "ccda",
                        "sdh.split.concurrency", "2",
                        "sdh.split.consumers", "8",
                        "sdh.split.commit.shared", "false",
                        "sdh.split.commit.interval", "1s")))
                .bindOrCreate("sdh", ConnectorProperties.class);
        assertThat(more.split().itemsAtOnce()).isEqualTo(16);
        assertThat(more.split().commit().shared()).isFalse();
        assertThat(more.split().commit().interval())
                .isEqualTo(Duration.ofSeconds(1));

        assertThatThrownBy(() -> new ConnectorProperties.Split("ccda", null,
                Map.of(), null, 4, 0, null, 64))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ConnectorProperties.Split("ccda", null,
                Map.of(), null, 4, 1, null, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(more.split().registryBatch()).isEqualTo(64);
    }

    /**
     * A pod's groups wait for the shared commit four at once when told,
     * and more than one at once is refused when the pods commit alone, or
     * fewer than one.
     */
    @Test
    void groupsAtOnceNeedTheSharedCommit()
    {
        ConnectorProperties four = new Binder(
                new MapConfigurationPropertySource(Map.of(
                        "sdh.split.format", "ccda",
                        "sdh.split.commit.groups-at-once", "4")))
                .bindOrCreate("sdh", ConnectorProperties.class);
        assertThat(four.split().commit().groupsAtOnce()).isEqualTo(4);
        assertThat(four.split().commit().shared()).isTrue();

        assertThatThrownBy(() -> new ConnectorProperties.SplitCommit(false,
                Duration.ZERO, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sdh.split.commit.shared");
        assertThatThrownBy(() -> new ConnectorProperties.SplitCommit(true,
                Duration.ZERO, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
