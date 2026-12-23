/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.PropertySource;
import org.springframework.core.io.FileSystemResource;

/**
 * The AWS PoC's switches ({@code deploy/aws/k8s/pipeline/settings.sh}) read
 * as the stages read them: what one appends as a further YAML document is
 * taken over the stage's file, and the rest of the file is kept.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class PocSettingsTest
{

    /** The repository's root. */
    private static final Path ROOT = Path.of("").toAbsolutePath().getParent();

    /** The stages' settings files, before {@code -application.yml}. */
    private static final List<String> STAGES =
            List.of("landing", "splitter", "convert", "transform");

    /** Where the settings are written. */
    @TempDir
    Path directory;

    /** Creates the tests; JUnit runs each test on a new instance. */
    PocSettingsTest()
    {
    }

    /**
     * With no switch set, every stage counts days, as its file says.
     *
     * @throws Exception if the settings can't be written or read
     */
    @Test
    void aDayWithNoSwitchSet() throws Exception
    {
        render(Map.of());
        for (String stage : STAGES)
        {
            AccountingSettings accounting = accounting(stage);
            assertThat(accounting.length()).as(stage)
                    .isEqualTo(Duration.ofDays(1));
            assertThat(accounting.deadline()).as(stage)
                    .isEqualTo(Duration.ofHours(24));
        }
    }

    /**
     * The close's drill: every stage counts the same hour's periods, with
     * the short deadline and grace, and keeps what no switch names; the
     * transform stage's maintenance and lockbox key are as asked.
     *
     * @throws Exception if the settings can't be written or read
     */
    @Test
    void everyStageTakesTheDrillsPeriods() throws Exception
    {
        render(Map.of("SDH_ACCOUNTING_LENGTH", "60m",
                "SDH_ACCOUNTING_DEADLINE", "30m",
                "SDH_ACCOUNTING_GRACE", "5m",
                "SDH_ACCOUNTING_INTERVAL", "2m",
                "SDH_TRANSFORM_MAINTENANCE_INTERVAL", "5m",
                "SDH_POC_PRIVACY", "1",
                "SDH_RESTRICTIONS_KEY", "restrictions-2"));
        for (String stage : STAGES)
        {
            AccountingSettings accounting = accounting(stage);
            assertThat(accounting.length()).as(stage)
                    .isEqualTo(Duration.ofHours(1));
            assertThat(accounting.deadline()).as(stage)
                    .isEqualTo(Duration.ofMinutes(30));
            assertThat(accounting.grace()).as(stage)
                    .isEqualTo(Duration.ofMinutes(5));
            assertThat(accounting.interval()).as(stage)
                    .isEqualTo(Duration.ofMinutes(2));
            assertThat(accounting.stuck()).as(stage)
                    .isEqualTo(Duration.ofHours(6));
        }
        assertThat(accounting("landing").key()).as("the accounting key")
                .isNotNull();
        Binder transform = binder("transform");
        assertThat(transform.bind("sdh.maintenance.interval", Duration.class)
                .get()).isEqualTo(Duration.ofMinutes(5));
        assertThat(transform.bind("sdh.maintenance.retention", Duration.class)
                .get()).isEqualTo(Duration.ofDays(30));
        assertThat(transform.bind("sdh.crypto.keys.restrictions-kek",
                String.class).get())
                .isEqualTo("alias/sdh-poc-poc-restrictions-2");
    }

    /**
     * Writes the stages' settings, as apply.sh does.
     *
     * @param switches the switches set
     * @throws IOException          if the script can't be run
     * @throws InterruptedException if waiting for it is interrupted
     */
    private void render(Map<String, String> switches)
            throws IOException, InterruptedException
    {
        assumeTrue(Files.isExecutable(Path.of("/usr/bin/envsubst")),
                "envsubst, which the script fills the files in with");
        ProcessBuilder script = new ProcessBuilder("bash", "-euo", "pipefail",
                "-c", ". \"$1\"; render_settings \"$2\"", "-",
                ROOT.resolve("deploy/aws/k8s/pipeline/settings.sh").toString(),
                directory.toString()).redirectErrorStream(true);
        script.environment().keySet()
                .removeIf(name -> name.startsWith("SDH_"));
        script.environment().putAll(Map.of("PIPELINE", "poc",
                "ICEBERG_PREFIX", "poc"));
        script.environment().putAll(switches);
        Process run = script.start();
        String output = new String(run.getInputStream().readAllBytes());
        assertThat(run.waitFor()).as(output).isZero();
    }

    /**
     * A stage's accounting settings, bound and checked as it does.
     *
     * @param stage the settings' file, before {@code -application.yml}
     * @return the settings
     * @throws IOException if the file can't be read
     */
    private AccountingSettings accounting(String stage) throws IOException
    {
        return binder(stage).bind("sdh.accounting", AccountingSettings.class)
                .get();
    }

    /**
     * Reads a stage's settings; a later YAML document is over an earlier.
     *
     * @param stage the settings' file, before {@code -application.yml}
     * @return what binds them
     * @throws IOException if the file can't be read
     */
    private Binder binder(String stage) throws IOException
    {
        List<PropertySource<?>> documents = new YamlPropertySourceLoader()
                .load(stage, new FileSystemResource(
                        directory.resolve(stage + "-application.yml")));
        return new Binder(ConfigurationPropertySources.from(
                documents.reversed()));
    }
}
