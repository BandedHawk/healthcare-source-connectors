/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.compliance;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The buyer's guide to the data boundary
 * ({@code docs/security/DATA-BOUNDARY-GUIDE.md}, D27) gives settings that
 * work: put in the reference settings where it says, each stage and its
 * control API passes.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class DataBoundaryGuideTest
{

    /** The line of the reference settings the guide's example replaces. */
    private static final String REPLACED = "  compliance: { profile: hipaa }\n";

    /** A block of settings in the guide. */
    private static final Pattern BLOCK =
            Pattern.compile("```yaml\n(.*?)```", Pattern.DOTALL);

    /** Creates the tests; JUnit runs each test on a new instance. */
    DataBoundaryGuideTest()
    {
    }

    /**
     * The example passes in the region it names, and is refused in one of
     * another country; a collector elsewhere passes with the example
     * crossing, and only then.
     *
     * @param stage the settings' file, before {@code -application.yml}
     * @throws IOException if a file can't be read
     */
    @ParameterizedTest
    @ValueSource(strings = {"landing", "splitter", "convert", "transform"})
    void givesSettingsThatPass(String stage) throws IOException
    {
        Matcher blocks = BLOCK.matcher(Files.readString(
                ReferenceConfigurationTest.ROOT.resolve(
                        "docs/security/DATA-BOUNDARY-GUIDE.md")));
        assertThat(blocks.find()).as("the example").isTrue();
        String example = blocks.group(1);
        assertThat(blocks.find()).as("the crossing").isTrue();
        String crossing = blocks.group(1);

        assertThat(boundary(stage, "ca-central-1", example, Map.of())
                .findings()).isEmpty();
        assertThat(boundary(stage, "us-east-2", example, Map.of())
                .findings()).isNotEmpty();

        Map<String, Object> outside = Map.of("sdh.telemetry.otlp.endpoint",
                "https://otlp.vendor.example");
        assertThat(boundary(stage, "ca-central-1", example, outside)
                .findings()).extracting(ComplianceRules.Finding::check)
                .containsOnly(ComplianceCheck.DATA_LOCATION);
        assertThat(boundary(stage, "ca-central-1", example + crossing,
                outside).findings()).isEmpty();
    }

    /**
     * What a stage's settings, with its control API's, say of the
     * boundary.
     *
     * @param stage    the settings' file, before {@code -application.yml}
     * @param region   the region its stores and hosts are in
     * @param example  the guide's settings
     * @param declared settings that go before the files'
     * @return it
     * @throws IOException if a file can't be read
     */
    private static DataBoundary boundary(String stage, String region,
            String example, Map<String, Object> declared) throws IOException
    {
        String text = Files.readString(ReferenceConfigurationTest.ROOT
                .resolve("deploy/reference/" + stage + "-application.yml"));
        assertThat(text).contains(REPLACED);
        Map<String, String> settings = ReferenceConfigurationTest.settings(
                filled(Files.readString(ReferenceConfigurationTest.ROOT
                        .resolve("deploy/reference/k8s/"
                                + "control-application.yml")),
                        region), Map.of());
        settings.putAll(ReferenceConfigurationTest.settings(
                filled(text.replace(REPLACED, example), region),
                declared));
        return DataBoundary.of(settings);
    }

    /**
     * Settings with their {@code ${...}} filled in, as {@code render.sh}
     * does, for a pipeline on AWS.
     *
     * @param text   the settings
     * @param region the region
     * @return a temporary file of them
     * @throws IOException if it can't be written
     */
    private static Path filled(String text, String region)
            throws IOException
    {
        return Files.writeString(Files.createTempFile("settings", ".yml"),
                text.replace("${AWS_REGION}", region)
                        .replace("${POSTGRES_HOST}", "claims.abc." + region
                                + ".rds.amazonaws.com")
                        .replace("${KAFKA_BROKERS}", "b-1.claims.abc.c2"
                                + ".kafka." + region
                                + ".amazonaws.com:9096")
                        .replace("${IDP_ISSUER_URI}",
                                "https://idp.example.org/realms/health")
                        .replaceAll("\\$\\{([A-Z][A-Z0-9_]*):?\\}", "x"));
    }
}
