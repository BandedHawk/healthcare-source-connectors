/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.audit;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * The access log's BALP form checked by the HL7 validator against FHIR R4
 * and IHE BALP 1.1.4 (ACCESS-LOG.md §6.2, AL5), offline, from the FHIR
 * package cache in the user's home ({@code ~/.fhir/packages}, holding
 * {@code ihe.iti.balp#1.1.4} and {@code hl7.fhir.r4.core#4.0.1}; another
 * release with {@code -Dsdh.validate.balp-ig=ihe.iti.balp#<version>}):
 * <ol>
 * <li>each event of {@link BalpFormTest#rows()}, as given, has no error;</li>
 * <li>a copy of each, claiming the BALP profile nearest its kind (a view
 * {@code PatientRead}, a disclosure {@code PrivacyDisclosure.Source}, a
 * change {@code PatientUpdate}, a destruction {@code PatientDelete}), has
 * no error but those that the pipeline can't meet, as ACCESS-LOG.md §6.2
 * lists them: no network address on an agent, the event's type not
 * {@code rest}, no RESTful interaction as its subtype, and no client and
 * server agents of a RESTful interaction.</li>
 * </ol>
 *
 * <p>Runs only when given the validator: {@code mvn test
 * -Dtest=BalpFormConformanceTest -Dsdh.validate.balp=<validator_cli.jar>},
 * such as the WSTL set kit's, which the transformer's build makes.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
@EnabledIfSystemProperty(named = "sdh.validate.balp", matches = ".+")
class BalpFormConformanceTest
{

    /** Where the events, the report and the log are kept. */
    static final Path OUT = Path.of("target", "balp-conformance");

    /** The BALP package the copies claim the profiles of. */
    static final String BALP = System.getProperty("sdh.validate.balp-ig",
            "ihe.iti.balp#1.1.4");

    /** BALP's profiles' base. */
    static final String PROFILES =
            "https://profiles.ihe.net/ITI/BALP/StructureDefinition/"
                    + "IHE.BasicAudit.";

    /**
     * What a copy claiming a BALP profile may lack, by the text of the
     * validator's message or its place: an agent's network, the
     * {@code rest} type, a RESTful interaction's subtype, and the client
     * and server agents of a RESTful interaction.
     */
    static final List<String> GAPS = List.of("network", "AuditEvent.type",
            "subtype:any", "agent:client", "agent:server");

    /** Reads JSON. */
    private static final ObjectMapper JSON = new ObjectMapper();

    /** Creates the test. */
    BalpFormConformanceTest()
    {
    }

    /**
     * The events as given conform to R4; copies claiming BALP's profiles
     * fail only where the pipeline can't meet them.
     *
     * @throws Exception if the validator can't be run
     */
    @Test
    void theEventsConformAndTheProfilesLackOnlyWhatIsListed()
            throws Exception
    {
        Path jar = Path.of(System.getProperty("sdh.validate.balp"));
        assertThat(jar).isRegularFile();
        Files.createDirectories(OUT);
        List<Path> given = new ArrayList<>();
        List<Path> claiming = new ArrayList<>();
        Set<String> claimed = new java.util.TreeSet<>();
        int n = 0;
        for (Map<String, Object> row : BalpFormTest.rows())
        {
            for (Map<String, Object> event : BalpForm.events(row))
            {
                n++;
                Path file = OUT.resolve("event-" + n + ".json");
                Files.writeString(file, JSON.writeValueAsString(event));
                given.add(file);
                String profile = nearest(event);
                if (profile != null)
                {
                    Map<String, Object> copy = new LinkedHashMap<>(event);
                    copy.put("meta", Map.of("profile",
                            List.of(PROFILES + profile)));
                    file = OUT.resolve("claiming-" + n + ".json");
                    Files.writeString(file, JSON.writeValueAsString(copy));
                    claiming.add(file);
                    claimed.add(profile);
                }
            }
        }
        assertThat(claimed).containsExactlyInAnyOrder("PatientRead",
                "PatientUpdate", "PatientDelete",
                "PrivacyDisclosure.Source");

        List<String> errors = errors(jar, given, "given");
        assertThat(errors).as("errors on the events as given").isEmpty();
        List<String> lacking = errors(jar, claiming, "claiming");
        assertThat(lacking).as("the copies lack something").isNotEmpty();
        assertThat(lacking).as("errors beyond the listed gaps")
                .allMatch(error -> GAPS.stream().anyMatch(error::contains));
    }

    /**
     * The BALP profile nearest an event, by its action.
     *
     * @param event the event
     * @return the profile's name; null for a stage's handling, which has
     *         none
     */
    private static String nearest(Map<String, Object> event)
    {
        if (event.get("type") instanceof Map<?, ?> type
                && "110106".equals(type.get("code")))
        {
            return "PrivacyDisclosure.Source";
        }
        return switch ((String) event.get("action"))
        {
            case "R" -> "PatientRead";
            case "U" -> "PatientUpdate";
            case "D" -> "PatientDelete";
            default -> null;
        };
    }

    /**
     * Runs the validator on files and gives its errors.
     *
     * @param jar   the validator
     * @param files the files
     * @param name  the run's name, for its report and log
     * @return each error's text and place
     * @throws Exception if it can't be run, or gives no report
     */
    private static List<String> errors(Path jar, List<Path> files, String name)
            throws Exception
    {
        Path report = OUT.resolve(name + "-report.json");
        Files.deleteIfExists(report);
        List<String> command = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java")
                        .toString(), "-jar", jar.toString()));
        files.forEach(file -> command.add(file.toAbsolutePath().toString()));
        command.addAll(List.of("-version", "4.0.1", "-tx", "n/a",
                "-no-http-access", "-ig", BALP, "-output",
                report.toString()));
        Path log = OUT.resolve(name + ".log");
        Process process = new ProcessBuilder(command).redirectErrorStream(
                true).redirectOutput(log.toFile()).start();
        assertThat(process.waitFor(10, TimeUnit.MINUTES)).isTrue();
        assertThat(report).as("the validator's report; see " + log)
                .isRegularFile();
        JsonNode root = JSON.readTree(report.toFile());
        List<JsonNode> outcomes = new ArrayList<>();
        if (root.has("entry"))
        {
            root.get("entry").forEach(entry -> outcomes.add(
                    entry.get("resource")));
        }
        else
        {
            outcomes.add(root);
        }
        assertThat(outcomes).as("an outcome for each file")
                .hasSize(files.size());
        List<String> errors = new ArrayList<>();
        for (JsonNode outcome : outcomes)
        {
            for (JsonNode issue : outcome.path("issue"))
            {
                String severity = issue.path("severity").asText();
                String text = issue.path("details").path("text").asText();
                assertThat(text).as("a claimed profile the validator has")
                        .doesNotContain("could not be found");
                if (severity.equals("error") || severity.equals("fatal"))
                {
                    errors.add(text + " at " + issue.path("expression"));
                }
            }
        }
        return errors;
    }
}
