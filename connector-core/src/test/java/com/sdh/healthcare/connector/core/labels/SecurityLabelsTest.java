/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.labels;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * The floor of configured security labels on a record's FHIR output
 * (DS4P-TAGGING.md §5.3, build step DS2).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class SecurityLabelsTest
{

    /** Confidentiality's code system. */
    private static final String V3C = LabelCodes.CONFIDENTIALITY_SYSTEM;

    /** ActCode's. */
    private static final String ACT = LabelCodes.ACT_CODE_SYSTEM;

    /** Reads what the floor wrote. */
    private static final ObjectMapper JSON = new ObjectMapper();

    /** A Part 2 intake's floor. */
    private static final Labels PART2 = new Labels(Declaration.PART2, "R",
            new TreeSet<>(Set.of("ETH")),
            new TreeSet<>(Set.of(LabelCodes.PART2)),
            new TreeSet<>(Set.of(LabelCodes.NO_REDISCLOSURE)),
            "a Part 2 program");

    /** Created by JUnit. */
    SecurityLabelsTest()
    {
    }

    /**
     * A document labelled lower than the floor is raised: every resource's
     * confidentiality to the floor's, with its codes added; the Bundle and
     * the Composition take the high-water mark; the Bundle gets no
     * sensitivity or handling code; the row holds the high-water mark and
     * the policy codes. The labels added carry a system and no display.
     *
     * @throws Exception if the output can't be read
     */
    @Test
    void raisesADocumentLabelledLowerThanTheFloor() throws Exception
    {
        SecurityLabels.Labelled labelled =
                new SecurityLabels(PART2, null).apply(bundle("N", "N", "N"));

        assertThat(labelled.changed()).isTrue();
        assertThat(labelled.row()).isEqualTo(new RowLabels("R",
                new TreeSet<>(Set.of(LabelCodes.PART2))));
        JsonNode out = JSON.readTree(labelled.bytes());
        assertThat(labels(out)).containsExactly(V3C + "|R");
        for (int i = 0; i < 3; i++)
        {
            JsonNode entry = out.get("entry").get(i);
            assertThat(labels(entry.get("resource")))
                    .containsExactlyInAnyOrder(V3C + "|R", ACT + "|ETH",
                            ACT + "|" + LabelCodes.PART2,
                            ACT + "|" + LabelCodes.NO_REDISCLOSURE);
            for (JsonNode label : entry.get("resource").at("/meta/security"))
            {
                assertThat(label.has("display")).isFalse();
            }
        }
        assertThat(out.at("/entry/1/resource/id").asText()).isEqualTo("p");
    }

    /**
     * A section labelling down is stopped at the floor, and one labelling
     * higher keeps its own, which the Bundle and the Composition then take
     * as the high-water mark; a sender's codes are kept.
     *
     * @throws Exception if the output can't be read
     */
    @Test
    void stopsASectionLabellingDownAtTheFloor() throws Exception
    {
        SecurityLabels.Labelled labelled =
                new SecurityLabels(PART2, null).apply(bundle("R", "L", "V"));

        JsonNode out = JSON.readTree(labelled.bytes());
        assertThat(confidentiality(out.at("/entry/1/resource")))
                .containsExactly("R");
        assertThat(confidentiality(out.at("/entry/2/resource")))
                .containsExactly("V");
        assertThat(confidentiality(out.at("/entry/0/resource")))
                .containsExactly("V");
        assertThat(confidentiality(out)).containsExactly("V");
        assertThat(labelled.row().confidentiality()).isEqualTo("V");
    }

    /**
     * A resource with no labels gets them, codes already there aren't
     * added twice, and an output already at the floor is the same bytes.
     */
    @Test
    void addsWhatIsMissingAndLeavesWhatIsThere()
    {
        Labels floor = new Labels(Declaration.SPECIALTY, "R",
                new TreeSet<>(Set.of("HIV")), null, null, "a clinic");
        SecurityLabels labels = new SecurityLabels(floor, null);
        SecurityLabels.Labelled once = labels.apply(
                "{\"resourceType\":\"Observation\",\"id\":\"o\"}"
                        .getBytes(UTF_8));
        assertThat(once.changed()).isTrue();
        assertThat(new String(once.bytes(), UTF_8)).isEqualTo(
                "{\"resourceType\":\"Observation\",\"id\":\"o\",\"meta\":"
                        + "{\"security\":[{\"system\":\"" + V3C
                        + "\",\"code\":\"R\"},{\"system\":\"" + ACT
                        + "\",\"code\":\"HIV\"}]}}");

        SecurityLabels.Labelled twice = labels.apply(once.bytes());
        assertThat(twice.changed()).isFalse();
        assertThat(twice.bytes()).isSameAs(once.bytes());
        assertThat(twice.row()).isEqualTo(new RowLabels("R", null));
    }

    /**
     * Numbers are written back as they came: a FHIR decimal keeps its
     * trailing zeros and its precision.
     */
    @Test
    void keepsDecimalsAsTheyCame()
    {
        SecurityLabels.Labelled labelled = new SecurityLabels(PART2, null)
                .apply(("{\"resourceType\":\"Observation\",\"valueQuantity\":"
                        + "{\"value\":1.50},\"x\":0.1000000000000000000001,"
                        + "\"n\":12345678901234567890}").getBytes(UTF_8));
        assertThat(new String(labelled.bytes(), UTF_8))
                .contains("\"value\":1.50}")
                .contains("\"x\":0.1000000000000000000001")
                .contains("\"n\":12345678901234567890");
    }

    /**
     * A stub source's labels are kept and raised by the floor, never
     * lowered: its V stays V, its L is raised to R, and its codes are
     * added. It is given a copy, so what it does to it is lost.
     *
     * @throws Exception if the output can't be read
     */
    @Test
    void keepsASourcesLabelsRaisedByTheFloorNeverLowered() throws Exception
    {
        LabelSource stub = output ->
        {
            ((ObjectNode) output).put("tampered", true);
            return Map.of(
                    1, new Labels(Declaration.NONE, "V",
                            new TreeSet<>(Set.of("HIV")), null, null, null),
                    2, new Labels(Declaration.NONE, "L",
                            new TreeSet<>(Set.of("PSY")), null, null, null));
        };
        SecurityLabels.Labelled labelled = new SecurityLabels(PART2, null)
                .withSource(stub).apply(bundle("N", "N", "N"));

        JsonNode out = JSON.readTree(labelled.bytes());
        assertThat(out.has("tampered")).isFalse();
        assertThat(confidentiality(out.at("/entry/1/resource")))
                .containsExactly("V");
        assertThat(labels(out.at("/entry/1/resource"))).contains(
                ACT + "|HIV", ACT + "|ETH");
        assertThat(confidentiality(out.at("/entry/2/resource")))
                .containsExactly("R");
        assertThat(labels(out.at("/entry/2/resource")))
                .contains(ACT + "|PSY");
        assertThat(confidentiality(out)).containsExactly("V");
        assertThat(labels(out)).doesNotContain(ACT + "|HIV", ACT + "|PSY");
    }

    /**
     * A source that can't answer fails the record, its message naming only
     * the kind of failure; so does one giving a code not in the pinned
     * list.
     */
    @Test
    void failsARecordTheSourceCantAnswerFor()
    {
        AtomicReference<String> seen = new AtomicReference<>();
        SecurityLabels failing = new SecurityLabels(PART2, null)
                .withSource(output ->
                {
                    seen.set(output.toString());
                    throw new IllegalStateException("Patient Doe has HIV");
                });
        assertThatThrownBy(() -> failing.apply(bundle("N", "N", "N")))
                .isInstanceOf(SecurityLabels.NotLabelled.class)
                .hasMessageNotContaining("Doe")
                .hasMessageContaining("IllegalStateException");
        assertThat(seen.get()).isNotNull();

        SecurityLabels wrong = new SecurityLabels(PART2, null)
                .withSource(output -> Map.of(0, new Labels(Declaration.NONE,
                        null, new TreeSet<>(Set.of("NOTACODE")), null, null,
                        null)));
        assertThatThrownBy(() -> wrong.apply(bundle("N", "N", "N")))
                .isInstanceOf(SecurityLabels.NotLabelled.class)
                .hasMessageContaining(LabelCodes.RELEASE);
    }

    /**
     * An output that isn't a FHIR resource, or whose labels aren't in
     * FHIR's form, can't be labelled.
     */
    @Test
    void refusesAnOutputItCantLabel()
    {
        SecurityLabels labels = new SecurityLabels(PART2, null);
        for (String output : List.of("not json", "[1,2]", "{\"a\":1}",
                "{\"resourceType\":\"Bundle\",\"entry\":{}}",
                "{\"resourceType\":\"Patient\",\"meta\":[]}",
                "{\"resourceType\":\"Patient\",\"meta\":{\"security\":{}}}"))
        {
            assertThatThrownBy(() -> labels.apply(output.getBytes(UTF_8)))
                    .as(output)
                    .isInstanceOf(SecurityLabels.NotLabelled.class);
        }
    }

    /**
     * Without a floor or a source nothing applies, and the floor's digest
     * and row labels are none; with one, the digest is short and follows
     * the codes, never the reason.
     */
    @Test
    void appliesOnlyWithAFloorOrASource()
    {
        assertThat(SecurityLabels.NONE.applies()).isFalse();
        assertThat(SecurityLabels.NONE.digest()).isNull();
        assertThat(SecurityLabels.NONE.rowFloor().labelled()).isFalse();
        assertThat(SecurityLabels.NONE.withSource(output -> Map.of())
                .applies()).isTrue();

        SecurityLabels floor = new SecurityLabels(PART2, null);
        assertThat(floor.applies()).isTrue();
        assertThat(floor.digest()).matches("[0-9a-f]{12}");
        assertThat(new SecurityLabels(new Labels(PART2.declared(),
                PART2.confidentiality(), PART2.sensitivity(), PART2.policy(),
                PART2.handling(), "another reason"), null).digest())
                .isEqualTo(floor.digest());
        assertThat(floor.rowFloor()).isEqualTo(new RowLabels("R",
                new TreeSet<>(Set.of(LabelCodes.PART2))));
    }

    /**
     * The row's labels combine by the floor's rule, write their policy
     * codes sorted with commas, and refuse a code not of its kind.
     */
    @Test
    void combinesAndWritesTheRowsLabels()
    {
        RowLabels row = new RowLabels("N", new TreeSet<>(Set.of(
                "HIPAAPsyNotes"))).combined(new RowLabels("R",
                        new TreeSet<>(Set.of(LabelCodes.PART2))));
        assertThat(row.confidentiality()).isEqualTo("R");
        assertThat(row.policyText()).isEqualTo("42CFRPart2,HIPAAPsyNotes");
        assertThat(RowLabels.policyCodes(row.policyText()))
                .isEqualTo(row.policy());
        assertThat(RowLabels.NONE.policyText()).isNull();
        assertThat(RowLabels.NONE.combined(null)).isEqualTo(RowLabels.NONE);
        assertThatThrownBy(() -> new RowLabels("X", null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RowLabels.policyCodes("ETH"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * A document Bundle: a Composition, a Patient and an Observation, each
     * labelled with a confidentiality code, the Bundle with the first; an
     * entry with no resource after them.
     *
     * @param composition the Composition's code
     * @param patient     the Patient's
     * @param observation the Observation's
     * @return its JSON
     */
    private static byte[] bundle(String composition, String patient,
            String observation)
    {
        return ("{\"resourceType\":\"Bundle\",\"type\":\"document\","
                + meta(composition) + ",\"entry\":["
                + "{\"resource\":{\"resourceType\":\"Composition\","
                + meta(composition) + "}},"
                + "{\"resource\":{\"resourceType\":\"Patient\",\"id\":\"p\","
                + meta(patient) + "}},"
                + "{\"resource\":{\"resourceType\":\"Observation\","
                + meta(observation) + "}},"
                + "{\"fullUrl\":\"urn:uuid:x\"}]}").getBytes(UTF_8);
    }

    /**
     * A {@code meta} with one confidentiality label, with a display.
     *
     * @param code the code
     * @return its JSON
     */
    private static String meta(String code)
    {
        return "\"meta\":{\"security\":[{\"system\":\"" + V3C
                + "\",\"code\":\"" + code + "\",\"display\":\"d\"}]}";
    }

    /**
     * A resource's labels.
     *
     * @param resource the resource
     * @return each as system|code
     */
    private static List<String> labels(JsonNode resource)
    {
        List<String> found = new ArrayList<>();
        for (JsonNode label : resource.at("/meta/security"))
        {
            found.add(label.get("system").asText() + "|"
                    + label.get("code").asText());
        }
        return found;
    }

    /**
     * A resource's confidentiality codes.
     *
     * @param resource the resource
     * @return them
     */
    private static List<String> confidentiality(JsonNode resource)
    {
        return labels(resource).stream()
                .filter(label -> label.startsWith(V3C + "|"))
                .map(label -> label.substring(V3C.length() + 1)).toList();
    }
}
