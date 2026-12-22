/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.reader;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link BundleFilter}: resources left out leave no trace a reader
 * could follow, and a record that can't be filtered safely is held back
 * whole (LOCKBOX.md L5, §6.5).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class BundleFilterTest
{

    /** Reads and writes the test records. */
    static final ObjectMapper JSON = JsonMapper.builder().build();

    /** Creates the tests. */
    BundleFilterTest()
    {
    }

    /**
     * A document Bundle: a Composition with two sections, the first
     * listing a result and the second a condition, the result's
     * DiagnosticReport, a Provenance for the result, and the patient.
     *
     * @return the Bundle
     */
    static ObjectNode bundle()
    {
        ObjectNode bundle = JSON.createObjectNode().put("resourceType",
                "Bundle").put("type", "document");
        bundle.putObject("meta").putArray("security").addObject()
                .put("system", "http://terminology.hl7.org/CodeSystem/"
                        + "v3-Confidentiality").put("code", "R");
        bundle.putObject("signature").put("data", "c2ln");
        ArrayNode entries = bundle.putArray("entry");

        ObjectNode composition = resource(entries, "urn:uuid:c",
                "Composition", "c");
        composition.putObject("text").put("div", "<div>summary</div>");
        ArrayNode sections = composition.putArray("section");
        ObjectNode results = sections.addObject().put("title", "Results");
        results.putObject("text").put("div", "<div>HIV: positive</div>");
        results.putArray("entry").addObject().put("reference",
                "urn:uuid:o");
        ObjectNode problems = sections.addObject().put("title", "Problems");
        problems.putObject("text").put("div", "<div>asthma</div>");
        problems.putArray("entry").addObject().put("reference",
                "Condition/k");
        composition.putObject("subject").put("reference", "urn:uuid:p");

        resource(entries, "urn:uuid:p", "Patient", "p");
        resource(entries, "urn:uuid:o", "Observation", "o")
                .putObject("subject").put("reference", "urn:uuid:p");
        resource(entries, "urn:uuid:k", "Condition", "k");
        ObjectNode report = resource(entries, "urn:uuid:d",
                "DiagnosticReport", "d");
        report.putObject("text").put("div", "<div>HIV test</div>");
        report.putArray("result").addObject().put("reference",
                "https://fhir.example.org/fhir/Observation/o");
        resource(entries, "urn:uuid:v", "Provenance", "v")
                .putArray("target").addObject().put("reference",
                        "Observation/o");
        return bundle;
    }

    /**
     * Adds an entry.
     *
     * @param entries the entries
     * @param fullUrl its {@code fullUrl}
     * @param type    its resource's type
     * @param id      its resource's ID
     * @return the resource
     */
    static ObjectNode resource(ArrayNode entries, String fullUrl, String type,
            String id)
    {
        ObjectNode entry = entries.addObject().put("fullUrl", fullUrl);
        return entry.putObject("resource").put("resourceType", type)
                .put("id", id);
    }

    /**
     * Filters a record.
     *
     * @param bundle   the record
     * @param left     the entries to leave out
     * @param only     the only entries to keep; null for no limit
     * @param redacted whether to flag it
     * @param part2    whether it is a Part 2 record opened by consent
     * @return what the reader gets; empty if held back whole
     */
    static Optional<BundleFilter.Filtered> filter(ObjectNode bundle,
            Set<String> left, Set<String> only, boolean redacted,
            boolean part2)
    {
        return BundleFilter.apply(bundle.toString().getBytes(
                StandardCharsets.UTF_8), left, only, redacted, part2, false);
    }

    /**
     * The types of a Bundle's resources.
     *
     * @param bundle the Bundle
     * @return them, in order
     */
    static List<String> types(JsonNode bundle)
    {
        List<String> types = new ArrayList<>();
        bundle.path("entry").forEach(entry -> types.add(
                entry.path("resource").path("resourceType").asText()));
        return types;
    }

    /**
     * Reads a filtered record.
     *
     * @param filtered what the reader got
     * @return its JSON
     * @throws Exception if it isn't JSON
     */
    static JsonNode read(Optional<BundleFilter.Filtered> filtered)
            throws Exception
    {
        return JSON.readTree(filtered.orElseThrow().content());
    }

    /**
     * A result left out takes its references, by fullUrl, by
     * {@code Type/id} and by absolute URL, with it; the narrative of what
     * referred to it; a section left empty; its Provenance; and the
     * signature. The rest is as stored, flagged {@code REDACTED}.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void leavesOutAResultAndEveryTraceOfIt() throws Exception
    {
        Optional<BundleFilter.Filtered> filtered = filter(bundle(),
                Set.of("Observation/o"), null, true, false);

        assertThat(filtered.orElseThrow().partial()).isTrue();
        JsonNode out = read(filtered);
        assertThat(types(out)).containsExactly("Composition", "Patient",
                "Condition", "DiagnosticReport");
        JsonNode composition = out.path("entry").get(0).path("resource");
        assertThat(composition.path("section")).hasSize(1);
        assertThat(composition.path("section").get(0).path("title").asText())
                .isEqualTo("Problems");
        assertThat(composition.path("section").get(0).path("text").path("div")
                .asText()).isEqualTo("<div>asthma</div>");
        assertThat(composition.path("text").path("div").asText())
                .isEqualTo("<div>summary</div>");
        JsonNode report = out.path("entry").get(3).path("resource");
        assertThat(report.has("result")).isFalse();
        assertThat(report.has("text")).isFalse();
        assertThat(out.has("signature")).isFalse();
        assertThat(out.toString()).doesNotContain("HIV").doesNotContain(
                "urn:uuid:o\"").doesNotContain("Observation/o");
        assertThat(out.path("meta").path("security").toString())
                .contains(BundleFilter.REDACTED);
    }

    /**
     * For a reader set to give no sign, nothing is flagged.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void flagsNothingForNoNotice() throws Exception
    {
        JsonNode out = read(filter(bundle(), Set.of("urn:uuid:o"), null,
                false, false));

        assertThat(out.path("meta").path("security").toString())
                .doesNotContain(BundleFilter.REDACTED);
        assertThat(types(out)).doesNotContain("Observation", "Provenance");
    }

    /**
     * A permit opening only some entries keeps those, and what they need
     * nothing else; nothing left holds the record back.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void keepsOnlyWhatAConsentOpened() throws Exception
    {
        JsonNode out = read(filter(bundle(), Set.of(),
                Set.of("urn:uuid:c", "Condition/k"), true, true));

        assertThat(types(out)).containsExactly("Composition", "Condition");
        assertThat(out.path("meta").path("security").toString())
                .contains(Lockbox.PART2).contains(BundleFilter.NO_REDISCLOSURE)
                .contains(BundleFilter.REDACTED);

        assertThat(filter(bundle(), Set.of(), Set.of("Encounter/x"), true,
                false)).isEmpty();
    }

    /**
     * A Part 2 record opened whole is unchanged but for its labels, once.
     *
     * @throws Exception if the test fails to run
     */
    @Test
    void marksAPart2RecordOpenedWhole() throws Exception
    {
        ObjectNode bundle = bundle();
        ((ArrayNode) bundle.path("meta").path("security")).addObject()
                .put("system", BundleFilter.ACT_CODE)
                .put("code", Lockbox.PART2);

        Optional<BundleFilter.Filtered> filtered = filter(bundle, Set.of(),
                null, true, true);

        assertThat(filtered.orElseThrow().partial()).isFalse();
        JsonNode out = read(filtered);
        assertThat(types(out)).hasSize(6);
        assertThat(out.has("signature")).isTrue();
        assertThat(out.path("meta").path("security")).hasSize(3);
        assertThat(out.path("meta").path("security").toString())
                .doesNotContain(BundleFilter.REDACTED);
    }

    /**
     * A record that isn't a Bundle, or still carries a document after
     * filtering, is held back whole: what was left out may be in it.
     */
    @Test
    void holdsBackWhatCannotBeFiltered()
    {
        assertThat(BundleFilter.apply("<ClinicalDocument/>".getBytes(
                StandardCharsets.UTF_8), Set.of("x"), null, true, false,
                false))
                .isEmpty();
        ObjectNode patient = JSON.createObjectNode().put("resourceType",
                "Patient");
        assertThat(filter(patient, Set.of("x"), null, true, false))
                .isEmpty();

        ObjectNode withDocument = bundle();
        resource((ArrayNode) withDocument.get("entry"), "urn:uuid:r",
                "DocumentReference", "r").putArray("content").addObject()
                .putObject("attachment").put("contentType", "text/xml")
                .put("data", "PENsaW5pY2FsRG9jdW1lbnQvPg==");
        assertThat(filter(withDocument, Set.of("Observation/o"), null, true,
                false)).isEmpty();
        assertThat(filter(withDocument, Set.of(), null, true, false))
                .isPresent();

        ObjectNode withBinary = bundle();
        resource((ArrayNode) withBinary.get("entry"), "urn:uuid:b",
                "Binary", "b").put("data", "eA==");
        assertThat(filter(withBinary, Set.of("Observation/o"), null, true,
                false)).isEmpty();
    }

    /**
     * Leaving out everything holds the record back.
     */
    @Test
    void holdsBackARecordLeftEmpty()
    {
        assertThat(filter(bundle(), Set.of("urn:uuid:c", "urn:uuid:p",
                "urn:uuid:o", "urn:uuid:k", "urn:uuid:d"), null, true,
                false)).isEmpty();
    }
}
