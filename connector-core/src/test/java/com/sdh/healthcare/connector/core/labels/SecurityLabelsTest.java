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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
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

    /** The regional feed's name. */
    private static final String REGIONAL = "regional-feed";

    /** Its settings' prefix. */
    private static final String PREFIX = "sdh.labels.intakes." + REGIONAL
            + ".";

    /** The facilities' identifier system. */
    private static final String SYSTEM = "urn:oid:2.16.840.1.113883.19.5";

    /** Reads what the floor wrote. */
    private static final ObjectMapper JSON = new ObjectMapper();

    /** A Part 2 intake's floor. */
    private static final Labels PART2 = new Labels(Declaration.PART2, "R",
            new TreeSet<>(Set.of("ETH")),
            new TreeSet<>(Set.of(LabelCodes.PART2)),
            new TreeSet<>(Set.of(LabelCodes.NO_REDISCLOSURE)),
            "a Part 2 program");

    /** A Part 2 row, as an intake declared Part 2 gives it. */
    static final RowLabels PART2_ROW = new RowLabels("R",
            new TreeSet<>(Set.of(LabelCodes.PART2)));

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
     * A CSV row's own labels, as the WSTL set kit's helpers map them onto
     * each resource of a collection Bundle (DS4P-TAGGING.md T8), sit under
     * the floor: a row marked {@code R} with a policy code of its own keeps
     * both under an {@code N} floor, the Bundle taking its high-water mark;
     * a row marked {@code N} under an {@code R} floor is raised to it.
     *
     * @throws Exception if the output can't be read
     */
    @Test
    void keepsACsvRowsOwnLabelsAndRaisesThemToTheFloor() throws Exception
    {
        Labels normal = new Labels(Declaration.NONE, "N", new TreeSet<>(),
                new TreeSet<>(), new TreeSet<>(), "a regional feed");
        SecurityLabels.Labelled kept = new SecurityLabels(normal, null)
                .apply(row("R", "HIPAAPsyNotes"));
        assertThat(kept.row()).isEqualTo(new RowLabels("R",
                new TreeSet<>(Set.of("HIPAAPsyNotes"))));
        JsonNode out = JSON.readTree(kept.bytes());
        assertThat(confidentiality(out)).containsExactly("R");
        for (int i = 0; i < 2; i++)
        {
            assertThat(labels(out.at("/entry/" + i + "/resource")))
                    .containsExactlyInAnyOrder(V3C + "|R",
                            ACT + "|HIPAAPsyNotes");
        }

        SecurityLabels.Labelled raised = new SecurityLabels(PART2, null)
                .apply(row("N", null));
        assertThat(raised.changed()).isTrue();
        assertThat(raised.row().confidentiality()).isEqualTo("R");
        JsonNode up = JSON.readTree(raised.bytes());
        for (int i = 0; i < 2; i++)
        {
            assertThat(confidentiality(up.at("/entry/" + i + "/resource")))
                    .containsExactly("R");
        }
    }

    /**
     * A CSV row as the kit's template maps it, a collection Bundle of a
     * Patient and an Observation, each labelled by the row's own columns.
     *
     * @param confidentiality the row's confidentiality code
     * @param policy          its policy code; null for none
     * @return its JSON
     */
    private static byte[] row(String confidentiality, String policy)
    {
        String meta = "\"meta\":{\"security\":[{\"system\":\"" + V3C
                + "\",\"code\":\"" + confidentiality + "\"}"
                + (policy == null ? "" : ",{\"system\":\"" + ACT
                        + "\",\"code\":\"" + policy + "\"}")
                + "]}";
        return ("{\"resourceType\":\"Bundle\",\"type\":\"collection\","
                + "\"entry\":[{\"resource\":{\"resourceType\":\"Patient\","
                + "\"id\":\"p\"," + meta + "}},{\"resource\":{\"resourceType\":"
                + "\"Observation\",\"id\":\"o\"," + meta + "}}]}")
                .getBytes(StandardCharsets.UTF_8);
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
     * A refrain blocking a record at its source is kept in plain in the
     * row's policy column (LOCKBOX.md §6.3): a sender's on a resource, and
     * the floor's when the intake declares one; the other handling codes
     * stay in the record.
     *
     * @throws Exception if the output can't be read
     */
    @Test
    void keepsSourceBlocksInTheRowsPolicy() throws Exception
    {
        Labels normal = new Labels(Declaration.NONE, "N", new TreeSet<>(),
                new TreeSet<>(), new TreeSet<>(), "a regional feed");
        SecurityLabels.Labelled sent = new SecurityLabels(normal, null)
                .apply(row("R", "NOAUTH"));
        assertThat(sent.row().policy()).containsExactly("NOAUTH");
        assertThat(sent.row().blocked()).isTrue();
        assertThat(sent.row().part2()).isFalse();

        Labels blocked = new Labels(Declaration.NONE, "R", new TreeSet<>(),
                new TreeSet<>(), new TreeSet<>(Set.of("NODSCLCDS",
                        "NORDSCLCDS")), "an OLIS-like feed");
        SecurityLabels floor = new SecurityLabels(blocked, null);
        assertThat(floor.rowFloor().policy()).containsExactly("NODSCLCDS");
        assertThat(floor.apply(row("N", null)).row().policyText())
                .isEqualTo("NODSCLCDS");
        assertThat(PART2_ROW.part2()).isTrue();
        assertThat(PART2_ROW.blocked()).isFalse();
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
        assertThat(RowLabels.policyCodes("42CFRPart2,NODSCLCDS"))
                .containsExactly("42CFRPart2", "NODSCLCDS");
        assertThatThrownBy(() -> RowLabels.policyCodes("NORDSCLCDS"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * A regional feed with two facilities told by organization and one by
     * prefix: each document's facility is its custodian's, else its
     * author's organization's (a PractitionerRole's); one from neither
     * facility, or from an unknown one, gets the intake's labels only
     * (here none, so it is left as it came); one whose custodian is both
     * gets both; the author is looked at only when the custodian has no
     * identifier (DS4P-TAGGING.md §5.2).
     *
     * @throws Exception if the output can't be read
     */
    @Test
    void tellsEachDocumentsFacilityByItsCustodianElseItsAuthor()
            throws Exception
    {
        SecurityLabels labels = SecurityLabels.of(regional(), REGIONAL)
                .withRule(FacilityRule.CUSTODIAN);
        assertThat(labels.applies()).isTrue();
        assertThat(labels.rowFloor().labelled()).isFalse();

        SecurityLabels.Labelled custodian = labels.apply(
                document(ids("BH-01"), "HIV-02"));
        assertThat(custodian.facilities()).isEqualTo(1);
        assertThat(custodian.row().confidentiality()).isEqualTo("R");
        JsonNode read = JSON.readTree(custodian.bytes());
        assertThat(labels(read.at("/entry/4/resource")))
                .contains(ACT + "|BH").doesNotContain(ACT + "|HIV");

        SecurityLabels.Labelled author = labels.apply(
                document("[]", "HIV-02"));
        assertThat(author.facilities()).isEqualTo(1);
        assertThat(labels(JSON.readTree(author.bytes())
                .at("/entry/4/resource"))).contains(ACT + "|HIV");

        byte[] unknown = document(ids("ORG-X"), "ORG-Y");
        SecurityLabels.Labelled neither = labels.apply(unknown);
        assertThat(neither.facilities()).isZero();
        assertThat(neither.changed()).isFalse();
        assertThat(neither.bytes()).isSameAs(unknown);

        SecurityLabels.Labelled both = labels.apply(
                document(ids("BH-01", "HIV-02"), null));
        assertThat(both.facilities()).isEqualTo(2);
        assertThat(labels(JSON.readTree(both.bytes())
                .at("/entry/4/resource")))
                .contains(ACT + "|BH", ACT + "|HIV");
    }

    /**
     * A set with no Composition, such as a CSV kit set, tells the facility
     * by the Patient's managing organization; a record that names none
     * gets the intake's labels, which add to a facility's.
     *
     * @throws Exception if the output can't be read
     */
    @Test
    void tellsTheFacilityByThePatientsManagingOrganization()
            throws Exception
    {
        Map<String, String> settings = settings();
        settings.put(PREFIX + "confidentiality", "N");
        settings.put(PREFIX + "policy[0]", "HIPAAPsyNotes");
        settings.put(PREFIX + "reason", "a regional feed");
        SecurityLabels labels = SecurityLabels.of(LabelSettings
                .parse(settings).settings(), REGIONAL)
                .withRule(FacilityRule.MANAGING_ORGANIZATION);
        String row = "{\"resourceType\":\"Bundle\",\"type\":"
                + "\"collection\",\"entry\":["
                + "{\"fullUrl\":\"urn:uuid:p\",\"resource\":{"
                + "\"resourceType\":\"Patient\",\"managingOrganization\":"
                + "{\"reference\":\"Organization/f\"}}},"
                + "{\"fullUrl\":\"urn:uuid:f\",\"resource\":{"
                + "\"resourceType\":\"Organization\",\"id\":\"f\","
                + "\"identifier\":" + ids("BH-01") + "}}]}";
        SecurityLabels.Labelled told = labels.apply(row.getBytes(UTF_8));
        assertThat(told.facilities()).isEqualTo(1);
        JsonNode patient = JSON.readTree(told.bytes())
                .at("/entry/0/resource");
        assertThat(labels(patient)).contains(V3C + "|R", ACT + "|BH",
                ACT + "|HIPAAPsyNotes");
        assertThat(told.row().policy()).containsExactly("HIPAAPsyNotes");

        SecurityLabels.Labelled untold = labels.apply(row.replace(
                "Organization/f", "Organization/elsewhere")
                .getBytes(UTF_8));
        assertThat(untold.facilities()).isZero();
        assertThat(labels(JSON.readTree(untold.bytes())
                .at("/entry/0/resource"))).contains(V3C + "|N")
                .doesNotContain(ACT + "|BH");
    }

    /**
     * Facilities with labels need a rule to be told by, or the stage
     * refuses start; they join the digest, which, without them, is the
     * floor's alone, as before; a facility told by prefix needs no rule,
     * its record naming it, and joins the digest too.
     */
    @Test
    void facilitiesNeedARuleAndJoinTheDigest()
    {
        SecurityLabels untold = SecurityLabels.of(regional(), REGIONAL);
        assertThat(untold.facilitiesUntold()).isTrue();
        // Its prefix facility labels the records that name it.
        assertThat(untold.applies()).isTrue();
        assertThat(untold.withRule(FacilityRule.CUSTODIAN)
                .facilitiesUntold()).isFalse();
        assertThat(untold.digest()).matches("[0-9a-f]{12}");

        Map<String, String> settings = settings();
        settings.keySet().removeIf(name -> name.contains("facilities[0]")
                || name.contains("facilities[1]"));
        SecurityLabels prefixOnly = SecurityLabels.of(LabelSettings
                .parse(settings).settings(), REGIONAL);
        assertThat(prefixOnly.facilitiesUntold()).isFalse();
        assertThat(prefixOnly.applies()).isTrue();
        assertThat(prefixOnly.digest()).matches("[0-9a-f]{12}");

        settings.keySet().removeIf(name -> name.contains("facilities[2]"));
        settings.putAll(Map.of(PREFIX + "confidentiality", "R",
                PREFIX + "reason", "a regional feed"));
        SecurityLabels intakeOnly = SecurityLabels.of(LabelSettings
                .parse(settings).settings(), REGIONAL);
        assertThat(intakeOnly.digest()).isEqualTo(new SecurityLabels(
                intakeOnly.floor(), null).digest());
        assertThat(SecurityLabels.of(regional(), "elsewhere").digest())
                .isNull();
        assertThat(FacilityRule.of("custodian"))
                .isEqualTo(FacilityRule.CUSTODIAN);
        assertThat(FacilityRule.of(null)).isNull();
        assertThatThrownBy(() -> FacilityRule.of("folder"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * A record that names a landing-prefix facility, by digest, gets the
     * facility's labels on every resource and on its row, failed or made;
     * one naming a facility the setting no longer has gets the intake's
     * alone (DS4P-TAGGING.md §5.2).
     *
     * @throws Exception if the output can't be read
     */
    @Test
    void appliesTheLandingPrefixFacilityARecordNames() throws Exception
    {
        LabelSettings read = regional();
        SecurityLabels labels = SecurityLabels.of(read, REGIONAL);
        String folder = read.intakes().get(REGIONAL).facilities().get(2)
                .digest();
        assertThat(labels.knows(folder)).isTrue();
        assertThat(labels.rowFloor(folder).confidentiality())
                .isEqualTo("V");
        assertThat(labels.rowFloor(null).labelled()).isFalse();

        SecurityLabels.Labelled told = labels.apply(
                bundle("N", "N", "N"), folder);
        assertThat(told.facilities()).isEqualTo(1);
        assertThat(told.row().confidentiality()).isEqualTo("V");
        JsonNode tree = JSON.readTree(told.bytes());
        assertThat(confidentiality(tree.at("/entry/2/resource")))
                .containsExactly("V");

        byte[] plain = bundle("N", "N", "N");
        String gone = "prefix-0000000000000000";
        assertThat(labels.knows(gone)).isFalse();
        SecurityLabels.Labelled untold = labels.apply(plain, gone);
        assertThat(untold.changed()).isFalse();
        assertThat(untold.facilities()).isZero();
    }

    /**
     * The regional feed's settings: no labels of its own; a behavioural
     * health facility and an HIV clinic told by organization, and a
     * facility told by prefix.
     *
     * @return the settings, to change
     */
    private static Map<String, String> settings()
    {
        Map<String, String> settings = new TreeMap<>();
        settings.put(PREFIX + "declared", "none");
        String[][] facilities = {{"BH-01", "BH"}, {"HIV-02", "HIV"}};
        for (int i = 0; i < facilities.length; i++)
        {
            String at = PREFIX + "facilities[" + i + "].";
            settings.put(at + "organization.system", SYSTEM);
            settings.put(at + "organization.value", facilities[i][0]);
            settings.put(at + "declared", "specialty");
            settings.put(at + "confidentiality", "R");
            settings.put(at + "sensitivity[0]", facilities[i][1]);
            settings.put(at + "reason", "a specialty clinic");
        }
        settings.put(PREFIX + "facilities[2].prefix", "inbound/other/");
        settings.put(PREFIX + "facilities[2].confidentiality", "V");
        settings.put(PREFIX + "facilities[2].reason", "told by folder");
        return settings;
    }

    /**
     * The regional feed's labels, read.
     *
     * @return them
     */
    private static LabelSettings regional()
    {
        LabelSettings.Parsed parsed = LabelSettings.parse(settings());
        assertThat(parsed.malformed()).isEmpty();
        return parsed.settings();
    }

    /**
     * Identifiers of the test system, as JSON.
     *
     * @param values their values
     * @return the array
     */
    private static String ids(String... values)
    {
        List<String> each = new ArrayList<>();
        for (String value : values)
        {
            each.add("{\"system\":\"" + SYSTEM + "\",\"value\":\""
                    + value + "\"}");
        }
        return "[" + String.join(",", each) + "]";
    }

    /**
     * A document whose Composition's custodian is an Organization and
     * whose author is a PractitionerRole of another, referenced by full
     * URL and by type and id, then an Observation (entry 4).
     *
     * @param custodian the custodian's identifiers, as JSON
     * @param author    the author's organization's identifier value; null
     *                  for an organization with none
     * @return its JSON
     */
    private static byte[] document(String custodian, String author)
    {
        return ("{\"resourceType\":\"Bundle\",\"type\":\"document\","
                + "\"entry\":["
                + "{\"fullUrl\":\"urn:uuid:c\",\"resource\":{"
                + "\"resourceType\":\"Composition\",\"custodian\":"
                + "{\"reference\":\"urn:uuid:o\"},\"author\":["
                + "{\"reference\":\"urn:uuid:r\"}]}},"
                + "{\"fullUrl\":\"urn:uuid:o\",\"resource\":{"
                + "\"resourceType\":\"Organization\",\"identifier\":"
                + custodian + "}},"
                + "{\"fullUrl\":\"urn:uuid:r\",\"resource\":{"
                + "\"resourceType\":\"PractitionerRole\",\"organization\":"
                + "{\"reference\":\"Organization/a\"}}},"
                + "{\"fullUrl\":\"urn:uuid:a\",\"resource\":{"
                + "\"resourceType\":\"Organization\",\"id\":\"a\","
                + "\"identifier\":" + (author == null ? "[]" : ids(author))
                + "}},"
                + "{\"resource\":{\"resourceType\":\"Observation\"}}]}")
                .getBytes(UTF_8);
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
