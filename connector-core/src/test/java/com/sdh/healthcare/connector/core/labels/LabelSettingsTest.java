/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.labels;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

/**
 * {@link LabelSettings}: the {@code sdh.labels} setting read from a
 * process's settings, its refusals and checks (DS4P-TAGGING.md §5.1,
 * §5.6), and its digest.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class LabelSettingsTest
{

    /** The Part 2 intake's settings' prefix. */
    private static final String SUD = "sdh.labels.intakes.clinic-sud.";

    /** The regional feed's settings' prefix. */
    private static final String REGIONAL =
            "sdh.labels.intakes.regional-feed.";

    /** Creates the tests; JUnit runs each test on a new instance. */
    LabelSettingsTest()
    {
    }

    /**
     * The design's example (§5.1), as YAML gives it to a process: a Part 2
     * intake, and a regional feed with one facility told by organization
     * and one by prefix.
     *
     * @return the settings, to change one at a time
     */
    private static Map<String, String> example()
    {
        Map<String, String> settings = new TreeMap<>();
        settings.put(SUD + "declared", "part2");
        settings.put(SUD + "confidentiality", "R");
        settings.put(SUD + "sensitivity[0]", "ETH");
        settings.put(SUD + "policy[0]", "42CFRPart2");
        settings.put(SUD + "handling[0]", "NORDSCLCDS");
        settings.put(SUD + "reason", "Programme X is a Part 2 program");
        settings.put(REGIONAL + "declared", "none");
        settings.put(REGIONAL + "facilities[0].organization.system",
                "urn:oid:2.16.840.1.113883.19.5");
        settings.put(REGIONAL + "facilities[0].organization.value", "BH-01");
        settings.put(REGIONAL + "facilities[0].declared", "specialty");
        settings.put(REGIONAL + "facilities[0].confidentiality", "R");
        settings.put(REGIONAL + "facilities[0].sensitivity[0]", "BH");
        settings.put(REGIONAL + "facilities[0].reason", "BH clinic");
        settings.put(REGIONAL + "facilities[1].prefix",
                "inbound/hiv-clinic/");
        settings.put(REGIONAL + "facilities[1].declared", "specialty");
        settings.put(REGIONAL + "facilities[1].confidentiality", "R");
        settings.put(REGIONAL + "facilities[1].sensitivity", "HIV");
        settings.put(REGIONAL + "facilities[1].reason", "HIV clinic");
        settings.put("sdh.transform.wstl", "/etc/sdh/wstl/set.tar.gz");
        return settings;
    }

    /**
     * Reads settings that must be well formed.
     *
     * @param settings the settings
     * @return the labels
     */
    private static LabelSettings read(Map<String, String> settings)
    {
        LabelSettings.Parsed parsed = LabelSettings.parse(settings);
        assertThat(parsed.malformed()).isEmpty();
        return parsed.settings();
    }

    /** The example is read whole, and passes every check. */
    @Test
    void theExampleIsReadAndPasses()
    {
        LabelSettings labels = read(example());

        assertThat(labels.intakes()).containsOnlyKeys("clinic-sud",
                "regional-feed");
        Labels sud = labels.intakes().get("clinic-sud").labels();
        assertThat(sud.declared()).isEqualTo(Declaration.PART2);
        assertThat(sud.confidentiality()).isEqualTo("R");
        assertThat(sud.sensitivity()).containsExactly("ETH");
        assertThat(sud.policy()).containsExactly("42CFRPart2");
        assertThat(sud.handling()).containsExactly("NORDSCLCDS");
        assertThat(sud.reason()).isEqualTo("Programme X is a Part 2 program");
        IntakeLabels regional = labels.intakes().get("regional-feed");
        assertThat(regional.labels().labelled()).isFalse();
        assertThat(regional.facilities()).extracting(Facility::key)
                .containsExactly(
                        "organization urn:oid:2.16.840.1.113883.19.5|BH-01",
                        "prefix inbound/hiv-clinic/");
        assertThat(regional.facilities().get(1).labels().sensitivity())
                .containsExactly("HIV");
        assertThat(labels.any()).isTrue();
        assertThat(labels.part2Gaps()).isEmpty();
        assertThat(labels.specialtyGaps()).isEmpty();
        assertThat(labels.missingReasons()).isEmpty();
    }

    /**
     * What an intake declares Part 2, for a reader: the intake itself, and
     * its prefix facilities by digest; not a facility told by organization,
     * which isn't on the row; nothing for an intake not set.
     */
    @Test
    void tellsAReaderWhatIsDeclaredPart2()
    {
        Map<String, String> settings = example();
        settings.put(REGIONAL + "facilities[0].declared", "part2");
        settings.put(REGIONAL + "facilities[1].declared", "part2");
        LabelSettings labels = read(settings);

        assertThat(labels.part2Sources("clinic-sud"))
                .isEqualTo(new LabelSettings.Part2Sources(true, List.of()));
        LabelSettings.Part2Sources regional =
                labels.part2Sources("regional-feed");
        assertThat(regional.intake()).isFalse();
        assertThat(regional.facilities()).containsExactly(labels.intakes()
                .get("regional-feed").facilities().get(1).digest());
        assertThat(labels.part2Sources("elsewhere"))
                .isEqualTo(new LabelSettings.Part2Sources(false, List.of()));
    }

    /** No setting, no labels: nothing is malformed. */
    @Test
    void noSettingIsNoLabels()
    {
        LabelSettings labels = read(Map.of("sdh.transform.wstl", "x"));

        assertThat(labels.intakes()).isEmpty();
        assertThat(labels.any()).isFalse();
        assertThat(labels.digest()).isEqualTo(LabelSettings.NONE.digest());
    }

    /** A list given as one comma-separated value is read as a list. */
    @Test
    void aCommaSeparatedListIsRead()
    {
        Map<String, String> settings = example();
        settings.remove(SUD + "sensitivity[0]");
        settings.put(SUD + "sensitivity", "ETH, SUD");

        assertThat(read(settings).intakes().get("clinic-sud").labels()
                .sensitivity()).containsExactly("ETH", "SUD");
    }

    /**
     * A code outside the pinned list, or in the wrong list, is malformed,
     * named by its setting, never by the code.
     */
    @Test
    void anUnknownCodeIsMalformed()
    {
        Map<String, String> settings = example();
        settings.put(SUD + "sensitivity[1]", "ETX");
        settings.put(SUD + "policy[1]", "NORDSCLCDS");
        settings.put(SUD + "confidentiality", "X");
        settings.put(SUD + "declared", "part-2");

        LabelSettings.Parsed parsed = LabelSettings.parse(settings);

        assertThat(parsed.malformed()).containsExactlyInAnyOrder(
                SUD + "sensitivity", SUD + "policy",
                SUD + "confidentiality", SUD + "declared");
        assertThat(String.join(" ", parsed.malformed()))
                .doesNotContain("ETX").doesNotContain("part-2");
    }

    /** A setting under {@code sdh.labels.} this class doesn't know. */
    @Test
    void anUnknownSettingIsMalformed()
    {
        Map<String, String> settings = example();
        settings.put(SUD + "sensitivty[0]", "HIV");
        settings.put("sdh.labels.default", "R");
        settings.put(REGIONAL + "prefix", "inbound/");

        assertThat(LabelSettings.parse(settings).malformed())
                .containsExactlyInAnyOrder(SUD + "sensitivty[0]",
                        "sdh.labels.default", REGIONAL + "prefix");
    }

    /**
     * A facility told neither way, both ways, by half an identifier, or
     * as another is, is malformed and left out.
     */
    @Test
    void aFacilityMustBeToldOneWay()
    {
        Map<String, String> neither = example();
        neither.remove(REGIONAL + "facilities[1].prefix");
        Map<String, String> both = example();
        both.put(REGIONAL + "facilities[1].organization.system", "urn:x");
        both.put(REGIONAL + "facilities[1].organization.value", "1");
        Map<String, String> half = example();
        half.remove(REGIONAL + "facilities[0].organization.value");
        Map<String, String> twice = example();
        twice.put(REGIONAL + "facilities[2].prefix", "inbound/hiv-clinic/");

        assertThat(LabelSettings.parse(neither).malformed())
                .containsExactly(REGIONAL + "facilities[1]");
        assertThat(LabelSettings.parse(both).malformed())
                .containsExactly(REGIONAL + "facilities[1]");
        assertThat(LabelSettings.parse(half).malformed())
                .containsExactly(REGIONAL + "facilities[0].organization");
        LabelSettings.Parsed parsed = LabelSettings.parse(twice);
        assertThat(parsed.malformed())
                .containsExactly(REGIONAL + "facilities");
        assertThat(parsed.settings().intakes().get("regional-feed")
                .facilities()).hasSize(2);
    }

    /** A reason too long, or of more than one line, is malformed. */
    @Test
    void aReasonIsOneShortLine()
    {
        Map<String, String> tooLong = example();
        tooLong.put(SUD + "reason", "x".repeat(201));
        Map<String, String> twoLines = example();
        twoLines.put(SUD + "reason", "one\ntwo");

        assertThat(LabelSettings.parse(tooLong).malformed())
                .containsExactly(SUD + "reason");
        assertThat(LabelSettings.parse(twoLines).malformed())
                .containsExactly(SUD + "reason");
    }

    /**
     * A Part 2 intake lacking its policy, its refrain or restricted
     * confidentiality is named for each.
     */
    @Test
    void part2NeedsItsLabels()
    {
        Map<String, String> settings = example();
        settings.remove(SUD + "policy[0]");
        settings.remove(SUD + "handling[0]");
        settings.put(SUD + "confidentiality", "N");

        assertThat(read(settings).part2Gaps()).containsExactly(
                SUD + "policy", SUD + "handling", SUD + "confidentiality");
    }

    /**
     * Either active code for no redisclosure without a consent directive
     * meets the check; a block on disclosure isn't one of them.
     */
    @Test
    void part2TakesEitherRedisclosureCode()
    {
        Map<String, String> settings = example();
        for (String code : List.of("NORDSCLCD", "NORDSCLCDS"))
        {
            settings.put(SUD + "handling[0]", code);
            assertThat(read(settings).part2Gaps()).isEmpty();
        }
        settings.put(SUD + "handling[0]", "NODSCLCD");
        assertThat(read(settings).part2Gaps())
                .containsExactly(SUD + "handling");
    }

    /**
     * A specialty facility lacking a sensitivity code or restricted
     * confidentiality is named; its intake's labels count with its own.
     */
    @Test
    void specialtyNeedsItsLabels()
    {
        Map<String, String> settings = example();
        settings.remove(REGIONAL + "facilities[0].sensitivity[0]");
        settings.remove(REGIONAL + "facilities[1].confidentiality");

        assertThat(read(settings).specialtyGaps()).containsExactly(
                REGIONAL + "facilities[0].sensitivity",
                REGIONAL + "facilities[1].confidentiality");

        settings.put(REGIONAL + "confidentiality", "V");
        settings.put(REGIONAL + "sensitivity", "BH");
        settings.put(REGIONAL + "reason", "regional feed");
        assertThat(read(settings).specialtyGaps()).isEmpty();
    }

    /** Every intake or facility with labels needs a reason of its own. */
    @Test
    void labelsNeedAReason()
    {
        Map<String, String> settings = example();
        settings.remove(SUD + "reason");
        settings.remove(REGIONAL + "facilities[1].reason");

        assertThat(read(settings).missingReasons()).containsExactly(
                SUD + "reason", REGIONAL + "facilities[1].reason");
    }

    /**
     * The digest is the same for the same labels, whatever their order or
     * reasons, and differs when a code does.
     */
    @Test
    void theDigestFollowsTheLabelsNotTheReasons()
    {
        String digest = read(example()).digest();
        Map<String, String> reworded = example();
        reworded.put(SUD + "reason", "said another way");
        reworded.put(SUD + "sensitivity", "ETH");
        reworded.remove(SUD + "sensitivity[0]");
        Map<String, String> changed = example();
        changed.put(SUD + "confidentiality", "V");

        assertThat(digest).hasSize(64);
        assertThat(read(reworded).digest()).isEqualTo(digest);
        assertThat(read(changed).digest()).isNotEqualTo(digest);
    }

    /**
     * Raising and lowering: a stronger declaration, a more restrictive
     * confidentiality or an added code raises; the reverse lowers; a
     * change of both does both.
     */
    @Test
    void labelsRaiseAndLower()
    {
        Labels before = labels(Declaration.SPECIALTY, "R", Set.of("BH"));
        Labels raised = labels(Declaration.PART2, "V", Set.of("BH", "SUD"));
        Labels lowered = labels(Declaration.SPECIALTY, "N", Set.of("BH"));
        Labels swapped = labels(Declaration.SPECIALTY, "R", Set.of("HIV"));

        assertThat(raised.raises(before)).isTrue();
        assertThat(raised.lowers(before)).isFalse();
        assertThat(lowered.lowers(before)).isTrue();
        assertThat(lowered.raises(before)).isFalse();
        assertThat(swapped.lowers(before)).isTrue();
        assertThat(swapped.raises(before)).isTrue();
        assertThat(before.lowers(before)).isFalse();
        assertThat(Labels.NONE.lowers(before)).isTrue();
    }

    /** Labels written as one line are read back alike, the reason gone. */
    @Test
    void codesAreReadBack()
    {
        Labels sud = read(example()).intakes().get("clinic-sud").labels();

        assertThat(sud.codes()).isEqualTo("declared=part2 confidentiality=R"
                + " sensitivity=ETH policy=42CFRPart2 handling=NORDSCLCDS");
        assertThat(Labels.parse(sud.codes())).isEqualTo(new Labels(
                sud.declared(), sud.confidentiality(), sud.sensitivity(),
                sud.policy(), sud.handling(), null));
        assertThat(Labels.parse(Labels.NONE.codes())).isEqualTo(Labels.NONE);
        assertThatThrownBy(() -> Labels.parse("confidentiality=R"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Combined by the floor's rule: the stronger of each, the codes of
     * both.
     */
    @Test
    void combinedTakesTheStrongerOfEach()
    {
        Labels intake = labels(Declaration.PART2, "R", Set.of("ETH"));
        Labels facility = labels(Declaration.SPECIALTY, "V", Set.of("BH"));

        Labels both = LabelSettings.combined(intake, facility);

        assertThat(both.declared()).isEqualTo(Declaration.PART2);
        assertThat(both.confidentiality()).isEqualTo("V");
        assertThat(both.sensitivity()).containsExactly("BH", "ETH");
    }

    /**
     * A stage's intake is named by {@code sdh.landing.intake}, else by the
     * pipeline's name; its labels are its own, and an intake not
     * configured, or none, has none.
     */
    @Test
    void aStagesIntakeAndItsLabelsAreFound()
    {
        Map<String, String> settings = example();
        assertThat(LabelSettings.stageIntake(settings)).isNull();
        settings.put("sdh.telemetry.pipeline", "clinic-sud");
        assertThat(LabelSettings.stageIntake(settings))
                .isEqualTo("clinic-sud");
        settings.put("sdh.landing.intake", " regional-feed ");
        assertThat(LabelSettings.stageIntake(settings))
                .isEqualTo("regional-feed");

        LabelSettings labels = read(settings);
        assertThat(labels.intake("clinic-sud").declared())
                .isEqualTo(Declaration.PART2);
        assertThat(labels.intake("regional-feed").labelled()).isFalse();
        assertThat(labels.intake("claims")).isEqualTo(Labels.NONE);
        assertThat(labels.intake(null)).isEqualTo(Labels.NONE);
        assertThat(SecurityLabels.of(labels, "clinic-sud").floor())
                .isEqualTo(labels.intake("clinic-sud"));
    }

    /** The pinned list is US Core 6.1.0's terminology release. */
    @Test
    void theListIsPinned()
    {
        assertThat(LabelCodes.RELEASE).isEqualTo("hl7.terminology.r4#5.0.0");
        assertThat(LabelCodes.policy("42CFRPart2")).isTrue();
        assertThat(LabelCodes.handling("NORDSCLCDS")).isTrue();
        assertThat(LabelCodes.handling("NOREDISCLOSE")).isFalse();
        assertThat(LabelCodes.sensitivity("HIV")).isTrue();
        assertThat(LabelCodes.sensitivity("_ActInformationSensitivityPolicy"))
                .isFalse();
        assertThat(LabelCodes.rank("U")).isLessThan(LabelCodes.rank("V"));
        assertThat(LabelCodes.rank(null)).isEqualTo(-1);
    }

    /**
     * Labels with sensitivity codes only.
     *
     * @param declared        the declaration
     * @param confidentiality the confidentiality
     * @param sensitivity     the sensitivity codes
     * @return the labels
     */
    private static Labels labels(Declaration declared, String confidentiality,
            Set<String> sensitivity)
    {
        return new Labels(declared, confidentiality,
                new TreeSet<>(sensitivity), new TreeSet<>(), new TreeSet<>(),
                null);
    }
}
