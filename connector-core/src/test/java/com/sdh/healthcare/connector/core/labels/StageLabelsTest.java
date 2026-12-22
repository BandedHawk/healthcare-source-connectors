/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.labels;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link StageLabels}: an intake's labels and its landing-prefix
 * facilities', as split, convert and transform know them before a record's
 * content (DS4P-TAGGING.md §5.2, §5.4).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class StageLabelsTest
{

    /** The intake's settings' prefix. */
    private static final String AT = "sdh.labels.intakes.regional-feed.";

    /** Created by JUnit. */
    StageLabelsTest()
    {
    }

    /**
     * An item's key under a facility's prefix names that facility by its
     * digest, never the prefix; a key under none, or no key, names none. A
     * record's labels are the intake's with its facility's added; a digest
     * the setting doesn't have adds nothing and is told apart.
     */
    @Test
    void findsAnItemsFacilityByItsKeyAndItsLabelsByDigest()
    {
        StageLabels labels = StageLabels.of(
                LabelSettings.parse(settings()).settings(), "regional-feed");
        assertThat(labels.any()).isTrue();
        String hiv = labels.facilityOf("inbound/hiv-clinic/2026/a.xml");
        assertThat(hiv).startsWith("prefix-").hasSize(23)
                .doesNotContain("hiv");
        assertThat(labels.facilityOf("inbound/bh/b.xml")).isNotEqualTo(hiv)
                .isNotNull();
        assertThat(labels.facilityOf("inbound/other/c.xml")).isNull();
        assertThat(labels.facilityOf(null)).isNull();

        Labels record = labels.labels(hiv);
        assertThat(record.confidentiality()).isEqualTo("R");
        assertThat(record.sensitivity()).containsExactly("HIV");
        assertThat(record.policy()).containsExactly("HIPAAPsyNotes");
        assertThat(labels.rowLabels(hiv).restricted()).isTrue();
        assertThat(labels.labels(null).confidentiality()).isEqualTo("N");
        assertThat(labels.rowLabels(null).restricted()).isTrue();
        assertThat(labels.knows(hiv)).isTrue();
        assertThat(labels.knows(null)).isTrue();
        assertThat(labels.knows("prefix-0000000000000000")).isFalse();
        assertThat(labels.labels("prefix-0000000000000000"))
                .isEqualTo(labels.labels(null));
    }

    /**
     * Every stage given the setting has its digest, an empty setting's
     * included, so a stage without labels is told apart from one with;
     * one not given it has none. Another intake's facilities aren't this
     * one's.
     */
    @Test
    void hasTheSettingsDigestAndOnlyItsIntakesFacilities()
    {
        LabelSettings read = LabelSettings.parse(settings()).settings();
        assertThat(StageLabels.of(read, "regional-feed").digest())
                .isEqualTo(read.digest());
        assertThat(StageLabels.of(LabelSettings.NONE, "regional-feed")
                .digest()).isEqualTo(LabelSettings.NONE.digest())
                .isNotEqualTo(read.digest());
        assertThat(StageLabels.NONE.digest()).isNull();
        StageLabels other = StageLabels.of(read, "elsewhere");
        assertThat(other.any()).isFalse();
        assertThat(other.facilityOf("inbound/hiv-clinic/a.xml")).isNull();
        assertThat(StageLabels.of(read, null).any()).isFalse();
    }

    /**
     * Prefixes one of which starts another are malformed: an item would
     * match both, and which applies would be unclear.
     */
    @Test
    void refusesPrefixesThatStartOneAnother()
    {
        Map<String, String> settings = settings();
        settings.put(AT + "facilities[2].prefix", "inbound/");
        settings.put(AT + "facilities[2].confidentiality", "R");
        settings.put(AT + "facilities[2].reason", "the whole feed");
        assertThat(LabelSettings.parse(settings).malformed())
                .contains(AT + "facilities");
        assertThat(LabelSettings.parse(settings()).malformed()).isEmpty();
    }

    /**
     * A regional feed labelled {@code N} with a policy code, with an HIV
     * clinic and a behavioural health clinic told by prefix.
     *
     * @return the settings, to change
     */
    private static Map<String, String> settings()
    {
        Map<String, String> settings = new TreeMap<>();
        settings.put(AT + "confidentiality", "N");
        settings.put(AT + "policy[0]", "HIPAAPsyNotes");
        settings.put(AT + "reason", "a regional feed");
        settings.put(AT + "facilities[0].prefix", "inbound/hiv-clinic/");
        settings.put(AT + "facilities[0].declared", "specialty");
        settings.put(AT + "facilities[0].confidentiality", "R");
        settings.put(AT + "facilities[0].sensitivity[0]", "HIV");
        settings.put(AT + "facilities[0].reason", "an HIV clinic");
        settings.put(AT + "facilities[1].prefix", "inbound/bh/");
        settings.put(AT + "facilities[1].declared", "specialty");
        settings.put(AT + "facilities[1].confidentiality", "R");
        settings.put(AT + "facilities[1].sensitivity[0]", "BH");
        settings.put(AT + "facilities[1].reason", "a behavioural clinic");
        return settings;
    }
}
