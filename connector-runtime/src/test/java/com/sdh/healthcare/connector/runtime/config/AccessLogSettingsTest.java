/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.runtime.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

/**
 * Tests for {@link AccessLogSettings}: the subject register is off unless
 * a known jurisdiction is named, and then needs its own KEK.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class AccessLogSettingsTest
{

    /** Creates the tests; JUnit runs each test on a new instance. */
    AccessLogSettingsTest()
    {
    }

    /** With no jurisdiction named, the register is off and needs nothing. */
    @Test
    void offWithoutAJurisdiction()
    {
        AccessLogSettings settings = AccessLogSettings.from(
                new MockEnvironment());

        assertThat(settings.enabled()).isFalse();
        assertThat(settings.kek()).isNull();
        assertThat(settings.keptFor()).isEmpty();
        assertThat(AccessLogSettings.OFF.enabled()).isFalse();
    }

    /** A known jurisdiction turns it on, with the settings read. */
    @Test
    void onUnderAKnownJurisdiction()
    {
        AccessLogSettings settings = AccessLogSettings.from(
                new MockEnvironment()
                        .withProperty(AccessLogSettings.JURISDICTIONS,
                                " ontario-phipa , eu-ehds")
                        .withProperty("sdh.crypto.keys.access-subjects-kek",
                                "subjects/1")
                        .withProperty("sdh.stage.subject-columns",
                                "0=urn:mrn,2")
                        .withProperty("sdh.stage.subject-category", "lab")
                        .withProperty("sdh.access-log.categories",
                                "x12:837=claims")
                        .withProperty("sdh.access-log.retention", "2190d"));

        assertThat(settings.enabled()).isTrue();
        assertThat(settings.jurisdictions()).containsExactlyInAnyOrder(
                AccessLogSettings.ONTARIO_PHIPA, AccessLogSettings.EU_EHDS);
        assertThat(settings.kek()).isEqualTo("subjects/1");
        assertThat(settings.subjectColumns())
                .containsExactly("0=urn:mrn", "2");
        assertThat(settings.subjectCategory()).isEqualTo("lab");
        assertThat(settings.categories()).containsExactly("x12:837=claims");
        assertThat(settings.keptFor()).contains(Duration.ofDays(2190));
        assertThat(settings.purgeRemoves()).isFalse();
    }

    /**
     * An item purge keeps the register's rows unless the buyer's erasure
     * policy removes them, which Ontario's log can't allow (ACCESS-LOG.md
     * §7).
     */
    @Test
    void aPurgeKeepsTheRegisterUnlessThePolicyRemovesIt()
    {
        MockEnvironment eu = new MockEnvironment()
                .withProperty(AccessLogSettings.JURISDICTIONS, "eu-ehds")
                .withProperty("sdh.crypto.keys.access-subjects-kek",
                        "subjects/1");
        assertThat(AccessLogSettings.from(eu).purgeRemoves()).isFalse();
        eu.setProperty(AccessLogSettings.PURGE, " Remove ");
        assertThat(AccessLogSettings.from(eu).purgeRemoves()).isTrue();
        eu.setProperty(AccessLogSettings.PURGE, "keep");
        assertThat(AccessLogSettings.from(eu).purgeRemoves()).isFalse();
        eu.setProperty(AccessLogSettings.PURGE, "drop");
        assertThatThrownBy(() -> AccessLogSettings.from(eu))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("keep or remove");
        eu.setProperty(AccessLogSettings.PURGE, "remove");
        eu.setProperty(AccessLogSettings.JURISDICTIONS,
                "eu-ehds,ontario-phipa");
        assertThatThrownBy(() -> AccessLogSettings.from(eu))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ontario-phipa");
    }

    /**
     * An unknown jurisdiction, the register on without its KEK, and a
     * retention that isn't positive are refused.
     */
    @Test
    void refusesWhatItCantCarryOut()
    {
        assertThatThrownBy(() -> AccessLogSettings.from(new MockEnvironment()
                .withProperty(AccessLogSettings.JURISDICTIONS, "gdpr")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("gdpr");
        assertThatThrownBy(() -> AccessLogSettings.from(new MockEnvironment()
                .withProperty(AccessLogSettings.JURISDICTIONS,
                        AccessLogSettings.ONTARIO_PHIPA)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("access-subjects-kek");
        assertThatThrownBy(() -> AccessLogSettings.from(new MockEnvironment()
                .withProperty("sdh.access-log.retention", "0s")))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
