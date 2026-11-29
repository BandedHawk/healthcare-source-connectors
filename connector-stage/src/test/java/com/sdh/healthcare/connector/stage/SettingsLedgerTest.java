/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static org.assertj.core.api.Assertions.assertThat;

import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.runtime.compliance.SettingsLedger;
import java.time.Instant;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/**
 * {@link SettingsLedger}: a change to a stage's settings between starts
 * is found and named, never its value (UPGRADES.md §3.5).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class SettingsLedgerTest
{

    /** The scope of these tests. */
    private static final String SCOPE = "landing/test";

    /** The database. */
    private final DataSource dataSource = TestPostgres.dataSource();

    /** A schema of each test's own. */
    private final String schema = "settings_"
            + UUID.randomUUID().toString().replace("-", "").substring(0, 12);

    /** Creates the tests; JUnit runs each test on a new instance. */
    SettingsLedgerTest()
    {
    }

    /**
     * The first start records the settings; the same settings again find
     * nothing changed, with the same digest.
     */
    @Test
    void firstStartThenTheSame()
    {
        SettingsLedger.Changes first = record(settings());
        SettingsLedger.Changes again = record(settings());

        assertThat(first.first()).isTrue();
        assertThat(first.changed()).isEmpty();
        assertThat(first.count()).isEqualTo(3);
        assertThat(again.first()).isFalse();
        assertThat(again.changed()).isEmpty();
        assertThat(again.digest()).isEqualTo(first.digest()).hasSize(64);
    }

    /**
     * An intake moved from a directory to SFTP, a setting added and one
     * removed are each named, and the intake's change is marked.
     */
    @Test
    void namesWhatChanged()
    {
        SettingsLedger.Changes first = record(settings());
        SortedMap<String, String> moved = settings();
        moved.put("sdh.landing.source.type", "sftp");
        moved.put("sdh.landing.source.host", "sftp.example.org");
        moved.remove("sdh.queue.type");

        SettingsLedger.Changes changes = record(moved);

        assertThat(changes.changed()).containsExactly(
                Map.entry("sdh.landing.source.host", "added"),
                Map.entry("sdh.landing.source.type", "changed"),
                Map.entry("sdh.queue.type", "removed"));
        assertThat(changes.intake()).isTrue();
        assertThat(changes.digest()).isNotEqualTo(first.digest());
        assertThat(record(moved).changed()).isEmpty();
    }

    /** A change outside the intake isn't marked as the intake's. */
    @Test
    void otherChangesAreNotTheIntakes()
    {
        record(settings());
        SortedMap<String, String> other = settings();
        other.put("sdh.queue.type", "rabbitmq");

        SettingsLedger.Changes changes = record(other);

        assertThat(changes.changed()).containsOnlyKeys("sdh.queue.type");
        assertThat(changes.intake()).isFalse();
    }

    /**
     * A landing node's settings: a directory intake.
     *
     * @return them, by name
     */
    private static SortedMap<String, String> settings()
    {
        return new TreeMap<>(Map.of("sdh.landing.source.type", "directory",
                "sdh.landing.source.path", "/in", "sdh.queue.type",
                "kafka"));
    }

    /**
     * Records a start's settings.
     *
     * @param settings the settings
     * @return what was found
     */
    private SettingsLedger.Changes record(SortedMap<String, String> settings)
    {
        return SettingsLedger.record(dataSource, schema, SCOPE, settings,
                Instant.now());
    }
}
