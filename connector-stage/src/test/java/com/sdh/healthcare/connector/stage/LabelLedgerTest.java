/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.groups.Tuple.tuple;

import com.sdh.healthcare.connector.core.TestPostgres;
import com.sdh.healthcare.connector.core.labels.LabelSettings;
import com.sdh.healthcare.connector.runtime.compliance.ComplianceProfile;
import com.sdh.healthcare.connector.runtime.compliance.LabelLedger;
import java.time.Instant;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/**
 * {@link LabelLedger}: an intake's labels compared with the last start's,
 * raised and lowered told apart, and a Part 2 intake's lowering refused
 * under a profile unless waived (DS4P-TAGGING.md §5.7, T5).
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class LabelLedgerTest
{

    /** The scope of these tests. */
    private static final String SCOPE = "transform/test";

    /** The Part 2 intake's settings' prefix. */
    private static final String SUD = "sdh.labels.intakes.clinic-sud.";

    /** The specialty intake's settings' prefix. */
    private static final String BH = "sdh.labels.intakes.bh-clinic.";

    /** The database. */
    private final DataSource dataSource = TestPostgres.dataSource();

    /** A schema of each test's own. */
    private final String schema = "labels_"
            + UUID.randomUUID().toString().replace("-", "").substring(0, 12);

    /** Creates the tests; JUnit runs each test on a new instance. */
    LabelLedgerTest()
    {
    }

    /**
     * The first start records the labels; the same labels again, reworded
     * reasons and all, find nothing changed, with the same digest.
     */
    @Test
    void firstStartThenTheSame()
    {
        LabelLedger.Changes first = record(settings(), null);
        Map<String, String> reworded = settings();
        reworded.put(SUD + "reason", "said another way");
        LabelLedger.Changes again = record(reworded, null);

        assertThat(first.first()).isTrue();
        assertThat(first.changed()).isEmpty();
        assertThat(again.first()).isFalse();
        assertThat(again.changed()).isEmpty();
        assertThat(again.digest()).isEqualTo(first.digest()).hasSize(64);
    }

    /**
     * A first start with no labels is still recorded, so labels added
     * later are an {@code added} change, not another first start.
     */
    @Test
    void labelsAddedLaterAreAChange()
    {
        assertThat(record(new TreeMap<>(), null).first()).isTrue();

        LabelLedger.Changes changes = record(settings(), null);

        assertThat(changes.first()).isFalse();
        assertThat(changes.changed()).extracting(LabelLedger.Change::intake,
                LabelLedger.Change::outcome).containsExactly(
                        tuple("bh-clinic", "added"),
                        tuple("clinic-sud", "added"));
    }

    /**
     * A raise is told from a lowering, which carries the intake's reason;
     * an intake whose labels are removed is {@code removed}.
     */
    @Test
    void raisedAndLoweredAreToldApart()
    {
        record(settings(), null);
        Map<String, String> changed = settings();
        changed.put(SUD + "confidentiality", "V");
        changed.put(BH + "confidentiality", "N");
        changed.put(BH + "reason", "no longer a specialty source");

        LabelLedger.Changes changes = record(changed, null);

        assertThat(changes.changed()).containsExactly(
                new LabelLedger.Change("bh-clinic", "lowered",
                        "no longer a specialty source", false),
                new LabelLedger.Change("clinic-sud", "raised", null, false));
        Map<String, String> removed = new TreeMap<>(changed);
        removed.keySet().removeIf(name -> name.startsWith(BH));
        assertThat(record(removed, null).changed()).containsExactly(
                new LabelLedger.Change("bh-clinic", "removed", null, false));
    }

    /**
     * Under the profile, a Part 2 intake lowered refuses start, naming the
     * intake and never a code or reason, and keeps the labels last seen;
     * with the waiver it starts.
     */
    @Test
    void loweringPart2IsRefusedUnlessWaived()
    {
        record(settings(), null);
        Map<String, String> lowered = settings();
        lowered.remove(SUD + "handling[0]");

        assertThatThrownBy(() -> record(lowered, null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("sdh.labels.intakes.clinic-sud")
                .hasMessageContaining("labels-lowering")
                .hasMessageNotContaining("NORDSCLCDS")
                .hasMessageNotContaining("Programme X");
        assertThatThrownBy(() -> record(lowered, null))
                .as("the labels last seen were kept")
                .isInstanceOf(IllegalStateException.class);

        LabelLedger.Changes waived = record(lowered, "mislabelled feed");
        assertThat(waived.changed()).containsExactly(new LabelLedger.Change(
                "clinic-sud", "lowered", "Programme X is a Part 2 program",
                false));
        assertThat(record(lowered, null).changed()).isEmpty();
    }

    /** With the profile off, a Part 2 lowering is a warning only. */
    @Test
    void withTheProfileOffALoweringIsAWarning()
    {
        record(settings(), null);
        Map<String, String> lowered = settings();
        lowered.put(SUD + "declared", "none");

        LabelLedger.Changes changes = LabelLedger.record(dataSource, schema,
                SCOPE, new LabelLedger.Started(LabelSettings.parse(lowered)
                        .settings(), ComplianceProfile.NONE, null),
                Instant.now());

        assertThat(changes.refused()).isFalse();
        assertThat(changes.changed()).extracting(LabelLedger.Change::outcome)
                .containsExactly("lowered");
    }

    /**
     * Records labels under the {@code hipaa} profile.
     *
     * @param settings the settings
     * @param waiver   the reason {@code labels-lowering} is waived; null
     *                 for none
     * @return what was found
     */
    private LabelLedger.Changes record(Map<String, String> settings,
            String waiver)
    {
        return LabelLedger.record(dataSource, schema, SCOPE,
                new LabelLedger.Started(LabelSettings.parse(settings)
                        .settings(), ComplianceProfile.HIPAA, waiver),
                Instant.now());
    }

    /**
     * A Part 2 intake and a specialty one.
     *
     * @return the settings, to change one at a time
     */
    private static Map<String, String> settings()
    {
        Map<String, String> settings = new TreeMap<>();
        settings.put(SUD + "declared", "part2");
        settings.put(SUD + "confidentiality", "R");
        settings.put(SUD + "policy[0]", "42CFRPart2");
        settings.put(SUD + "handling[0]", "NORDSCLCDS");
        settings.put(SUD + "reason", "Programme X is a Part 2 program");
        settings.put(BH + "declared", "specialty");
        settings.put(BH + "confidentiality", "R");
        settings.put(BH + "sensitivity[0]", "BH");
        settings.put(BH + "reason", "a behavioural health clinic");
        return settings;
    }
}
