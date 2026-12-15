/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.core.accounting.AccountingCounts;
import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import com.sdh.healthcare.connector.core.accounting.PointTally;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link AccountingDuty}: which periods a run counts, that each count
 * is kept, and that without the shared control schema nothing is counted.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class AccountingDutyTest
{
    /** A time part way through a day. */
    private static final Instant NOON = Instant.parse("2026-12-15T12:00:00Z");

    /** The test database. */
    private final DataSource database = StageTestSupport.database();

    /**
     * A run counts the period under way and each that ended within the
     * deadline, oldest first.
     */
    @Test
    void countsThePeriodUnderWayAndThoseWithinTheDeadline()
    {
        AccountingPeriod days = AccountingPeriod.utcDays();
        AccountingPeriod fives = new AccountingPeriod(ZoneId.of("UTC"),
                Duration.ofMinutes(5));

        assertThat(AccountingDuty.spans(days, NOON, Duration.ofHours(24)))
                .extracting(AccountingPeriod.Span::name).containsExactly(
                        "2026-12-14T00:00:00Z", "2026-12-15T00:00:00Z");
        assertThat(AccountingDuty.spans(days, NOON, Duration.ofHours(36)))
                .extracting(AccountingPeriod.Span::name).containsExactly(
                        "2026-12-13T00:00:00Z", "2026-12-14T00:00:00Z",
                        "2026-12-15T00:00:00Z");
        assertThat(AccountingDuty.spans(days, NOON, Duration.ZERO))
                .extracting(AccountingPeriod.Span::name)
                .containsExactly("2026-12-15T00:00:00Z");
        assertThat(AccountingDuty.spans(fives, NOON.plusSeconds(60),
                Duration.ofMinutes(10)))
                .extracting(AccountingPeriod.Span::name).containsExactly(
                        "2026-12-15T11:50:00Z", "2026-12-15T11:55:00Z",
                        "2026-12-15T12:00:00Z");
    }

    /**
     * A run keeps each period's count, in place of the last, making the
     * table where it is missing.
     *
     * @throws Exception if a run fails
     */
    @Test
    void keepsEachPeriodsCount() throws Exception
    {
        String schema = StageTestSupport.freshSchema();
        StageTestSupport.registry(schema, "pod-a");
        List<String> counted = new ArrayList<>();
        AccountingDuty duty = AccountingDuty.of("split",
                (span, clock, grace, stuckAfter) ->
                {
                    counted.add(span.name());
                    return List.of(new PointTally(span.name(), "split",
                            clock.instant(), grace, stuckAfter).count());
                }, database, schema, AccountingSettings.DEFAULTS,
                () -> true, Clock.fixed(NOON, ZoneOffset.UTC));

        assertThat(duty.runOnce()).isEqualTo(2);
        assertThat(duty.runOnce()).isEqualTo(2);

        AccountingCounts kept = new AccountingCounts(database, schema);
        assertThat(counted).hasSize(4);
        assertThat(kept.periods(10)).containsExactly(
                "2026-12-15T00:00:00Z", "2026-12-14T00:00:00Z");
        assertThat(kept.of("2026-12-14T00:00:00Z")).singleElement()
                .satisfies(count -> assertThat(count.stage())
                        .isEqualTo("split"));
    }

    /**
     * Without the shared control schema nothing is counted on a schedule,
     * and wrong settings are refused.
     */
    @Test
    void isOffWithoutTheSharedSchemaAndRefusesWrongSettings()
    {
        AccountingDuty duty = AccountingDuty.of("split",
                (span, clock, grace, stuckAfter) -> List.of(), database,
                null, AccountingSettings.DEFAULTS, () -> true,
                Clock.systemUTC());
        duty.start();
        duty.close();

        assertThat(AccountingSettings.DEFAULTS.scheduled()).isTrue();
        assertThat(AccountingSettings.DEFAULTS.off().scheduled()).isFalse();
        assertThatThrownBy(() -> new AccountingSettings("UTC",
                Duration.ofMinutes(7), null, null, null, null, null, null,
                null, null, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AccountingSettings("Mars/Olympus",
                null, null, null, null, null, null, null, null, null, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AccountingSettings(null, null, null,
                null, Duration.ofHours(2), Duration.ofHours(1), null, null,
                null, null, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AccountingSettings(null, null, null,
                null, null, null, null, List.of("split", "convert"), null,
                null, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AccountingSettings(null, null, null,
                null, null, null, null, List.of("landing", "convert",
                        "split"), null, null, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AccountingSettings(null, null, null,
                Duration.ofHours(2), null, null, null, null, null,
                Duration.ofHours(3), null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(new AccountingSettings(null, null, null,
                Duration.ofMinutes(2), null, null, null, null, null, null, null)
                .declarationWait()).isEqualTo(Duration.ofMinutes(2));
    }
}
