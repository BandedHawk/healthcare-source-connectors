/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sdh.healthcare.connector.core.pipeline.UuidV7;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Tests {@link AccountingPeriod}.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class AccountingPeriodTest
{
    /** An item is in the UTC day its ID was minted in. */
    @Test
    void anItemIsInTheDayOfItsId()
    {
        Instant minted = Instant.parse("2026-12-14T23:59:59.999Z");
        UUID itemId = UuidV7.next(minted.toEpochMilli());

        AccountingPeriod.Span span = AccountingPeriod.utcDays().of(itemId);

        assertThat(AccountingPeriod.landedAt(itemId)).isEqualTo(minted);
        assertThat(span.start())
                .isEqualTo(Instant.parse("2026-12-14T00:00:00Z"));
        assertThat(span.end())
                .isEqualTo(Instant.parse("2026-12-15T00:00:00Z"));
        assertThat(span.name()).isEqualTo("2026-12-14T00:00:00Z");
    }

    /** Hourly periods divide the day. */
    @Test
    void hoursDivideTheDay()
    {
        AccountingPeriod hours =
                new AccountingPeriod(ZoneId.of("UTC"), Duration.ofHours(1));

        AccountingPeriod.Span span =
                hours.containing(Instant.parse("2026-12-14T13:45:00Z"));

        assertThat(span.start())
                .isEqualTo(Instant.parse("2026-12-14T13:00:00Z"));
        assertThat(span.end())
                .isEqualTo(Instant.parse("2026-12-14T14:00:00Z"));
    }

    /** A buyer's day with a clock change is one period of 25 hours. */
    @Test
    void aDayWithAClockChangeIsOnePeriod()
    {
        AccountingPeriod toronto = new AccountingPeriod(
                ZoneId.of("America/Toronto"), AccountingPeriod.DAY);

        AccountingPeriod.Span span =
                toronto.containing(Instant.parse("2026-11-01T12:00:00Z"));

        assertThat(Duration.between(span.start(), span.end()))
                .isEqualTo(Duration.ofHours(25));
    }

    /** The ID range of a period holds its items and no others. */
    @Test
    void theIdRangeHoldsThePeriodsItemsOnly()
    {
        AccountingPeriod.Span span = AccountingPeriod.utcDays()
                .containing(Instant.parse("2026-12-14T12:00:00Z"));
        UUID[] range = AccountingPeriod.idRange(span);
        UUID first = UuidV7.next(span.start().toEpochMilli());
        UUID last = UuidV7.next(span.end().toEpochMilli() - 1);
        UUID after = UuidV7.next(span.end().toEpochMilli());

        assertThat(unsigned(first, range[0])).isGreaterThanOrEqualTo(0);
        assertThat(unsigned(last, range[1])).isLessThanOrEqualTo(0);
        assertThat(unsigned(after, range[1])).isGreaterThan(0);
    }

    /** A length that doesn't divide a day, or a non-v7 ID, is refused. */
    @Test
    void refusesWhatItCantPlace()
    {
        assertThatThrownBy(() -> new AccountingPeriod(ZoneId.of("UTC"),
                Duration.ofMinutes(7)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AccountingPeriod(ZoneId.of("UTC"),
                Duration.ofDays(2)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AccountingPeriod.landedAt(UUID.randomUUID()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Compares two UUIDs as Postgres does, byte by byte.
     *
     * @param left  one
     * @param right the other
     * @return below, at or above zero as the first sorts before, with or
     *         after the second
     */
    private static int unsigned(UUID left, UUID right)
    {
        int high = Long.compareUnsigned(left.getMostSignificantBits(),
                right.getMostSignificantBits());
        return high != 0 ? high : Long.compareUnsigned(
                left.getLeastSignificantBits(),
                right.getLeastSignificantBits());
    }
}
