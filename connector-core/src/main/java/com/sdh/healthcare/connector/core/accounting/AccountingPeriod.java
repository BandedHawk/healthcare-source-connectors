/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Objects;
import java.util.UUID;

/**
 * The accounting periods of a pipeline (docs/PIPELINE-ACCOUNTING.md §10.1):
 * spans of landing time, read from the time in each item's UUIDv7 ID, so
 * every stage puts an item in the same period without reading another
 * stage's tables.
 *
 * <p>A period is a whole number of its length from the start of its day
 * in the zone: a day by default, or a divisor of a day (an hour, say) for a
 * large feed. Its name is its start, in ISO-8601 with the zone's offset,
 * such as {@code 2026-12-14T00:00Z}.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccountingPeriod
{
    /** A day, the longest period and the default. */
    public static final Duration DAY = Duration.ofDays(1);

    /** The zone whose days the periods divide. */
    private final ZoneId zone;

    /** How long each period is. */
    private final Duration length;

    /**
     * One period: where it starts and ends.
     *
     * @param start the first instant in it
     * @param end   the first instant after it
     */
    public record Span(Instant start, Instant end)
    {
        /**
         * Checks the span.
         *
         * @throws IllegalArgumentException if it doesn't end after it
         *                                  starts
         */
        public Span
        {
            Objects.requireNonNull(start, "start");
            Objects.requireNonNull(end, "end");
            if (!end.isAfter(start))
            {
                throw new IllegalArgumentException(
                        "A period must end after it starts");
            }
        }

        /**
         * Whether an instant is in the span.
         *
         * @param instant the instant
         * @return true if it is at or after the start and before the end
         */
        public boolean contains(Instant instant)
        {
            return !instant.isBefore(start) && instant.isBefore(end);
        }

        /**
         * Whether an item belongs to the span, by the time in its ID.
         *
         * @param itemId the item's ID, a version 7 UUID
         * @return true if its time is in the span
         */
        public boolean containsItem(UUID itemId)
        {
            return contains(landedAt(itemId));
        }

        /**
         * The span's name: its start, as ISO-8601.
         *
         * @return the name
         */
        public String name()
        {
            return start.toString();
        }
    }

    /**
     * Makes the periods.
     *
     * @param zone   the zone whose days the periods divide
     * @param length how long each period is: a day, or a whole number of
     *               minutes that divides a day
     * @throws IllegalArgumentException if the length doesn't divide a day
     */
    public AccountingPeriod(ZoneId zone, Duration length)
    {
        this.zone = Objects.requireNonNull(zone, "zone");
        this.length = Objects.requireNonNull(length, "length");
        boolean wholeMinutes = length.toSeconds() % 60 == 0
                && length.getNano() == 0;
        if (length.isNegative() || length.isZero() || !wholeMinutes
                || length.compareTo(DAY) > 0
                || DAY.toMinutes() % length.toMinutes() != 0)
        {
            throw new IllegalArgumentException("A period's length must be a"
                    + " whole number of minutes that divides a day");
        }
    }

    /**
     * The default: a day in UTC.
     *
     * @return the periods
     */
    public static AccountingPeriod utcDays()
    {
        return new AccountingPeriod(ZoneId.of("UTC"), DAY);
    }

    /**
     * When an item was landed, from the time in its ID.
     *
     * @param itemId the item's ID
     * @return the time
     * @throws IllegalArgumentException if the ID isn't a version 7 UUID
     */
    public static Instant landedAt(UUID itemId)
    {
        if (itemId.version() != 7)
        {
            throw new IllegalArgumentException(
                    "An item ID must be a version 7 UUID");
        }
        return Instant.ofEpochMilli(itemId.getMostSignificantBits() >>> 16);
    }

    /**
     * The period an item belongs to.
     *
     * @param itemId the item's ID
     * @return its period
     * @throws IllegalArgumentException if the ID isn't a version 7 UUID
     */
    public Span of(UUID itemId)
    {
        return containing(landedAt(itemId));
    }

    /**
     * The period an instant falls in. A day that a clock change makes 23
     * or 25 hours long is still one period; shorter periods are counted
     * from its start, and the last one ends with the day.
     *
     * @param instant the instant
     * @return its period
     */
    public Span containing(Instant instant)
    {
        LocalDate date = instant.atZone(zone).toLocalDate();
        ZonedDateTime dayStart = date.atStartOfDay(zone);
        ZonedDateTime dayEnd = date.plusDays(1).atStartOfDay(zone);
        if (length.equals(DAY))
        {
            return new Span(dayStart.toInstant(), dayEnd.toInstant());
        }
        long minutes = Duration.between(dayStart.toInstant(), instant)
                .toMinutes();
        long step = length.toMinutes();
        Instant start = dayStart.toInstant()
                .plus(Duration.ofMinutes(minutes / step * step));
        Instant end = start.plus(length);
        if (end.isAfter(dayEnd.toInstant()))
        {
            end = dayEnd.toInstant();
        }
        return new Span(start, end);
    }

    /**
     * The smallest and largest item IDs a period can hold, for a range
     * scan on an indexed item ID: Postgres compares UUIDs byte by byte, so
     * UUIDv7s sort by their time first.
     *
     * @param span the period
     * @return the lowest ID at its start and the highest before its end
     */
    public static UUID[] idRange(Span span)
    {
        long low = span.start().toEpochMilli() << 16;
        long high = ((span.end().toEpochMilli() - 1) << 16) | 0xFFFFL;
        return new UUID[] {new UUID(low, 0L),
            new UUID(high, 0xFFFF_FFFF_FFFF_FFFFL)};
    }

    /**
     * The zone.
     *
     * @return the zone whose days the periods divide
     */
    public ZoneId zone()
    {
        return zone;
    }

    /**
     * The length.
     *
     * @return how long each period is
     */
    public Duration length()
    {
        return length;
    }
}
