/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import com.sdh.healthcare.connector.core.accounting.AccountingBalance;
import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import com.sdh.healthcare.connector.runtime.config.CommonSettings;
import java.time.DateTimeException;
import java.time.Duration;
import java.util.List;
import java.time.ZoneId;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * How a stage counts its point of each period on a schedule
 * (docs/PIPELINE-ACCOUNTING.md §10.7), {@code sdh.accounting.*}. Every stage
 * of a pipeline must be given the same zone and length, or their counts
 * name different periods and never balance. The counts are kept in the
 * pipeline's shared control schema, {@code sdh.control.shared-schema},
 * which the stage's workers must then be given as its control API is;
 * without it nothing is counted on a schedule.
 *
 * @param zone     the zone whose days the periods divide; UTC by default
 * @param length   how long a period is: a day (the default), or a whole
 *                 number of minutes that divides a day
 * @param interval how often the stage counts; zero turns counting on a
 *                 schedule off
 * @param deadline how long after a period ends it is still counted, as
 *                 the time a period has to close
 *                 (docs/PIPELINE-ACCOUNTING.md §4.1)
 * @param grace    how long an item may be open, since it landed, before it
 *                 is late
 * @param stuck    how long before it is stuck
 * @param key      the pipeline's accounting key, which signs a closed
 *                 period's report (§4.2): at the landing node only, which
 *                 closes periods; null elsewhere, or not to close
 * @param stages   the points a period is balanced across, in the
 *                 pipeline's order: all five by default; a pipeline with
 *                 no transform stage names {@code landing}, {@code split}
 *                 and {@code convert}
 * @param acknowledgeWithin how long a period closed with exceptions may go
 *                 unacknowledged before the landing node counts it for the
 *                 alert (§13)
 * @param declarationWait how long a unit a producer declared may be still
 *                 to come, from when it was declared, before the
 *                 producer's point counts it as not as declared (§14);
 *                 6 hours by default, or the deadline if that is
 *                 shorter, and no longer than the deadline
 * @param receipts whether the buyer's loader must report its delivery of
 *                 gold's records (§15): {@code optional} by default, when
 *                 a period closes without receipts; {@code required},
 *                 when it waits for them. Read at the transform stage
 * @author Jonas Barnett
 * @since 0.1.0
 */
@ConfigurationProperties("sdh.accounting")
public record AccountingSettings(@DefaultValue("UTC") String zone,
        @DefaultValue("1d") Duration length,
        @DefaultValue("15m") Duration interval,
        @DefaultValue("24h") Duration deadline,
        @DefaultValue("1h") Duration grace,
        @DefaultValue("6h") Duration stuck, CommonSettings.Signing key,
        List<String> stages, @DefaultValue("3d") Duration acknowledgeWithin,
        Duration declarationWait, Receipts receipts)
{

    /** Whether the buyer's loader must report its delivery (§15). */
    public enum Receipts
    {

        /**
         * A period closes without receipts, its delivery not reported;
         * once any is reported for it, every record is waited for.
         */
        OPTIONAL,

        /** A period waits for every record's receipt. */
        REQUIRED
    }

    /** The settings' prefix, for messages. */
    public static final String PREFIX = "sdh.accounting";

    /** The defaults: UTC days, every 15 minutes, a deadline of 24 hours. */
    public static final AccountingSettings DEFAULTS = new AccountingSettings(
            "UTC", AccountingPeriod.DAY, Duration.ofMinutes(15),
            Duration.ofHours(24), Duration.ofHours(1), Duration.ofHours(6),
            null, null, Duration.ofDays(3), Duration.ofHours(6),
            Receipts.OPTIONAL);

    /**
     * Checks the settings.
     *
     * @param zone     the zone
     * @param length   the period's length
     * @param interval how often
     * @param deadline how long a period is counted after it ends
     * @param grace    when an item is late
     * @param stuck    when it is stuck
     * @param key      the accounting key; null if none
     * @param stages   the points balanced; null for all five
     * @param acknowledgeWithin how long before an unacknowledged period
     *                 counts for the alert
     * @param declarationWait how long a declared unit may be still to come
     * @param receipts whether delivery receipts are required
     * @throws IllegalArgumentException if one is wrong
     */
    public AccountingSettings
    {
        zone = zone == null ? "UTC" : zone;
        length = length == null ? AccountingPeriod.DAY : length;
        interval = interval == null ? Duration.ofMinutes(15) : interval;
        deadline = deadline == null ? Duration.ofHours(24) : deadline;
        grace = grace == null ? Duration.ofHours(1) : grace;
        stuck = stuck == null ? Duration.ofHours(6) : stuck;
        acknowledgeWithin = acknowledgeWithin == null ? Duration.ofDays(3)
                : acknowledgeWithin;
        receipts = receipts == null ? Receipts.OPTIONAL : receipts;
        if (declarationWait == null)
        {
            declarationWait = deadline.isPositive()
                    && deadline.compareTo(Duration.ofHours(6)) < 0
                            ? deadline : Duration.ofHours(6);
        }
        if (!declarationWait.isPositive() || (deadline.isPositive()
                && declarationWait.compareTo(deadline) > 0))
        {
            throw new IllegalArgumentException(PREFIX + ".declaration-wait"
                    + " must be positive and no longer than the deadline");
        }
        if (acknowledgeWithin.isNegative())
        {
            throw new IllegalArgumentException(PREFIX
                    + ".acknowledge-within may not be negative");
        }
        if (interval.isNegative() || deadline.isNegative()
                || !grace.isPositive() || stuck.compareTo(grace) < 0)
        {
            throw new IllegalArgumentException(PREFIX + ": interval and"
                    + " deadline may not be negative, grace must be"
                    + " positive and stuck no shorter than grace");
        }
        periods(zone, length);
        stages = stages == null || stages.isEmpty()
                ? AccountingBalance.STAGES : List.copyOf(stages);
        if (!stages.get(0).equals("landing")
                || !AccountingBalance.STAGES.containsAll(stages)
                || !stages.equals(AccountingBalance.STAGES.stream()
                        .filter(stages::contains).toList()))
        {
            throw new IllegalArgumentException(PREFIX + ".stages must start"
                    + " with landing and name points of "
                    + AccountingBalance.STAGES + " in that order, once each");
        }
    }

    /**
     * The periods counted.
     *
     * @return the periods
     */
    public AccountingPeriod periods()
    {
        return periods(zone, length);
    }

    /**
     * The same settings with counting on a schedule off.
     *
     * @return the settings, their interval zero
     */
    public AccountingSettings off()
    {
        return new AccountingSettings(zone, length, Duration.ZERO, deadline,
                grace, stuck, key, stages, acknowledgeWithin,
                declarationWait, receipts);
    }

    /**
     * How long after a period ends the transform stage waits for a
     * record's receipt, where receipts are sent, before it counts the
     * record not delivered (§15): an hour short of the deadline, so the
     * period can close by it, or half the deadline if that is two hours or
     * less.
     *
     * @return the wait
     */
    public Duration receiptWait()
    {
        return deadline.compareTo(Duration.ofHours(2)) > 0
                ? deadline.minusHours(1) : deadline.dividedBy(2);
    }

    /**
     * Whether the stage counts on a schedule.
     *
     * @return true unless the interval is zero
     */
    public boolean scheduled()
    {
        return interval.isPositive();
    }

    /**
     * The periods, checked.
     *
     * @param zone   the zone
     * @param length the length
     * @return the periods
     * @throws IllegalArgumentException if the zone isn't one, or the
     *                                  length doesn't divide a day
     */
    private static AccountingPeriod periods(String zone, Duration length)
    {
        try
        {
            return new AccountingPeriod(ZoneId.of(zone), length);
        }
        catch (DateTimeException | IllegalArgumentException wrong)
        {
            throw new IllegalArgumentException(PREFIX + ".zone must be a"
                    + " time zone, and " + PREFIX + ".length a day or"
                    + " whole minutes that divide one", wrong);
        }
    }
}
