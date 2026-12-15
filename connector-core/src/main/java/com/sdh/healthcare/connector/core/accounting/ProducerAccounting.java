/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Counts the producer's point, A (docs/PIPELINE-ACCOUNTING.md §5, §14):
 * what producers declared against what the landing node holds. The landing
 * node counts it beside its own point, from the same items.
 *
 * <ul>
 * <li>Each item of the period with declared units: each unit is in, and
 * passed on if it arrived as declared or not as declared (a size or
 * SHA-256 that differs). A queue's or table's item only shows it was
 * declared: its units are counted with its batch.</li>
 * <li>Each item with none: undeclared; at an intake that requires
 * declarations, a unit still to come within the wait, then one not as
 * declared.</li>
 * <li>Each batch first declared in the period: its units still to come,
 * within the wait, then each one not as declared; a push batch not closed
 * is one unit to come; a queue's or table's units in and passed as they
 * arrive, any more than declared not as declared.</li>
 * </ul>
 *
 * <p>Not thread-safe.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ProducerAccounting
{
    /** What producers declared. */
    private final AccountingDeclared declared;

    /** The landing node's intake. */
    private final String intake;

    /** Whether the intake requires declarations. */
    private final boolean required;

    /** How long a declared unit may be still to come. */
    private final Duration wait;

    /** The time. */
    private final Clock clock;

    /** How long a unit may be open before it is late. */
    private final Duration grace;

    /** How long before it is stuck. */
    private final Duration stuckAfter;

    /**
     * Counts the producer's point.
     *
     * @param declared   what producers declared
     * @param intake     the landing node's intake
     * @param required   whether it requires declarations
     * @param wait       how long a declared unit may be still to come
     *                   before it counts as not as declared
     * @param clock      the time
     * @param grace      how long a unit may be open before it is late
     * @param stuckAfter how long before it is stuck
     */
    public ProducerAccounting(AccountingDeclared declared, String intake,
            boolean required, Duration wait, Clock clock, Duration grace,
            Duration stuckAfter)
    {
        this.declared = Objects.requireNonNull(declared, "declared");
        this.intake = Objects.requireNonNull(intake, "intake");
        this.required = required;
        this.wait = Objects.requireNonNull(wait, "wait");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.grace = Objects.requireNonNull(grace, "grace");
        this.stuckAfter = Objects.requireNonNull(stuckAfter, "stuckAfter");
    }

    /**
     * Counts a period.
     *
     * @param span  the period
     * @param items the items the landing node holds in it, each with its
     *              intake; null where the intake isn't known
     * @return the count
     * @throws IllegalStateException if the declarations can't be read
     */
    public PointCount count(AccountingPeriod.Span span,
            Map<UUID, String> items)
    {
        Instant now = clock.instant();
        PointTally tally = new PointTally(span.name(), PointCount.PRODUCER,
                now, grace, stuckAfter);
        Map<UUID, List<AccountingDeclared.Declared>> units =
                declared.ofItems(AccountingPeriod.idRange(span));
        for (Map.Entry<UUID, String> item : items.entrySet())
        {
            List<AccountingDeclared.Declared> found =
                    units.getOrDefault(item.getKey(), List.of());
            if (found.isEmpty())
            {
                undeclared(tally, item.getKey(), item.getValue(), now);
                continue;
            }
            for (AccountingDeclared.Declared unit : found)
            {
                if (unit.form() == AccountingDeclared.Form.QUEUE
                        || unit.form() == AccountingDeclared.Form.TABLE)
                {
                    continue;
                }
                boolean matched =
                        unit.outcome() == AccountingDeclared.Outcome.MATCHED;
                tally.addDeclared(1, matched ? 1 : 0, matched ? 0 : 1, 0,
                        now);
            }
        }
        for (AccountingDeclared.Batch batch : declared.batches(span, intake))
        {
            batch(tally, batch, now);
        }
        return tally.count();
    }

    /**
     * Counts an item no producer declared.
     *
     * @param tally  the tally
     * @param itemId the item
     * @param intake its intake; null if not known
     * @param now    the time
     */
    private void undeclared(PointTally tally, UUID itemId, String intake,
            Instant now)
    {
        if (!required || !this.intake.equals(intake))
        {
            tally.addUndeclared(1);
            return;
        }
        Instant landed = AccountingPeriod.landedAt(itemId);
        boolean waiting = Duration.between(landed, now).compareTo(wait) < 0;
        tally.addDeclared(1, 0, waiting ? 0 : 1, waiting ? 1 : 0, landed);
    }

    /**
     * Counts a batch's units not counted with an item.
     *
     * @param tally the tally
     * @param batch the batch
     * @param now   the time
     */
    private void batch(PointTally tally, AccountingDeclared.Batch batch,
            Instant now)
    {
        boolean waiting = Duration.between(batch.declaredAt(), now)
                .compareTo(wait) < 0;
        long toCome;
        long extra = 0;
        long arrived = 0;
        switch (batch.form())
        {
            case MANIFEST -> toCome = batch.unarrived();
            case PUSH ->
            {
                if (batch.closedAt() == null || batch.units() == null)
                {
                    // Its close is the unit to come.
                    toCome = 1;
                }
                else
                {
                    toCome = Math.max(0, batch.units() - batch.rows());
                    extra = Math.max(0, batch.rows() - batch.units());
                }
            }
            default ->
            {
                if (batch.units() == null)
                {
                    // Its count is the unit to come.
                    arrived = batch.arrived();
                    toCome = 1;
                }
                else
                {
                    arrived = Math.min(batch.arrived(), batch.units());
                    toCome = Math.max(0, batch.units() - batch.arrived());
                    extra = Math.max(0, batch.arrived() - batch.units());
                }
            }
        }
        if (toCome == 0 && extra == 0 && arrived == 0)
        {
            return;
        }
        long open = waiting ? toCome : 0;
        long missing = waiting ? 0 : toCome;
        tally.addDeclared(arrived + toCome + extra, arrived, missing + extra,
                open, batch.declaredAt());
    }
}
