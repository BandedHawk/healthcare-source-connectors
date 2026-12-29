/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Gathers a stage's count of its point, item by item, as the stage's
 * counter reads its rows (docs/PIPELINE-ACCOUNTING.md §10.2). The counter
 * says what each item came in as, passed on, failed and left open; the
 * tally adds them up, sorts what is open by the item's age, and keeps the
 * two set digests.
 *
 * <p>Not thread-safe.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class PointTally
{
    /** The period's name. */
    private final String period;
    /** The probe watching the count, if an operator's look is under way. */
    private final CountProbe probe = CountProbe.current();

    /** The stage counting. */
    private final String stage;

    /** When the count is made. */
    private final Instant now;

    /** How long an item may be open before it is late. */
    private final Duration grace;

    /** How long an item may be open before it is stuck. */
    private final Duration stuckAfter;

    /** What came in. */
    private final SetDigest inDigest = new SetDigest();

    /** What was passed on. */
    private final SetDigest outDigest = new SetDigest();

    /** Some of the items whose rows don't add up. */
    private final List<UUID> unbalancedItems = new ArrayList<>();

    /** The items counted. */
    private long items;

    /** The units in. */
    private long in;

    /** The units passed on. */
    private long passed;

    /** The units refused or given up. */
    private long refused;

    /** The records made by a set deployed unsigned. */
    private long unsignedSet;

    /** The items no producer declared. */
    private long undeclared;

    /** The units that don't match what their producer declared. */
    private long mismatched;

    /** The units passed on and since purged by request. */
    private long purged;

    /** The units failed and open. */
    private long failedOpen;

    /** The units failed and declined. */
    private long failedDeclined;

    /** The units failed and superseded. */
    private long failedSuperseded;

    /** The units open, within the grace. */
    private long inProgress;

    /** The units open, past the grace. */
    private long late;

    /** The units open, past the stuck time. */
    private long stuck;

    /** The items whose total isn't final. */
    private long totalsPending;

    /** The units of items whose rows don't add up. */
    private long unbalanced;

    /**
     * Starts a tally.
     *
     * @param period     the period's name
     * @param stage      the stage counting
     * @param now        when the count is made
     * @param grace      how long an item may be open before it is late
     * @param stuckAfter how long before it is stuck
     */
    public PointTally(String period, String stage, Instant now,
            Duration grace, Duration stuckAfter)
    {
        this.period = period;
        this.stage = stage;
        this.now = now;
        this.grace = grace;
        this.stuckAfter = stuckAfter;
    }

    /**
     * One item's units, as its stage's rows give them.
     *
     * @param itemId     the item
     * @param in         the units it came in with; null if its total from
     *                   the stage before isn't final
     * @param inElement  what it came in as, for the in digest: its item ID,
     *                   or {@code <item>:<n>}; null if that isn't final,
     *                   when its units are still counted and checked
     * @param passed     the units it passed on
     * @param refused    the units refused or given up at landing
     * @param outElement what it passed on, for the out digest; null if its
     *                   end hasn't been sent
     * @param failedOpen       the units failed and open
     * @param failedDeclined   the units failed and declined
     * @param failedSuperseded the units failed and superseded
     * @param open       the units not yet ended
     * @param held       whether what it came in as isn't final only because
     *                   the stage before holds it with open failures, which
     *                   that stage's own count names: left out of the in
     *                   digest, but not a total still to come, so the
     *                   period can close with those failures as exceptions
     */
    public record Item(UUID itemId, Long in, String inElement, long passed,
            long refused, String outElement, long failedOpen,
            long failedDeclined,
            long failedSuperseded, long open, boolean held)
    {
        /**
         * An item not held by the stage before's failures.
         *
         * @param itemId           the item
         * @param in               the units it came in with, or null
         * @param inElement        what it came in as, or null
         * @param passed           the units it passed on
         * @param refused          the units refused or given up
         * @param outElement       what it passed on, or null
         * @param failedOpen       the units failed and open
         * @param failedDeclined   the units failed and declined
         * @param failedSuperseded the units failed and superseded
         * @param open             the units not yet ended
         */
        public Item(UUID itemId, Long in, String inElement, long passed,
                long refused, String outElement, long failedOpen,
                long failedDeclined, long failedSuperseded, long open)
        {
            this(itemId, in, inElement, passed, refused, outElement,
                    failedOpen, failedDeclined, failedSuperseded, open,
                    false);
        }
    }

    /**
     * Adds an item. An item whose total is final must add up: what came in
     * is passed on, failed or open; one that doesn't is unbalanced.
     *
     * @param item the item's units
     */
    public void add(Item item)
    {
        if (probe != null && probe.look(stage, item))
        {
            // A drill's item, left out as if lost here; never kept.
            return;
        }
        items++;
        if (item.outElement() != null)
        {
            outDigest.add(item.outElement());
        }
        if (item.in() == null)
        {
            totalsPending++;
            return;
        }
        // Units known, but what it came in as not yet final: counted and
        // checked, and left out of the in digest until it is. One held by
        // the stage before's open failures isn't awaited here: that stage
        // counts them, and the period closes with them as exceptions.
        if (item.inElement() == null)
        {
            if (!item.held())
            {
                totalsPending++;
            }
        }
        else
        {
            inDigest.add(item.inElement());
        }
        long accounted = item.passed() + item.refused() + item.failedOpen()
                + item.failedDeclined() + item.failedSuperseded()
                + item.open();
        if (accounted != item.in())
        {
            unbalanced += Math.abs(item.in() - accounted);
            if (unbalancedItems.size() < PointCount.MAX_LISTED)
            {
                unbalancedItems.add(item.itemId());
            }
            in += item.in();
            return;
        }
        in += item.in();
        passed += item.passed();
        refused += item.refused();
        failedOpen += item.failedOpen();
        failedDeclined += item.failedDeclined();
        failedSuperseded += item.failedSuperseded();
        Duration age = Duration.between(AccountingPeriod.landedAt(
                item.itemId()), now);
        if (age.compareTo(stuckAfter) >= 0)
        {
            stuck += item.open();
        }
        else if (age.compareTo(grace) >= 0)
        {
            late += item.open();
        }
        else
        {
            inProgress += item.open();
        }
    }

    /**
     * Adds units that came in and were refused before they were given an
     * item ID, so belong to no item: a push refused, a table rewrite
     * passed over. They are in neither digest.
     *
     * @param units how many
     */
    public void addRefused(long units)
    {
        in += units;
        refused += units;
    }

    /**
     * Adds records made by a set deployed unsigned: they balance, and are
     * counted apart (docs/PIPELINE-ACCOUNTING.md §2.1).
     *
     * @param records how many
     */
    public void addUnsignedSet(long records)
    {
        unsignedSet += records;
    }

    /**
     * Adds items no producer declared (PIPELINE-ACCOUNTING.md §14).
     *
     * @param count how many
     */
    public void addUndeclared(long count)
    {
        undeclared += count;
    }

    /**
     * Adds units that don't match what their producer declared
     * (PIPELINE-ACCOUNTING.md §14). Which they are is landing's to list.
     *
     * @param units how many
     */
    public void addMismatched(long units)
    {
        mismatched += units;
    }

    /**
     * Adds units passed on and since purged by an operator's request: they
     * balance, and are counted apart (PIPELINE-ACCOUNTING.md §10.2).
     *
     * @param units how many
     */
    public void addPurged(long units)
    {
        purged += units;
    }

    /**
     * Adds declared units at the producer's point, A
     * (PIPELINE-ACCOUNTING.md §14): those arrived as declared, those that
     * don't match, and those still to come, aged from when they were
     * declared.
     *
     * @param units      the units
     * @param passed     of those, arrived as declared
     * @param mismatched of those, not as declared
     * @param open       of those, still to come
     * @param since      when those to come were declared
     */
    public void addDeclared(long units, long passed, long mismatched,
            long open, Instant since)
    {
        items++;
        in += units;
        this.passed += passed;
        this.mismatched += mismatched;
        Duration age = Duration.between(since, now);
        if (age.compareTo(stuckAfter) >= 0)
        {
            stuck += open;
        }
        else if (age.compareTo(grace) >= 0)
        {
            late += open;
        }
        else
        {
            inProgress += open;
        }
    }

    /**
     * Adds gold's records of the period as delivered to the buyer
     * (PIPELINE-ACCOUNTING.md §15): each is an item of one unit.
     *
     * @param accepted    accepted by the buyer's server
     * @param rejected    rejected by it, or not delivered within the wait
     *                    where receipts were sent: failed and open
     * @param open        not yet reported, within the wait
     * @param notReported not reported where no receipt is asked for
     * @param unknown     reported, but not made by gold in the period
     * @param since       when the wait began: the period's end
     */
    public void addDelivery(long accepted, long rejected, long open,
            long notReported, long unknown, Instant since)
    {
        long units = accepted + rejected + open + notReported + unknown;
        items += units;
        in += units;
        passed += accepted;
        failedOpen += rejected;
        undeclared += notReported;
        mismatched += unknown;
        addDeclared(0, 0, 0, open, since);
        // addDeclared counts an item; these units are counted above.
        items--;
    }

    /**
     * The count.
     *
     * @return the count of the items added
     */
    public PointCount count()
    {
        return new PointCount(period, stage, now, items, in, passed,
                refused, failedOpen, failedDeclined, failedSuperseded,
                inProgress, late, stuck, totalsPending, unbalanced,
                unsignedSet, undeclared, mismatched, purged,
                unbalancedItems, inDigest, outDigest);
    }
}
