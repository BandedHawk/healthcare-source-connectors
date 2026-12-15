/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage;

import com.sdh.healthcare.connector.core.accounting.AccountingChanges;
import com.sdh.healthcare.connector.core.accounting.AccountingCounts;
import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import com.sdh.healthcare.connector.core.accounting.AccountingReceipts;
import com.sdh.healthcare.connector.core.accounting.PointCount;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Callable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Turns the buyer's receipts taken after a period closed into changes for
 * its next amendment (docs/PIPELINE-ACCOUNTING.md §15), on the transform
 * stage's duties pod. For each closed period with receipts it hasn't
 * checked since, it counts the period's delivery again from gold and the
 * receipts, and keeps, in one transaction, each record's change of outcome
 * since the close and the records rejected or not delivered now. The
 * landing node signs them into the period's amendment.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class DeliveryWatch implements Callable<Integer>
{
    /** The log. */
    private static final Logger LOG =
            LoggerFactory.getLogger(DeliveryWatch.class);

    /** Counts a period's delivery again. */
    @FunctionalInterface
    public interface Recount
    {

        /**
         * The period's delivery now.
         *
         * @param span the period
         * @return its count; empty if the stage can't count it
         * @throws Exception if it can't be counted
         */
        Optional<PointCount> delivered(AccountingPeriod.Span span)
                throws Exception;
    }

    /** The receipts. */
    private final AccountingReceipts receipts;

    /** The changes kept for amendments. */
    private final AccountingChanges changes;

    /** The counts kept, as they stood at each close. */
    private final AccountingCounts counts;

    /** The periods. */
    private final AccountingPeriod periods;

    /** Counts a period's delivery again. */
    private final Recount recount;

    /** The time. */
    private final Clock clock;

    /**
     * Sets the watch up.
     *
     * @param receipts the receipts
     * @param changes  the changes kept for amendments
     * @param counts   the counts kept
     * @param periods  the periods
     * @param recount  counts a period's delivery again
     * @param clock    the time
     */
    public DeliveryWatch(AccountingReceipts receipts,
            AccountingChanges changes, AccountingCounts counts,
            AccountingPeriod periods, Recount recount, Clock clock)
    {
        this.receipts = Objects.requireNonNull(receipts, "receipts");
        this.changes = Objects.requireNonNull(changes, "changes");
        this.counts = Objects.requireNonNull(counts, "counts");
        this.periods = Objects.requireNonNull(periods, "periods");
        this.recount = Objects.requireNonNull(recount, "recount");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * Checks each closed period with receipts not yet checked.
     *
     * @return the periods it found new changes in
     * @throws Exception if they can't be read, counted or kept
     */
    @Override
    public Integer call() throws Exception
    {
        int found = 0;
        for (Map.Entry<String, Instant> closed
                : receipts.closedWithNewReceipts().entrySet())
        {
            String period = closed.getKey();
            AccountingPeriod.Span span = periods.containing(
                    Instant.parse(period));
            if (!span.name().equals(period))
            {
                // Of other periods than this pipeline's settings.
                continue;
            }
            // Taken before the count, so a receipt during it is checked
            // next time.
            Instant at = clock.instant();
            Optional<PointCount> now = recount.delivered(span);
            if (now.isEmpty())
            {
                continue;
            }
            int added = changes.record(period, PointCount.DELIVERED,
                    new AccountingChanges.Seen(changes(period,
                            closed.getValue()), now.get().failedOpen()), at);
            if (added > 0)
            {
                found++;
                LOG.info("accounting.changes stage={} period={} new={}",
                        PointCount.DELIVERED, period, added);
            }
        }
        return found;
    }

    /**
     * A period's delivery changes since its close.
     *
     * @param period   the period
     * @param closedAt its close
     * @return the changes, oldest first
     */
    List<AccountingChanges.Change> changes(String period, Instant closedAt)
    {
        // A record first reported after the close stood, at the close, as
        // not reported, or, where receipts were then waited for, missing.
        boolean reporting = counts.of(period).stream()
                .filter(count -> count.stage().equals(PointCount.DELIVERED))
                .anyMatch(count -> count.undeclared() == 0);
        String before = reporting ? AccountingReceipts.MISSING
                : AccountingReceipts.NOT_REPORTED;
        List<AccountingChanges.Change> found = new ArrayList<>();
        for (AccountingReceipts.Entry entry
                : receipts.since(period, closedAt))
        {
            found.add(new AccountingChanges.Change(period,
                    PointCount.DELIVERED,
                    AccountingChanges.deliveryKey(entry.recordId()), 0,
                    entry.number(), entry.at(), entry.previous() == null
                            ? before : entry.previous(), entry.outcome(),
                    entry.recordId()));
        }
        return found;
    }
}
