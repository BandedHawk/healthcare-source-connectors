/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * One stage's count of its point for one period
 * (docs/PIPELINE-ACCOUNTING.md §2, §10.2). Counts are of the stage's unit:
 * items at landing and split, records at the record stages. No PHI: counts,
 * the product's item IDs and digests only.
 *
 * <p>The point's own sum is {@code in = passed + refused + failed + open},
 * over the items whose total is final. An item whose rows don't add up
 * counts in {@link #in} only; {@link #unbalanced} is by how many units
 * they miss, which must be none, and {@link #unbalancedItems} names some
 * of them.
 *
 * @param period          the period's name ({@link AccountingPeriod.Span})
 * @param stage           the stage counting: {@code landing},
 *                        {@code split}, {@code convert}, {@code transform}
 *                        or {@code gold}
 * @param countedAt       when it was counted
 * @param items           how many items of the period the stage holds
 * @param in              the units that came in
 * @param passed          the units passed on
 * @param refused         the units refused or given up at landing, each
 *                        answered to its producer or source; none at the
 *                        later stages
 * @param failedOpen      the units failed and open ({@code FAILED},
 *                        {@code REVISION_PENDING})
 * @param failedDeclined  the units failed and declined
 * @param failedSuperseded the units failed and superseded by something
 *                        counted in its own right
 * @param inProgress      the units not yet ended, within their grace
 * @param late            the units not yet ended, past their grace
 * @param stuck           the units not yet ended, past the stuck time
 * @param totalsPending   the items whose total from the stage before isn't
 *                        final yet, so their units can't yet be in
 *                        {@link #in}
 * @param unbalanced      the units of items whose rows don't add up
 * @param unsignedSet     at gold, the records made by a set deployed
 *                        unsigned, which balance but are counted apart;
 *                        none elsewhere
 * @param undeclared      at the producer's point, the items landed that no
 *                        producer declared; none elsewhere
 *                        (PIPELINE-ACCOUNTING.md §14)
 * @param mismatched      the units that don't match what their producer
 *                        declared: at the producer's point, a file or
 *                        request missing past the deadline, a size or
 *                        digest that differs, an item undeclared where
 *                        declaring is required; at split, an item whose
 *                        documents differ from those declared
 * @param purged          at landing and gold, the units passed on that an
 *                        operator's purge has since taken out, counted in
 *                        {@link #passed} too; none elsewhere
 * @param unbalancedItems up to {@value #MAX_LISTED} of those items
 * @param inDigest        the digest of what came in
 * @param outDigest       the digest of what was passed on
 */
public record PointCount(String period, String stage, Instant countedAt,
        long items, long in, long passed, long refused, long failedOpen,
        long failedDeclined, long failedSuperseded, long inProgress,
        long late, long stuck, long totalsPending, long unbalanced,
        long unsignedSet, long undeclared, long mismatched,
        long purged, List<UUID> unbalancedItems, SetDigest inDigest,
        SetDigest outDigest)
{
    /**
     * The producer's point, A (PIPELINE-ACCOUNTING.md §14): what producers
     * declared, counted by the landing node beside its own point. Its units
     * are declared files, requests or messages, and those that don't match
     * aren't passed on.
     */
    public static final String PRODUCER = "producer";

    /**
     * The point of gold's records delivered to the buyer's FHIR server
     * (PIPELINE-ACCOUNTING.md §15, point F), counted by the transform stage
     * beside gold, from the receipts its loader reports, and never linked:
     * a record not reported is counted as {@link #undeclared()}, one
     * rejected, or not delivered where receipts were sent, as failed and
     * open, and one reported that gold didn't make as {@link #mismatched()}.
     */
    public static final String DELIVERED = "delivered";

    /** How many unbalanced items a count names at most. */
    public static final int MAX_LISTED = 100;

    /**
     * Checks the count.
     *
     * @throws NullPointerException if a name, time or digest is missing
     */
    public PointCount
    {
        Objects.requireNonNull(period, "period");
        Objects.requireNonNull(stage, "stage");
        Objects.requireNonNull(countedAt, "countedAt");
        Objects.requireNonNull(inDigest, "inDigest");
        Objects.requireNonNull(outDigest, "outDigest");
        unbalancedItems = List.copyOf(unbalancedItems);
    }

    /**
     * The units failed, in every state.
     *
     * @return the count
     */
    public long failed()
    {
        return failedOpen + failedDeclined + failedSuperseded;
    }

    /**
     * The units not yet ended, at any age.
     *
     * @return the count
     */
    public long open()
    {
        return inProgress + late + stuck;
    }

    /**
     * Whether the point's own sum holds: everything that came in is passed
     * on, refused, failed or in progress, and nothing is unbalanced.
     *
     * @return true if it holds
     */
    public boolean sumHolds()
    {
        return unbalanced == 0
                && in == passed + refused + failed() + open()
                        + (PRODUCER.equals(stage) || DELIVERED.equals(stage)
                                ? mismatched : 0)
                        + (DELIVERED.equals(stage) ? undeclared : 0);
    }
}
