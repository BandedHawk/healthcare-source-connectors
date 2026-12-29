/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.accounting;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Balances a period from the stages' counts (docs/PIPELINE-ACCOUNTING.md
 * §2, §10.4): each point's own sum, and between each stage and the next,
 * what one passed on against what the other took in, compared by their set
 * digests.
 *
 * <p>The verdict is {@link State#BALANCED} only when every stage of the
 * pipeline has counted, nothing is open and every pair's sets are equal.
 * While anything is in progress, or a total is still to come, a difference
 * between two stages may be an item on its way, so the period is
 * {@link State#OPEN}. Once nothing is open, a difference can't be one: it
 * is {@link State#UNEXPLAINED}, with the buckets to list. The exception is
 * where the next stage holds items for a failure at a stage before
 * ({@link PointTally.Item#held}) and has taken in fewer items than were
 * passed on: a failure just settled may have passed one of them on, its end
 * still on its way, so the period stays open until that reaches it.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccountingBalance
{
    /** The stages of a pipeline, in order. */
    public static final List<String> STAGES =
            List.of("landing", "split", "convert", "transform", "gold");

    /** Not instantiated: this class only has static methods. */
    private AccountingBalance()
    {
    }

    /** A period's standing. */
    public enum State
    {
        /** Everything is accounted for, and nothing is open. */
        BALANCED,

        /** Something is still in progress, or a stage hasn't counted. */
        OPEN,

        /** Something can't be accounted for, and nothing is open. */
        UNEXPLAINED
    }

    /**
     * Between a stage and the next.
     *
     * @param from      the stage passing on
     * @param to        the stage taking in
     * @param passedOn  how many items the first passed on
     * @param takenIn   how many items the second took in
     * @param differing the buckets where the two sets differ
     */
    public record Link(String from, String to, long passedOn, long takenIn,
            List<Integer> differing)
    {
        /**
         * Copies the buckets.
         */
        public Link
        {
            differing = List.copyOf(differing);
        }

        /**
         * Whether the two sets are equal.
         *
         * @return true if no bucket differs
         */
        public boolean equal()
        {
            return differing.isEmpty();
        }
    }

    /**
     * A period's balance.
     *
     * @param period  the period's name
     * @param state   its standing
     * @param counts  the stages' counts, by stage, in pipeline order
     * @param missing the stages that haven't counted it
     * @param links   each stage against the next, where both counted
     * @param reasons why it isn't balanced, in words with counts only
     */
    public record Verdict(String period, State state,
            Map<String, PointCount> counts, List<String> missing,
            List<Link> links, List<String> reasons)
    {
        /**
         * Copies the parts, keeping the counts in the pipeline's order, so
         * a report lists them alike every time.
         */
        public Verdict
        {
            counts = Collections.unmodifiableMap(new LinkedHashMap<>(counts));
            missing = List.copyOf(missing);
            links = List.copyOf(links);
            reasons = List.copyOf(reasons);
        }
    }

    /**
     * Checks a pipeline's stages to balance across, as
     * {@code sdh.accounting.stages} names them.
     *
     * @param stages the stages; null or empty for all of {@link #STAGES}
     * @return them, checked
     * @throws IllegalArgumentException if they don't start with landing and
     *                                  name points of {@link #STAGES} in
     *                                  that order, once each
     */
    public static List<String> stages(List<String> stages)
    {
        List<String> checked = stages == null || stages.isEmpty() ? STAGES
                : List.copyOf(stages);
        if (!checked.get(0).equals("landing")
                || !checked.equals(STAGES.stream()
                        .filter(checked::contains).toList()))
        {
            throw new IllegalArgumentException("The stages must start"
                    + " with landing and name points of " + STAGES
                    + " in that order, once each");
        }
        return checked;
    }

    /**
     * Balances a period.
     *
     * @param period the period's name
     * @param stages the pipeline's stages, in order: a subset of
     *               {@link #STAGES}, for a pipeline that ends sooner
     * @param counts the stages' counts of it
     * @return the verdict
     */
    public static Verdict of(String period, List<String> stages,
            List<PointCount> counts)
    {
        Map<String, PointCount> byStage = new LinkedHashMap<>();
        // The producer's point (PIPELINE-ACCOUNTING.md §14) is shown first
        // and checked, never linked: items no producer declared land too.
        Optional<PointCount> producer = counts.stream().filter(count ->
                count.stage().equals(PointCount.PRODUCER)).findFirst();
        producer.ifPresent(count -> byStage.put(PointCount.PRODUCER, count));
        for (String stage : stages)
        {
            counts.stream().filter(count -> count.stage().equals(stage))
                    .findFirst().ifPresent(count -> byStage.put(stage, count));
        }
        // The buyer's delivery (§15) is shown last, checked, never linked:
        // gold is the pipeline's end; loading it is the buyer's.
        Optional<PointCount> delivered = counts.stream().filter(count ->
                count.stage().equals(PointCount.DELIVERED)).findFirst();
        delivered.ifPresent(count -> byStage.put(PointCount.DELIVERED,
                count));
        List<String> missing = new ArrayList<>(stages);
        missing.removeAll(byStage.keySet());
        List<String> reasons = new ArrayList<>();
        boolean open = !missing.isEmpty();
        boolean unexplained = false;
        for (String stage : missing)
        {
            reasons.add(stage + " hasn't counted the period");
        }
        if (producer.isPresent() && producer.get().undeclared() > 0)
        {
            reasons.add(PointCount.PRODUCER + ": "
                    + producer.get().undeclared() + " items undeclared");
        }
        if (delivered.isPresent() && delivered.get().undeclared() > 0)
        {
            reasons.add(PointCount.DELIVERED + ": "
                    + delivered.get().undeclared() + " records not reported");
        }
        for (PointCount count : byStage.values())
        {
            if (count.open() > 0 || count.totalsPending() > 0)
            {
                open = true;
                reasons.add(count.stage() + ": " + count.open()
                        + " in progress (" + count.late() + " late, "
                        + count.stuck() + " stuck), "
                        + count.totalsPending() + " items' totals to come");
            }
            if (count.failedOpen() > 0)
            {
                reasons.add(count.stage() + ": " + count.failedOpen()
                        + (count.stage().equals(PointCount.DELIVERED)
                                ? " rejected or not delivered"
                                : " failed and open"));
            }
            if (count.mismatched() > 0)
            {
                // An exception at A: the period closes with it.
                reasons.add(count.stage() + ": " + count.mismatched()
                        + (count.stage().equals(PointCount.PRODUCER)
                                ? " declared that don't match what arrived"
                                : count.stage().equals(PointCount.DELIVERED)
                                        ? " reported that gold didn't make"
                                                + " in the period"
                                        : " items whose documents differ"
                                                + " from those declared"));
            }
            if (count.unsignedSet() > 0)
            {
                // Counted apart; they balance (PIPELINE-ACCOUNTING §2.1).
                reasons.add(count.stage() + ": " + count.unsignedSet()
                        + " made by a set deployed unsigned");
            }
            if (count.purged() > 0)
            {
                // Passed on, then purged by request; they balance.
                reasons.add(count.stage() + ": " + count.purged()
                        + " purged by request");
            }
            if (!count.sumHolds())
            {
                unexplained = true;
                reasons.add(count.stage() + ": its own sum doesn't hold ("
                        + count.unbalanced() + " unbalanced in "
                        + count.unbalancedItems().size() + "+ items)");
            }
        }
        List<Link> links = new ArrayList<>();
        for (int position = 0; position + 1 < stages.size(); position++)
        {
            Optional<Link> link = link(byStage.get(stages.get(position)),
                    byStage.get(stages.get(position + 1)));
            link.ifPresent(links::add);
        }
        for (Link link : links)
        {
            if (!link.equal())
            {
                reasons.add(link.from() + " passed on " + link.passedOn()
                        + " items, " + link.to() + " took in "
                        + link.takenIn() + "; " + link.differing().size()
                        + " buckets differ");
            }
        }
        for (int position = 0; position + 1 < stages.size(); position++)
        {
            PointCount from = byStage.get(stages.get(position));
            PointCount to = byStage.get(stages.get(position + 1));
            long held = to == null ? 0 : held(to);
            if (from != null && held > 0
                    && from.outDigest().size() > to.inDigest().size())
            {
                open = true;
                reasons.add(to.stage() + ": " + held + " items held by a"
                        + " failure before it, and one passed on since may"
                        + " be on its way");
            }
        }
        boolean linksDiffer = links.stream().anyMatch(link -> !link.equal());
        State state;
        if (unexplained || (!open && linksDiffer))
        {
            state = State.UNEXPLAINED;
        }
        else if (open)
        {
            state = State.OPEN;
        }
        else
        {
            state = State.BALANCED;
        }
        return new Verdict(period, state, byStage, missing, links, reasons);
    }

    /**
     * How many of a stage's items are held by an open failure before it:
     * those neither taken in with a final total nor awaiting one.
     *
     * @param count the stage's count
     * @return how many
     */
    private static long held(PointCount count)
    {
        return Math.max(0, count.items() - count.inDigest().size()
                - count.totalsPending());
    }

    /**
     * Compares what one stage passed on with what the next took in.
     *
     * @param from the stage passing on; null if it hasn't counted
     * @param to   the stage taking in; null if it hasn't counted
     * @return the link; empty if either hasn't counted
     */
    private static Optional<Link> link(PointCount from, PointCount to)
    {
        if (from == null || to == null)
        {
            return Optional.empty();
        }
        return Optional.of(new Link(from.stage(), to.stage(),
                from.outDigest().size(), to.inDigest().size(),
                from.outDigest().differingBuckets(to.inDigest())));
    }
}
