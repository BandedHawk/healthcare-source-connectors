/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.core.accounting.AccountingBalance;
import com.sdh.healthcare.connector.core.accounting.AccountingCounts;
import com.sdh.healthcare.connector.core.accounting.CountProbe;
import com.sdh.healthcare.connector.core.accounting.PointCount;
import com.sdh.healthcare.connector.core.accounting.SetDigest;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import java.io.PrintStream;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;

/**
 * An operator's look into one period's count at a stage, never kept
 * (docs/PIPELINE-ACCOUNTING.md §16): {@code accounting-bucket} names the
 * identifiers in one bucket of the set digests, to find what an
 * unexplained line is about, and {@code accounting-drill} recounts the
 * period leaving one item out, as if it were lost there, to show the
 * report would catch it. Neither reads a record, deletes anything, or
 * keeps or signs a count.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class DrillCommands
{
    /** Not instantiated: this class only has static methods. */
    private DrillCommands()
    {
    }

    /**
     * The commands.
     *
     * @param <C> what they read from
     * @return {@code accounting-bucket} and {@code accounting-drill}
     */
    public static <C extends AccountingAdmin>
            List<AdminCommand<C>> all()
    {
        return List.of(new BucketCommand<>(), new DrillCommand<>());
    }

    /**
     * Counts a stage's points of a period under a probe, keeping nothing.
     *
     * @param <C>     what it reads from
     * @param probe   the probe
     * @param period  the period
     * @param context the stage
     * @return the points counted
     * @throws Exception if the count fails
     */
    private static <C extends AccountingAdmin> List<PointCount> count(
            CountProbe probe, AccountingCommands.Period period, C context)
            throws Exception
    {
        return probe.during(() -> context.countPoints(period.span(),
                Clock.systemUTC(), AccountingCommands.GRACE,
                AccountingCommands.STUCK, period.schema()));
    }

    /**
     * An identifier, as answered.
     *
     * @param element the identifier at its point
     * @return its fields
     */
    private static Map<String, Object> element(CountProbe.Element element)
    {
        return Answers.object("point", element.stage(), "side",
                element.side(), "element", element.element(), "bucket",
                element.bucket());
    }

    /**
     * Names the identifiers in one bucket of a period's set digests at
     * this stage.
     *
     * @param <C> what it reads from
     */
    static final class BucketCommand<C extends AccountingAdmin>
            implements CliOperation<C, BucketCommand.Request,
                    BucketCommand.Result>,
            Answering<BucketCommand.Result>
    {
        /**
         * What is asked.
         *
         * @param period the period
         * @param bucket the bucket
         */
        record Request(AccountingCommands.Period period, int bucket)
        {
        }

        /**
         * What was found.
         *
         * @param stage  the stage
         * @param period the period's name
         * @param bucket the bucket
         * @param found  the identifiers in it, at each point counted
         */
        record Result(String stage, String period, int bucket,
                List<CountProbe.Element> found)
        {
        }

        /** Creates the command. */
        BucketCommand()
        {
        }

        @Override
        public Permission permission()
        {
            return Permission.PIPELINE_VIEW;
        }

        @Override
        public Kind kind()
        {
            return Kind.QUERY;
        }

        @Override
        public String name()
        {
            return "accounting-bucket";
        }

        @Override
        public String usage()
        {
            return """
                    accounting-bucket --schema <s> --bucket <n>
                            [--period <p>] [--zone <z>] [--length <m>]
                        Names what this stage counted in one bucket of a
                        period's set digests, coming in and passed on: item
                        IDs, or <item>:<n> from split on. Run it at both
                        stages of a link whose bucket differs, as
                        accounting lists it; what one has and the other
                        hasn't is the unexplained item. Counts afresh and
                        keeps nothing.
                    """ + AccountingCommands.PERIOD_USAGE.indent(4)
                    .stripTrailing();
        }

        @Override
        public Set<String> options()
        {
            Set<String> options = new HashSet<>(
                    AccountingCommands.PERIOD_OPTIONS);
            options.add("bucket");
            return options;
        }

        @Override
        public Set<String> flags()
        {
            return Set.of();
        }

        @Override
        public Request bind(AdminArgs arguments, C context)
        {
            String text = arguments.option("bucket").orElseThrow(() ->
                    new AdminArgs.UsageException("--bucket is required: a"
                            + " bucket that differs, as accounting lists"
                            + " it"));
            int bucket;
            try
            {
                bucket = Integer.parseInt(text);
            }
            catch (NumberFormatException notNumber)
            {
                bucket = -1;
            }
            if (bucket < 0 || bucket >= SetDigest.BUCKETS)
            {
                throw new AdminArgs.UsageException("--bucket must be 0 to "
                        + (SetDigest.BUCKETS - 1));
            }
            return new Request(AccountingCommands.period(arguments,
                    Clock.systemUTC()), bucket);
        }

        @Override
        public Result run(Request request, C context, Invocation invocation)
                throws Exception
        {
            invocation.audit().add(Attr.STAGE, context.stage());
            invocation.audit().add(Attr.PERIOD,
                    request.period().span().name());
            CountProbe probe = CountProbe.gathering(request.bucket());
            count(probe, request.period(), context);
            invocation.audit().add(Attr.COUNT, probe.found().size());
            return new Result(context.stage(),
                    request.period().span().name(), request.bucket(),
                    probe.found());
        }

        @Override
        public void print(Result result, PrintStream out)
        {
            out.println("period " + result.period() + ", bucket "
                    + result.bucket() + " at " + result.stage() + ": "
                    + result.found().size() + " found");
            for (CountProbe.Element element : result.found())
            {
                out.println("  " + element.stage() + " " + element.side()
                        + " " + element.element());
            }
        }

        @Override
        public Map<String, Object> answer(Result result)
        {
            return Answers.object("stage", result.stage(), "period",
                    result.period(), "bucket", result.bucket(), "found",
                    Answers.list(result.found(), DrillCommands::element));
        }
    }

    /**
     * Recounts a period at this stage leaving one item out, and balances
     * that against the other stages' kept counts, to show the report
     * would catch the item lost.
     *
     * @param <C> what it reads from
     */
    static final class DrillCommand<C extends AccountingAdmin>
            implements CliOperation<C, DrillCommand.Request,
                    DrillCommand.Result>,
            Answering<DrillCommand.Result>
    {
        /**
         * What is asked.
         *
         * @param period the period
         * @param item   the item to leave out
         * @param ticket the drill's ticket
         */
        record Request(AccountingCommands.Period period, UUID item,
                String ticket)
        {
        }

        /**
         * What the drill showed.
         *
         * @param stage    the stage
         * @param item     the item left out
         * @param ticket   the drill's ticket
         * @param left     what the item was at each point, left out
         * @param expected the buckets a balance should find differing
         * @param verdict  the balance with this stage's counts so made
         * @param caught   true if a link newly differs in one of them, so
         *                 the balance is UNEXPLAINED, or OPEN while
         *                 something in the period is
         */
        record Result(String stage, UUID item, String ticket,
                List<CountProbe.Element> left, Set<Integer> expected,
                AccountingBalance.Verdict verdict, boolean caught)
        {
        }

        /** Creates the command. */
        DrillCommand()
        {
        }

        @Override
        public Permission permission()
        {
            return Permission.PIPELINE_OPERATE;
        }

        @Override
        public Kind kind()
        {
            return Kind.ACTION;
        }

        @Override
        public String name()
        {
            return "accounting-drill";
        }

        @Override
        public String usage()
        {
            return """
                    accounting-drill --schema <s> --period <p>
                            --item <id> --ticket <ref> [--zone <z>]
                            [--length <m>]
                        A drill: recounts a past period at this stage
                        leaving the item out, as if it were lost here, and
                        balances that against the other stages' kept
                        counts. CAUGHT if a stage against the next newly
                        differs in the item's bucket; MISSED otherwise,
                        which is a fault to report. Deletes nothing, keeps
                        and signs nothing. Choose a closed period, so its
                        balance shows UNEXPLAINED, and an item this stage
                        holds in it.
                    """ + AccountingCommands.PERIOD_USAGE.indent(4)
                    .stripTrailing();
        }

        @Override
        public Set<String> options()
        {
            Set<String> options = new HashSet<>(
                    AccountingCommands.PERIOD_OPTIONS);
            options.add("item");
            options.add("ticket");
            return options;
        }

        @Override
        public Set<String> flags()
        {
            return Set.of();
        }

        @Override
        public Request bind(AdminArgs arguments, C context)
        {
            if (arguments.option("period").isEmpty())
            {
                throw new AdminArgs.UsageException("--period is required:"
                        + " a past period every stage has counted");
            }
            String text = arguments.option("item").orElseThrow(() ->
                    new AdminArgs.UsageException("--item is required: an"
                            + " item this stage holds in the period"));
            UUID item;
            try
            {
                item = UUID.fromString(text);
            }
            catch (IllegalArgumentException notId)
            {
                throw new AdminArgs.UsageException("--item must be an item"
                        + " ID");
            }
            return new Request(AccountingCommands.period(arguments,
                    Clock.systemUTC()), item, DataCommands.ticket(arguments));
        }

        @Override
        public Result run(Request request, C context, Invocation invocation)
                throws Exception
        {
            String name = request.period().span().name();
            invocation.audit().add(Attr.STAGE, context.stage());
            invocation.audit().add(Attr.PERIOD, name);
            invocation.audit().add(Attr.ITEM_ID, request.item());
            invocation.audit().add(Attr.TICKET, request.ticket());
            CountProbe probe = CountProbe.hiding(request.item());
            List<PointCount> drilled = count(probe, request.period(),
                    context);
            if (probe.heldAt().isEmpty())
            {
                throw new AdminArgs.UsageException("This stage holds no"
                        + " such item in that period");
            }
            List<PointCount> kept = new AccountingCounts(
                    context.accountingDatabase(), request.period().schema())
                    .of(name);
            AccountingBalance.Verdict before = AccountingBalance.of(name,
                    request.period().stages(), kept);
            Map<String, PointCount> mixed = new LinkedHashMap<>();
            for (PointCount count : kept)
            {
                mixed.put(count.stage(), count);
            }
            for (PointCount count : drilled)
            {
                mixed.put(count.stage(), count);
            }
            AccountingBalance.Verdict after = AccountingBalance.of(name,
                    request.period().stages(), new ArrayList<>(
                            mixed.values()));
            Set<Integer> expected = new TreeSet<>();
            for (CountProbe.Element element : probe.left())
            {
                expected.add(element.bucket());
            }
            // Caught where a stage against the next newly differs in the
            // item's bucket. The balance calls that UNEXPLAINED once
            // nothing in the period is open, OPEN while something is.
            boolean caught = after.state()
                    != AccountingBalance.State.BALANCED
                    && newlyDiffering(before, after).stream()
                            .anyMatch(expected::contains);
            invocation.audit().add(Attr.STATE, caught ? "caught" : "missed");
            return new Result(context.stage(), request.item(),
                    request.ticket(), probe.left(), expected, after, caught);
        }

        /**
         * The buckets that differ in a link after but not before.
         *
         * @param before the balance as kept
         * @param after  the balance with the drill's counts
         * @return the buckets
         */
        private static Set<Integer> newlyDiffering(
                AccountingBalance.Verdict before,
                AccountingBalance.Verdict after)
        {
            Map<String, List<Integer>> was = new LinkedHashMap<>();
            for (AccountingBalance.Link link : before.links())
            {
                was.put(link.from() + ">" + link.to(), link.differing());
            }
            Set<Integer> now = new TreeSet<>();
            for (AccountingBalance.Link link : after.links())
            {
                List<Integer> old = was.getOrDefault(link.from() + ">"
                        + link.to(), List.of());
                for (Integer bucket : link.differing())
                {
                    if (!old.contains(bucket))
                    {
                        now.add(bucket);
                    }
                }
            }
            return now;
        }

        @Override
        public void print(Result result, PrintStream out)
        {
            out.println("drill " + result.ticket() + ": item "
                    + result.item() + " left out at " + result.stage()
                    + ", period " + result.verdict().period() + ": "
                    + (result.caught() ? "CAUGHT" : "MISSED") + " (balance "
                    + result.verdict().state() + ")");
            out.println("  expected to differ in buckets "
                    + result.expected());
            for (AccountingBalance.Link link : result.verdict().links())
            {
                if (!link.equal())
                {
                    out.println("  " + link.from() + " -> " + link.to()
                            + ": buckets " + link.differing() + " differ");
                }
            }
            for (String reason : result.verdict().reasons())
            {
                out.println("  - " + reason);
            }
        }

        @Override
        public Map<String, Object> answer(Result result)
        {
            return Answers.object("stage", result.stage(), "itemId",
                    result.item().toString(), "ticket", result.ticket(),
                    "outcome", result.caught() ? "CAUGHT" : "MISSED",
                    "left", Answers.list(result.left(),
                            DrillCommands::element),
                    "expectedBuckets", List.copyOf(result.expected()),
                    "balance", AccountingCommands.balance(result.verdict()));
        }
    }
}
