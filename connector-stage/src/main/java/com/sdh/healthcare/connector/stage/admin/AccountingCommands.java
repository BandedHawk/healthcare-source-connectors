/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.core.accounting.AccountingBalance;
import com.sdh.healthcare.connector.core.accounting.AccountingCloses;
import com.sdh.healthcare.connector.core.accounting.AccountingCounts;
import com.sdh.healthcare.connector.core.accounting.AccountingPeriod;
import com.sdh.healthcare.connector.core.accounting.PointCount;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import java.io.PrintStream;
import java.time.Clock;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeParseException;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * The accounting commands (docs/PIPELINE-ACCOUNTING.md §10): each stage
 * counts its own point of a period and keeps the count in the pipeline's
 * shared control schema ({@code accounting-count}); any stage balances a
 * period from the counts kept ({@code accounting}). Counts, item IDs and
 * digests only: no PHI.
 *
 * <p>A period is named by its start. Every stage must count it with the
 * same zone and length, or the counts are of different periods.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccountingCommands
{
    /** How long an item may be open before it is late, by default. */
    static final Duration GRACE = Duration.ofHours(1);

    /** How long before it is stuck, by default. */
    static final Duration STUCK = Duration.ofHours(6);

    /** The options every accounting command takes. */
    static final Set<String> PERIOD_OPTIONS =
            Set.of("period", "zone", "length", "schema", "stages");

    /** The period options' usage, shared by the commands. */
    static final String PERIOD_USAGE = """
                --schema is the pipeline's shared control schema
                (control_<pipeline>, as sdh.control.shared-schema).
                --period is the period's first day, such as 2026-12-14,
                or its start, such as 2026-12-14T13:00:00Z; by default
                the last whole period. --zone (UTC) and --length, in
                minutes dividing a day (1440), must be the same at every
                stage. --stages, as sdh.accounting.stages, names the
                points balanced, such as landing,split,convert for a
                pipeline without transform; all by default.""";

    /** Not instantiated: this class only has static methods. */
    private AccountingCommands()
    {
    }

    /**
     * The commands.
     *
     * @param <C> what they read from
     * @return {@code accounting-count}, {@code accounting},
     *         {@code accounting-periods}, {@code accounting-report}, and
     *         {@link DrillCommands}' {@code accounting-bucket} and
     *         {@code accounting-drill}
     */
    public static <C extends AccountingAdmin>
            List<AdminCommand<C>> all()
    {
        List<AdminCommand<C>> all = new ArrayList<>(List.of(
                new CountCommand<>(), new BalanceCommand<>(),
                new PeriodsCommand<>(), new ReportCommand<>()));
        all.addAll(DrillCommands.<C>all());
        return List.copyOf(all);
    }

    /**
     * The landing node's command, besides {@link #all}: only its role may
     * write a period's standing.
     *
     * @param <C> what it reads from
     * @return {@code accounting-acknowledge}
     */
    public static <C extends AccountingAdmin>
            AdminCommand<C> acknowledge()
    {
        return new AcknowledgeCommand<>();
    }

    /**
     * Which period, where the counts are kept, and what is balanced.
     *
     * @param span   the period
     * @param schema the pipeline's shared control schema
     * @param stages the stages balanced, as {@code sdh.accounting.stages}
     */
    public record Period(AccountingPeriod.Span span, String schema,
            List<String> stages)
    {
    }

    /**
     * Counts the stage's points of a period and keeps them.
     *
     * @param <C> what it reads from
     */
    static final class CountCommand<C extends AccountingAdmin>
            implements CliOperation<C, CountCommand.Request, List<PointCount>>,
            Answering<List<PointCount>>
    {
        /**
         * What is asked.
         *
         * @param period     the period, and where counts are kept
         * @param grace      how long an item may be open before it is late
         * @param stuckAfter how long before it is stuck
         */
        record Request(Period period, Duration grace, Duration stuckAfter)
        {
        }

        /** Creates the command. */
        CountCommand()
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
            return "accounting-count";
        }

        @Override
        public String usage()
        {
            return """
                    accounting-count --schema <s> [--period <p>]
                            [--zone <z>] [--length <m>] [--grace <m>]
                            [--stuck <m>]
                        Counts this stage's point of a period from its own
                        stores, in place of its last count, and keeps it
                        for the balance (accounting). An item open past
                        --grace minutes (60) is late, past --stuck (360)
                        stuck, by its age since landing. Reads no record
                        and changes nothing but its own count.
                    """ + PERIOD_USAGE.indent(4).stripTrailing();
        }

        @Override
        public Set<String> options()
        {
            return union(PERIOD_OPTIONS, Set.of("grace", "stuck"));
        }

        @Override
        public Set<String> flags()
        {
            return Set.of();
        }

        @Override
        public Request bind(AdminArgs arguments, C context)
        {
            return new Request(period(arguments, Clock.systemUTC()),
                    arguments.option("grace").map(text -> minutes(text,
                            "grace")).orElse(GRACE),
                    arguments.option("stuck").map(text -> minutes(text,
                            "stuck")).orElse(STUCK));
        }

        @Override
        public List<PointCount> run(Request request, C context,
                Invocation invocation) throws Exception
        {
            invocation.audit().add(Attr.STAGE, context.stage());
            invocation.audit().add(Attr.PERIOD,
                    request.period().span().name());
            List<PointCount> counts = context.countPoints(
                    request.period().span(), Clock.systemUTC(),
                    request.grace(), request.stuckAfter(),
                    request.period().schema());
            AccountingCounts kept = new AccountingCounts(
                    context.accountingDatabase(), request.period().schema());
            // Laid out beforehand by the reference layout, when this finds
            // it there and runs nothing; made here where the stages make
            // the shared schema's tables themselves, as the sandbox's do.
            kept.createIfMissing();
            for (PointCount count : counts)
            {
                kept.put(count);
            }
            invocation.audit().add(Attr.COUNT, counts.size());
            return counts;
        }

        @Override
        public void print(List<PointCount> counts, PrintStream out)
        {
            for (PointCount count : counts)
            {
                out.println(line(count));
            }
        }

        @Override
        public Map<String, Object> answer(List<PointCount> counts)
        {
            return Answers.object("counts",
                    Answers.list(counts, AccountingCommands::count));
        }
    }

    /**
     * Balances a period from the counts kept.
     *
     * @param <C> what it reads from
     */
    static final class BalanceCommand<C extends AccountingAdmin>
            implements CliOperation<C, Period, AccountingBalance.Verdict>,
            Answering<AccountingBalance.Verdict>
    {
        /** Creates the command. */
        BalanceCommand()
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
            return "accounting";
        }

        @Override
        public String usage()
        {
            return """
                    accounting --schema <s> [--period <p>] [--zone <z>]
                            [--length <m>]
                        Balances a period from the stages' counts kept by
                        accounting-count: BALANCED, OPEN (something in
                        progress, or a stage hasn't counted it) or
                        UNEXPLAINED (lost or made without evidence), with
                        each stage's count and each stage against the next.
                        Reads only.
                    """ + PERIOD_USAGE.indent(4).stripTrailing();
        }

        @Override
        public Set<String> options()
        {
            return PERIOD_OPTIONS;
        }

        @Override
        public Set<String> flags()
        {
            return Set.of();
        }

        @Override
        public Period bind(AdminArgs arguments, C context)
        {
            return period(arguments, Clock.systemUTC());
        }

        @Override
        public AccountingBalance.Verdict run(Period request, C context,
                Invocation invocation)
        {
            invocation.audit().add(Attr.STAGE, context.stage());
            invocation.audit().add(Attr.PERIOD, request.span().name());
            String name = request.span().name();
            AccountingBalance.Verdict verdict = AccountingBalance.of(name,
                    request.stages(), new AccountingCounts(
                            context.accountingDatabase(), request.schema())
                            .of(name));
            invocation.audit().add(Attr.STATE, verdict.state().name());
            return verdict;
        }

        @Override
        public void print(AccountingBalance.Verdict verdict, PrintStream out)
        {
            out.println("period " + verdict.period() + ": "
                    + verdict.state());
            for (String stage : AccountingBalance.STAGES)
            {
                PointCount count = verdict.counts().get(stage);
                if (count == null && !verdict.missing().contains(stage))
                {
                    // Not one of the pipeline's stages.
                    continue;
                }
                out.println("  " + (count == null ? stage + ": not counted"
                        : line(count)));
            }
            for (AccountingBalance.Link link : verdict.links())
            {
                out.println("  " + link.from() + " -> " + link.to() + ": "
                        + link.passedOn() + " passed on, " + link.takenIn()
                        + " taken in, " + (link.equal() ? "the same"
                                : link.differing().size()
                                        + " buckets differ"));
            }
            for (String reason : verdict.reasons())
            {
                out.println("  - " + reason);
            }
        }

        @Override
        public Map<String, Object> answer(AccountingBalance.Verdict verdict)
        {
            return balance(verdict);
        }
    }

    /**
     * Lists the periods counted, latest first, each with its verdict.
     *
     * @param <C> what it reads from
     */
    static final class PeriodsCommand<C extends AccountingAdmin>
            implements CliOperation<C, PeriodsCommand.Request,
                    List<Standing>>,
            Answering<List<Standing>>
    {
        /** How many periods by default. */
        static final int LIMIT = 31;

        /**
         * What is asked.
         *
         * @param schema the pipeline's shared control schema
         * @param limit  how many periods at most
         * @param stages the stages balanced
         */
        record Request(String schema, int limit, List<String> stages)
        {
        }

        /** Creates the command. */
        PeriodsCommand()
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
            return "accounting-periods";
        }

        @Override
        public String usage()
        {
            return """
                    accounting-periods --schema <s> [--limit <n>]
                            [--stages <a,b,..>]
                        Lists the periods counted, latest first (31 by
                        default), each with its verdict from the counts
                        kept: BALANCED, OPEN or UNEXPLAINED. Reads only.
                        --schema is the pipeline's shared control schema;
                        --stages, as sdh.accounting.stages, the points
                        balanced (all by default).
                    """;
        }

        @Override
        public Set<String> options()
        {
            return Set.of("schema", "limit", "stages");
        }

        @Override
        public Set<String> flags()
        {
            return Set.of();
        }

        @Override
        public Request bind(AdminArgs arguments, C context)
        {
            int limit;
            try
            {
                limit = arguments.option("limit").map(Integer::parseInt)
                        .orElse(LIMIT);
            }
            catch (NumberFormatException wrong)
            {
                limit = 0;
            }
            if (limit < 1 || limit > 366)
            {
                throw new AdminArgs.UsageException(
                        "--limit must be from 1 to 366");
            }
            return new Request(schema(arguments), limit,
                    stages(arguments));
        }

        @Override
        public List<Standing> run(Request request, C context,
                Invocation invocation)
        {
            invocation.audit().add(Attr.STAGE, context.stage());
            AccountingCounts kept = new AccountingCounts(
                    context.accountingDatabase(), request.schema());
            List<Standing> verdicts = kept.periods(request.limit()).stream()
                    .map(period -> Standing.of(context, request.schema(),
                            AccountingBalance.of(period,
                                    request.stages(), kept.of(period))))
                    .toList();
            invocation.audit().add(Attr.COUNT, verdicts.size());
            return verdicts;
        }

        @Override
        public void print(List<Standing> verdicts, PrintStream out)
        {
            for (Standing standing : verdicts)
            {
                AccountingBalance.Verdict verdict = standing.verdict();
                out.println(verdict.period() + " " + verdict.state() + " ("
                        + verdict.counts().size() + " counted)"
                        + (standing.row() == null ? ""
                                : ", " + standing.label()));
            }
        }

        @Override
        public Map<String, Object> answer(List<Standing> verdicts)
        {
            return Answers.object("periods", Answers.list(verdicts,
                    standing -> Answers.object("period",
                            standing.verdict().period(), "standing",
                            standing.label(), "state",
                            standing.verdict().state().name(), "countedAt",
                            countedAt(standing.verdict()), "reasons",
                            standing.verdict().reasons())));
        }
    }

    /**
     * One period's report (docs/PIPELINE-ACCOUNTING.md §3): its balance from
     * the counts kept, and each point's Merkle roots.
     *
     * @param <C> what it reads from
     */
    static final class ReportCommand<C extends AccountingAdmin>
            implements CliOperation<C, ReportCommand.Request,
                    Standing>,
            Answering<Standing>
    {
        /**
         * What is asked.
         *
         * @param schema the pipeline's shared control schema
         * @param period the period's name: its start
         * @param stages the stages balanced
         */
        record Request(String schema, String period, List<String> stages)
        {
        }

        /** Creates the command. */
        ReportCommand()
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
            return "accounting-report";
        }

        @Override
        public String usage()
        {
            return """
                    accounting-report --schema <s> --period <start>
                            [--stages <a,b,..>]
                        One period's report from the counts kept: its
                        verdict, each point's count and open items, each
                        stage against the next, and each point's Merkle
                        roots over what it took in and passed on. The
                        period is named by its start, as
                        accounting-periods lists it. --stages, as
                        sdh.accounting.stages, names the points balanced
                        (all by default). Reads only.
                    """;
        }

        @Override
        public Set<String> options()
        {
            return Set.of("schema", "period", "stages");
        }

        @Override
        public Set<String> flags()
        {
            return Set.of();
        }

        @Override
        public Request bind(AdminArgs arguments, C context)
        {
            String period = arguments.option("period").orElseThrow(() ->
                    new AdminArgs.UsageException("--period is needed"));
            try
            {
                period = Instant.parse(period).toString();
            }
            catch (DateTimeParseException wrong)
            {
                throw new AdminArgs.UsageException("--period must be a"
                        + " period's start, such as 2026-12-14T00:00:00Z");
            }
            return new Request(schema(arguments), period,
                    stages(arguments));
        }

        @Override
        public Standing run(Request request, C context,
                Invocation invocation)
        {
            invocation.audit().add(Attr.STAGE, context.stage());
            invocation.audit().add(Attr.PERIOD, request.period());
            AccountingBalance.Verdict verdict = AccountingBalance.of(
                    request.period(), request.stages(),
                    new AccountingCounts(context.accountingDatabase(),
                            request.schema()).of(request.period()));
            invocation.audit().add(Attr.STATE, verdict.state().name());
            return Standing.of(context, request.schema(), verdict);
        }

        @Override
        public void print(Standing standing, PrintStream out)
        {
            AccountingBalance.Verdict verdict = standing.verdict();
            new BalanceCommand<C>().print(verdict, out);
            for (PointCount count : verdict.counts().values())
            {
                out.println("  " + count.stage() + " roots: in "
                        + HexFormat.of().formatHex(
                                count.inDigest().merkleRoot())
                        + ", out " + HexFormat.of().formatHex(
                                count.outDigest().merkleRoot()));
            }
            AccountingCloses.Row row = standing.row();
            StringBuilder line = new StringBuilder("  standing: ")
                    .append(standing.label());
            if (row != null && row.digest() != null)
            {
                line.append(", signed report ").append(row.location())
                        .append(" sha256 ").append(row.digest())
                        .append(", ").append(row.amendments())
                        .append(" amendment(s)");
                if (row.acknowledgedAt() != null)
                {
                    line.append(", acknowledged under ").append(row.ticket());
                }
            }
            out.println(line);
        }

        @Override
        public Map<String, Object> answer(Standing standing)
        {
            AccountingBalance.Verdict verdict = standing.verdict();
            Map<String, Object> report = new LinkedHashMap<>(
                    balance(verdict));
            report.put("standing", standing.label());
            AccountingCloses.Row row = standing.row();
            if (row != null)
            {
                report.put("lateAt", row.lateAt() == null ? null
                        : row.lateAt().toString());
                report.put("closedAt", row.closedAt() == null ? null
                        : row.closedAt().toString());
                report.put("reportSha256", row.digest());
                report.put("reportLocation", row.location());
                report.put("openFailures", row.openFailures());
                report.put("unexplained", row.unexplained());
                report.put("amendments", row.amendments());
                report.put("acknowledgedAt", row.acknowledgedAt() == null
                        ? null : row.acknowledgedAt().toString());
                report.put("acknowledgedBy", row.acknowledgedBy());
                report.put("ticket", row.ticket());
                report.put("approvedBy", row.approvedBy());
                report.put("acknowledgementSha256",
                        row.acknowledgementDigest());
            }
            report.put("countedAt", countedAt(verdict));
            report.put("roots", Answers.list(verdict.counts().values(),
                    count -> Answers.object("stage", count.stage(), "in",
                            HexFormat.of().formatHex(
                                    count.inDigest().merkleRoot()),
                            "out", HexFormat.of().formatHex(
                                    count.outDigest().merkleRoot()))));
            return report;
        }
    }

    /**
     * Acknowledges a period closed with exceptions (PIPELINE-ACCOUNTING.md
     * §4.4, §13), with a ticket; where it closed with an unexplained line,
     * which may be a loss of PHI, a second person must approve, and the
     * ticket should hold the privacy official's breach assessment. The
     * landing node signs the acknowledgement at its next run. Only once a
     * period.
     *
     * @param <C> what it reads from
     */
    static final class AcknowledgeCommand<C extends AccountingAdmin>
            implements CliOperation<C, AcknowledgeCommand.Request,
                    AcknowledgeCommand.Result>,
            Answering<AcknowledgeCommand.Result>
    {
        /**
         * What is asked.
         *
         * @param schema      the pipeline's shared control schema
         * @param period      the period's name: its start
         * @param ticket      the ticket it is acknowledged under
         * @param unexplained whether the period had an unexplained line,
         *                    as it stood when asked
         */
        record Request(String schema, String period, String ticket,
                boolean unexplained)
        {
        }

        /**
         * What was done.
         *
         * @param period       the period
         * @param acknowledged true if this acknowledged it
         * @param row          its standing after
         */
        record Result(String period, boolean acknowledged,
                AccountingCloses.Row row)
        {
        }

        /** Creates the command. */
        AcknowledgeCommand()
        {
        }

        @Override
        public Permission permission()
        {
            return Permission.ACCOUNTING_ACKNOWLEDGE;
        }

        @Override
        public Kind kind()
        {
            return Kind.ACTION;
        }

        @Override
        public Approval approval(Request request)
        {
            return request.unexplained() ? Approval.FOUR_EYES
                    : Approval.NONE;
        }

        @Override
        public String name()
        {
            return "accounting-acknowledge";
        }

        @Override
        public String usage()
        {
            return """
                    accounting-acknowledge --schema <s> --period <start>
                            --ticket <ref>
                        Acknowledges a period CLOSED WITH EXCEPTIONS: its
                        exceptions reviewed under the ticket. Where it
                        closed with an unexplained line, a second person
                        must approve through the API, and the ticket
                        should hold the privacy official's breach
                        assessment. Once a period; the landing node signs
                        it. At the landing node only.
                    """;
        }

        @Override
        public Set<String> options()
        {
            return Set.of("schema", "period", "ticket");
        }

        @Override
        public Set<String> flags()
        {
            return Set.of();
        }

        @Override
        public Request bind(AdminArgs arguments, C context)
        {
            String schema = schema(arguments);
            String period = arguments.option("period").orElseThrow(() ->
                    new AdminArgs.UsageException("--period is required:"
                            + " the period's start, as accounting-periods"
                            + " lists it"));
            String ticket = DataCommands.ticket(arguments);
            AccountingCloses.Row row = new AccountingCloses(
                    context.accountingDatabase(), schema).of(period)
                    .filter(found -> found.standing()
                            == AccountingCloses.Standing
                                    .CLOSED_WITH_EXCEPTIONS)
                    .orElseThrow(() -> new AdminArgs.UsageException(
                            "The period isn't closed with exceptions"));
            if (row.acknowledgedAt() != null)
            {
                throw new AdminArgs.UsageException("The period was"
                        + " acknowledged already, at "
                        + row.acknowledgedAt() + " under " + row.ticket());
            }
            return new Request(schema, period, ticket, row.unexplained());
        }

        @Override
        public Result run(Request request, C context, Invocation invocation)
        {
            invocation.audit().add(Attr.STAGE, context.stage());
            invocation.audit().add(Attr.PERIOD, request.period());
            invocation.audit().add(Attr.TICKET, request.ticket());
            AccountingCloses closes = new AccountingCloses(
                    context.accountingDatabase(), request.schema());
            String approvedBy = request.unexplained()
                    ? invocation.audit().fields().toStrings().get(
                            Attr.APPROVED_BY.key())
                    : null;
            boolean done = closes.acknowledge(request.period(),
                    invocation.principal(), request.ticket(), approvedBy,
                    Instant.now());
            invocation.audit().add(Attr.STATE, done ? "acknowledged"
                    : "unchanged");
            return new Result(request.period(), done,
                    closes.of(request.period()).orElse(null));
        }

        @Override
        public void print(Result result, PrintStream out)
        {
            AccountingCloses.Row row = result.row();
            out.println(result.period() + (result.acknowledged()
                    ? " acknowledged" : " not acknowledged: it isn't"
                            + " closed with exceptions, or already was")
                    + (row == null || row.acknowledgedAt() == null ? ""
                            : " (" + row.acknowledgedBy() + ", "
                                    + row.ticket() + ")"));
        }

        @Override
        public Map<String, Object> answer(Result result)
        {
            AccountingCloses.Row row = result.row();
            Map<String, Object> answer = new LinkedHashMap<>();
            answer.put("period", result.period());
            answer.put("acknowledged", result.acknowledged());
            if (row != null)
            {
                answer.put("acknowledgedAt", row.acknowledgedAt() == null
                        ? null : row.acknowledgedAt().toString());
                answer.put("acknowledgedBy", row.acknowledgedBy());
                answer.put("ticket", row.ticket());
                answer.put("approvedBy", row.approvedBy());
            }
            return answer;
        }
    }

    /**
     * A period's balance and its standing (PIPELINE-ACCOUNTING.md §12):
     * open, late or closed.
     *
     * @param verdict its balance from the counts kept
     * @param row     its standing's row; null while open and not late
     */
    record Standing(AccountingBalance.Verdict verdict,
            AccountingCloses.Row row)
    {

        /**
         * A period's standing, read beside its balance.
         *
         * @param context what it reads from
         * @param schema  the shared control schema
         * @param verdict its balance
         * @return it
         */
        static Standing of(AccountingAdmin context, String schema,
                AccountingBalance.Verdict verdict)
        {
            AccountingCloses closes = new AccountingCloses(
                    context.accountingDatabase(), schema);
            Optional<AccountingCloses.Row> row;
            try
            {
                row = closes.of(verdict.period());
            }
            catch (IllegalStateException missing)
            {
                // No periods table yet: nothing has closed or been late.
                row = Optional.empty();
            }
            return new Standing(verdict, row.orElse(null));
        }

        /**
         * As the report names it.
         *
         * @return {@code OPEN}, {@code LATE}, {@code CLOSED} or
         *         {@code CLOSED WITH EXCEPTIONS}
         */
        String label()
        {
            return row == null ? "OPEN" : row.standing().label();
        }
    }


    /**
     * When a period was last counted: its latest count.
     *
     * @param verdict the period's balance
     * @return the time; null if no stage has counted it
     */
    public static String countedAt(AccountingBalance.Verdict verdict)
    {
        return verdict.counts().values().stream().map(PointCount::countedAt)
                .max(Instant::compareTo).map(Instant::toString)
                .orElse(null);
    }

    /**
     * A balance, as the API answers it.
     *
     * @param verdict the balance
     * @return its fields
     */
    public static Map<String, Object> balance(
            AccountingBalance.Verdict verdict)
    {
        return Answers.object("period", verdict.period(), "state",
                verdict.state().name(), "counts", Answers.list(
                        verdict.counts().values(), AccountingCommands::count),
                "missing", verdict.missing(), "links", Answers.list(
                        verdict.links(), link -> Answers.object("from",
                                link.from(), "to", link.to(), "passedOn",
                                link.passedOn(), "takenIn", link.takenIn(),
                                "differingBuckets", link.differing())),
                "reasons", verdict.reasons());
    }

    /**
     * Reads the period options.
     *
     * @param arguments the arguments
     * @param clock     the time, for the default period
     * @return the period, and where counts are kept
     * @throws AdminArgs.UsageException if an option is wrong
     */
    static Period period(AdminArgs arguments, Clock clock)
    {
        String schema = schema(arguments);
        AccountingPeriod periods;
        try
        {
            periods = new AccountingPeriod(
                    ZoneId.of(arguments.option("zone").orElse("UTC")),
                    arguments.option("length")
                            .map(text -> minutes(text, "length"))
                            .orElse(AccountingPeriod.DAY));
        }
        catch (DateTimeException | IllegalArgumentException wrong)
        {
            throw new AdminArgs.UsageException("--zone must be a time zone,"
                    + " and --length minutes that divide a day");
        }
        AccountingPeriod.Span span = arguments.option("period")
                .map(text -> periods.containing(start(text, periods)))
                .orElseGet(() -> lastWhole(periods, clock.instant()));
        return new Period(span, schema, stages(arguments));
    }

    /**
     * Reads {@code --stages}: the points balanced, as the pipeline's
     * {@code sdh.accounting.stages}, comma-separated. The control API gives
     * the stage's own setting.
     *
     * @param arguments the arguments
     * @return the stages; all by default
     * @throws AdminArgs.UsageException if they aren't a pipeline's stages
     */
    static List<String> stages(AdminArgs arguments)
    {
        try
        {
            return AccountingBalance.stages(arguments.option("stages")
                    .map(text -> List.of(text.split(",")).stream()
                            .map(String::strip).toList())
                    .orElse(null));
        }
        catch (IllegalArgumentException wrong)
        {
            throw new AdminArgs.UsageException("--stages must start with"
                    + " landing and name points of "
                    + AccountingBalance.STAGES + " in that order, once each");
        }
    }

    /**
     * Reads {@code --schema}.
     *
     * @param arguments the arguments
     * @return the pipeline's shared control schema
     * @throws AdminArgs.UsageException if it is missing or not a plain
     *                                  SQL name
     */
    static String schema(AdminArgs arguments)
    {
        String schema = arguments.option("schema").orElseThrow(() ->
                new AdminArgs.UsageException("The pipeline's shared control"
                        + " schema is needed: --schema, or, through the"
                        + " control API, sdh.control.shared-schema"));
        try
        {
            AccountingCounts.table(schema);
        }
        catch (IllegalArgumentException wrong)
        {
            throw new AdminArgs.UsageException(
                    "--schema must be a plain SQL name");
        }
        return schema;
    }

    /**
     * The last period that has ended.
     *
     * @param periods the periods
     * @param now     the time
     * @return the period
     */
    static AccountingPeriod.Span lastWhole(AccountingPeriod periods,
            Instant now)
    {
        AccountingPeriod.Span current = periods.containing(now);
        return periods.containing(current.start().minusMillis(1));
    }

    /**
     * Reads {@code --period}: a day, or an instant.
     *
     * @param text    the argument
     * @param periods the periods, for a day's start in their zone
     * @return an instant in the period
     * @throws AdminArgs.UsageException if it is neither
     */
    private static Instant start(String text, AccountingPeriod periods)
    {
        try
        {
            return text.contains("T") ? Instant.parse(text)
                    : LocalDate.parse(text).atStartOfDay(periods.zone())
                            .toInstant();
        }
        catch (DateTimeParseException wrong)
        {
            throw new AdminArgs.UsageException("--period must be a day,"
                    + " such as 2026-12-14, or an instant, such as"
                    + " 2026-12-14T13:00:00Z");
        }
    }

    /**
     * Reads a whole number of minutes from 1.
     *
     * @param text   the argument
     * @param option the option's name, for the message
     * @return the duration
     * @throws AdminArgs.UsageException if it isn't one
     */
    static Duration minutes(String text, String option)
    {
        try
        {
            long minutes = Long.parseLong(text);
            if (minutes > 0)
            {
                return Duration.ofMinutes(minutes);
            }
        }
        catch (NumberFormatException notNumber)
        {
            // Refused below.
        }
        throw new AdminArgs.UsageException("--" + option
                + " must be a whole number of minutes from 1");
    }

    /**
     * One count, in a line.
     *
     * @param count the count
     * @return the line
     */
    static String line(PointCount count)
    {
        return count.stage() + ": " + count.in() + " in, " + count.passed()
                + " passed on, " + count.refused() + " refused, "
                + count.failedOpen() + " failed open, "
                + count.failedDeclined() + " declined, "
                + count.failedSuperseded() + " superseded, "
                + count.inProgress() + " in progress, " + count.late()
                + " late, " + count.stuck() + " stuck, "
                + count.totalsPending() + " totals to come, "
                + count.unbalanced() + " unbalanced"
                + (count.unsignedSet() == 0 ? ""
                        : ", " + count.unsignedSet()
                                + " made by an unsigned set")
                + (count.undeclared() == 0 ? ""
                        : ", " + count.undeclared() + " undeclared")
                + (count.mismatched() == 0 ? ""
                        : ", " + count.mismatched()
                                + " not as declared")
                + (count.purged() == 0 ? ""
                        : ", " + count.purged() + " purged by request")
                + (count.unbalancedItems().isEmpty() ? ""
                        : " " + count.unbalancedItems());
    }

    /**
     * One count, as the API answers it.
     *
     * @param count the count
     * @return its fields
     */
    static Object count(PointCount count)
    {
        return Answers.object("stage", count.stage(), "countedAt",
                count.countedAt().toString(), "items", count.items(), "in",
                count.in(), "passed", count.passed(), "refused",
                count.refused(), "failedOpen", count.failedOpen(),
                "failedDeclined", count.failedDeclined(), "failedSuperseded",
                count.failedSuperseded(), "inProgress", count.inProgress(),
                "late", count.late(), "stuck", count.stuck(), "totalsPending",
                count.totalsPending(), "unbalanced", count.unbalanced(),
                "unsignedSet", count.unsignedSet(),
                "undeclared", count.undeclared(), "mismatched",
                count.mismatched(), "purged", count.purged(),
                "unbalancedItems", count.unbalancedItems().stream()
                        .map(Object::toString).toList(), "sumHolds",
                count.sumHolds());
    }

    /**
     * The union of two sets.
     *
     * @param first  one
     * @param second the other
     * @return both
     */
    private static Set<String> union(Set<String> first, Set<String> second)
    {
        Set<String> both = new HashSet<>(first);
        both.addAll(second);
        return Set.copyOf(both);
    }
}
