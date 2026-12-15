/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.core.accounting.AccountingReceipts;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.stage.OutputAccounting;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import org.apache.iceberg.Table;

/**
 * The buyer's delivery of gold (docs/PIPELINE-ACCOUNTING.md §6, §15),
 * served by the transform stage: {@code accounting-gold} lists gold's
 * records of a period for the buyer's loader, a page at a time, and
 * {@code accounting-delivered} takes the loader's receipts of what the
 * buyer's FHIR server did with each. Both need
 * {@link Permission#ACCOUNTING_DELIVER}, for the loader's service identity
 * only, and read or write no PHI: a record is named by its ID, a keyed
 * hash.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class DeliveryCommands
{
    /** The most records a page of gold lists. */
    static final int MAX_PAGE = 10_000;

    /** The most bytes of receipts read. */
    private static final long MAX_INPUT = 4L * 1024 * 1024;

    /** Not instantiated: this class only has static methods. */
    private DeliveryCommands()
    {
    }

    /**
     * The commands.
     *
     * @param <C> what they read from
     * @return {@code accounting-gold} and {@code accounting-delivered}
     */
    public static <C extends AccountingAdmin> List<AdminCommand<C>> all()
    {
        return List.of(new GoldCommand<>(), new DeliveredCommand<>());
    }

    /**
     * The period the options name, of the zone and length given (UTC days
     * by default), and where the counts are kept.
     *
     * @param arguments the arguments
     * @return the period
     * @throws AdminArgs.UsageException if none, or not one, is given
     */
    static AccountingCommands.Period period(AdminArgs arguments)
    {
        String period = arguments.option("period").orElseThrow(() ->
                new AdminArgs.UsageException("--period is needed"));
        AccountingCommands.Period found = AccountingCommands.period(
                arguments, Clock.systemUTC());
        try
        {
            if (!Instant.parse(period).equals(found.span().start()))
            {
                throw new AdminArgs.UsageException("--period must be a"
                        + " period's start, as accounting-periods lists it");
            }
        }
        catch (DateTimeParseException wrong)
        {
            throw new AdminArgs.UsageException("--period must be a"
                    + " period's start, such as 2026-12-14T00:00:00Z");
        }
        return found;
    }

    /**
     * Gold, or a refusal at a stage without it.
     *
     * @param context the stage
     * @return gold
     * @throws AdminArgs.UsageException at a stage other than transform,
     *                                  answered 400
     */
    static Table gold(AccountingAdmin context)
    {
        return context.gold().orElseThrow(() ->
                new AdminArgs.UsageException("Gold's delivery is served by"
                        + " the transform stage only"));
    }

    /**
     * Lists gold's records of a period, a page at a time.
     *
     * @param <C> what it reads from
     */
    static final class GoldCommand<C extends AccountingAdmin>
            implements CliOperation<C, GoldCommand.Request,
                    OutputAccounting.Page>,
            Answering<OutputAccounting.Page>
    {
        /**
         * What is asked.
         *
         * @param period the period
         * @param after  the item to read on after; null from the start
         * @param limit  how many records a page holds, at least
         */
        record Request(AccountingCommands.Period period, UUID after,
                int limit)
        {
        }

        /** Creates the command. */
        GoldCommand()
        {
        }

        @Override
        public Permission permission()
        {
            return Permission.ACCOUNTING_DELIVER;
        }

        @Override
        public Kind kind()
        {
            return Kind.QUERY;
        }

        @Override
        public String name()
        {
            return "accounting-gold";
        }

        @Override
        public String usage()
        {
            return """
                    accounting-gold --schema <s> --period <start>
                            [--zone <z>] [--length <minutes>]
                            [--after <item-id>] [--limit <n>]
                        Gold's records of a period, for the buyer's loader:
                        each record of an item's latest generation, by its
                        item, number and record ID, in item order, about
                        --limit (1,000 by default, at most 10,000) a page.
                        Give the page's next item as --after for the next
                        page; the last page has none. At the transform
                        stage only. Reads only.
                    """;
        }

        @Override
        public Set<String> options()
        {
            return Set.of("schema", "period", "zone", "length", "after",
                    "limit");
        }

        @Override
        public Set<String> flags()
        {
            return Set.of();
        }

        @Override
        public Request bind(AdminArgs arguments, C context)
        {
            UUID after;
            int limit;
            try
            {
                after = arguments.option("after").map(UUID::fromString)
                        .orElse(null);
                limit = arguments.option("limit").map(Integer::parseInt)
                        .orElse(1_000);
            }
            catch (IllegalArgumentException wrong)
            {
                throw new AdminArgs.UsageException("--after must be an item"
                        + " ID and --limit a number");
            }
            if (limit < 1 || limit > MAX_PAGE)
            {
                throw new AdminArgs.UsageException("--limit is 1 to "
                        + MAX_PAGE);
            }
            return new Request(period(arguments), after, limit);
        }

        @Override
        public OutputAccounting.Page run(Request request, C context,
                Invocation invocation)
        {
            invocation.audit().add(Attr.STAGE, context.stage());
            invocation.audit().add(Attr.PERIOD,
                    request.period().span().name());
            OutputAccounting.Page page = OutputAccounting.records(
                    gold(context), request.period().span(), request.after(),
                    request.limit());
            invocation.audit().add(Attr.COUNT, (long) page.records().size());
            return page;
        }

        @Override
        public void print(OutputAccounting.Page page, PrintStream out)
        {
            for (OutputAccounting.GoldRecord record : page.records())
            {
                out.println(record.itemId() + " " + record.seq() + " "
                        + record.recordId());
            }
            out.println(page.next() == null ? "(last page)"
                    : "next: --after " + page.next());
        }

        @Override
        public Map<String, Object> answer(OutputAccounting.Page page)
        {
            return Answers.object("records", Answers.list(page.records(),
                    record -> Answers.object("itemId",
                            record.itemId().toString(), "seq", record.seq(),
                            "recordId", record.recordId())),
                    "next", page.next() == null ? null
                            : page.next().toString());
        }
    }

    /**
     * Takes the buyer's loader's receipts of a period's records.
     *
     * @param <C> what it reads from
     */
    static final class DeliveredCommand<C extends AccountingAdmin>
            implements CliOperation<C, DeliveredCommand.Request,
                    AccountingReceipts.Taken>,
            Answering<AccountingReceipts.Taken>
    {
        /**
         * What is asked.
         *
         * @param period   the period
         * @param receipts reads the receipts
         */
        record Request(AccountingCommands.Period period,
                Supplier<List<AccountingReceipts.Receipt>> receipts)
        {
        }

        /** Creates the command. */
        DeliveredCommand()
        {
        }

        @Override
        public Permission permission()
        {
            return Permission.ACCOUNTING_DELIVER;
        }

        @Override
        public Kind kind()
        {
            return Kind.ACTION;
        }

        @Override
        public String name()
        {
            return "accounting-delivered";
        }

        @Override
        public String usage()
        {
            return """
                    accounting-delivered --schema <s> --period <start>
                            [--zone <z>] [--length <minutes>]
                        Takes the buyer's loader's receipts of a period's
                        gold records, one a line on standard input: the
                        record ID, accepted or rejected, and the FHIR
                        server's HTTP status, at most 10,000. A record
                        reported as it was is left alone, so a receipt may
                        be sent again. At the transform stage only.
                    """;
        }

        @Override
        public Set<String> options()
        {
            return Set.of("schema", "period", "zone", "length");
        }

        @Override
        public Set<String> flags()
        {
            return Set.of();
        }

        @Override
        public Request bind(AdminArgs arguments, C context)
        {
            return new Request(period(arguments), () -> receipts(
                    arguments.input(() -> System.in)));
        }

        @Override
        public AccountingReceipts.Taken run(Request request, C context,
                Invocation invocation)
        {
            // Refused here, not in binding, so a caller without the
            // permission is refused for that first.
            gold(context);
            invocation.audit().add(Attr.STAGE, context.stage());
            String period = request.period().span().name();
            invocation.audit().add(Attr.PERIOD, period);
            List<AccountingReceipts.Receipt> receipts = request.receipts()
                    .get();
            AccountingReceipts store = new AccountingReceipts(
                    context.accountingDatabase(),
                    request.period().schema());
            store.createIfMissing();
            AccountingReceipts.Taken taken = store.take(period, receipts,
                    Instant.now());
            invocation.audit().add(Attr.COUNT, (long) taken.changed());
            return taken;
        }

        @Override
        public void print(AccountingReceipts.Taken taken, PrintStream out)
        {
            out.println(taken.changed() + " receipts kept, "
                    + taken.unchanged() + " as they were");
        }

        @Override
        public Map<String, Object> answer(AccountingReceipts.Taken taken)
        {
            return Answers.object("changed", taken.changed(), "unchanged",
                    taken.unchanged());
        }

        /**
         * Reads the receipts, one a line.
         *
         * @param in standard input, or what is given in its place
         * @return the receipts
         * @throws AdminArgs.UsageException if one isn't a receipt
         */
        static List<AccountingReceipts.Receipt> receipts(InputStream in)
        {
            byte[] input;
            try
            {
                input = FailureCommands.input(in, MAX_INPUT, "receipts");
            }
            catch (IOException failure)
            {
                throw new UncheckedIOException(failure);
            }
            List<AccountingReceipts.Receipt> found = new ArrayList<>();
            for (String line : new String(input, StandardCharsets.US_ASCII)
                    .split("\n"))
            {
                if (line.isBlank())
                {
                    continue;
                }
                String[] parts = line.trim().split(" ");
                try
                {
                    if (parts.length != 3 || !(parts[1].equals("accepted")
                            || parts[1].equals("rejected")))
                    {
                        throw new IllegalArgumentException("wrong");
                    }
                    found.add(new AccountingReceipts.Receipt(parts[0],
                            parts[1].equals("accepted"),
                            Integer.parseInt(parts[2])));
                }
                catch (IllegalArgumentException wrong)
                {
                    throw new AdminArgs.UsageException("Each receipt is a"
                            + " line: the record ID, accepted or rejected,"
                            + " and the HTTP status");
                }
            }
            if (found.isEmpty()
                    || found.size() > AccountingReceipts.MAX_RECEIPTS)
            {
                throw new AdminArgs.UsageException("Give 1 to "
                        + AccountingReceipts.MAX_RECEIPTS + " receipts");
            }
            return found;
        }
    }
}
