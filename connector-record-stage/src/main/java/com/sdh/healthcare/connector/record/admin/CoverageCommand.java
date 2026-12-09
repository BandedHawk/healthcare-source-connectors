/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.record.admin;

import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.record.config.RecordStageSettings;
import com.sdh.healthcare.connector.stage.admin.AdminArgs;
import com.sdh.healthcare.connector.stage.admin.AuditRecord;
import com.sdh.healthcare.connector.stage.admin.CliOperation;
import com.sdh.healthcare.connector.stage.admin.ExportSealer;
import com.sdh.healthcare.connector.stage.admin.FailureCommands;
import com.sdh.healthcare.connector.stage.admin.Given;
import com.sdh.healthcare.connector.stage.admin.Invocation;
import com.sdh.healthcare.connector.stage.admin.Permission;
import com.sdh.healthcare.connector.stage.admin.ShapeCommand;
import com.sdh.healthcare.connector.stage.shape.CoverageReport;
import com.sdh.healthcare.connector.stage.shape.TierZeroSum;
import java.io.PrintStream;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.UUID;

/**
 * Gives an item's read coverage (DEBUG-ACCESS.md §5.1, build step DA2):
 * the stage maps the item's records again, with no side effect, and says
 * which parts of the input the mapping read, which it never read, where
 * read values went, and what the output holds, with no value shown. It is
 * how a record mapped wrongly, with no failure, is diagnosed: data dropped,
 * put in the wrong place, or made twice.
 * <p>
 * Like {@code shape}, it needs {@code data.shape}, is audited, and is sealed
 * to the caller's key; an item whose input or output carries a restrictive
 * security label is refused. Only a stage whose step maps gives it: the
 * transform stage.
 * <p>
 * Given a span instead of an item ({@code --from}, {@code --to}, at most
 * 31 days), it sums the coverage of the items whose output the stage
 * stored in it, at most {@value #MAX_SUMMED} (build step DA3, {@link
 * TierZeroSum}): each input path, pair, resource type, repeated
 * identifier system and outcome with how many items it was seen in, those
 * seen in fewer than {@value TierZeroSum#MINIMUM} left out. Restricted
 * items are left out of the sum, and counted.
 *
 * @param <P> the stage's settings
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class CoverageCommand<P extends RecordStageSettings>
        implements CliOperation<RecordStageAdmin<P>,
                CoverageCommand.Request, Integer>
{

    /** The most items one sum maps again. */
    public static final int MAX_SUMMED = 200;

    /**
     * What is asked: an item, or the items of a span.
     *
     * @param itemId    the item; null for a span
     * @param seq       the one record to map; null for all of the item's
     * @param from      the span's start; null for an item
     * @param to        its end; null for an item
     * @param signOff   the privacy official's sign-off of the export
     *                  form, by reference, for tier 0x (DEBUG-ACCESS.md
     *                  §5.2); null for tier 0
     * @param publicKey the key to seal to, PEM
     */
    public record Request(UUID itemId, Long seq, Instant from, Instant to,
            String signOff, Given<byte[]> publicKey)
    {
    }

    /** Creates the command. */
    public CoverageCommand()
    {
    }

    @Override
    public String name()
    {
        return "coverage";
    }

    @Override
    public Permission permission()
    {
        return Permission.DATA_SHAPE;
    }

    @Override
    public Kind kind()
    {
        return Kind.SEALED;
    }

    @Override
    public String usage()
    {
        return """
                coverage --item-id <id> [--seq <n>] < operator-public.pem
                coverage --from <date|instant> --to <date|instant>
                         < operator-public.pem
                coverage ... --export-form --sign-off <reference>
                    Maps an item's records again, with no side effect, and
                    prints their read coverage (DEBUG-ACCESS.md §5.1): each
                    input path with how many values it held and how many
                    were read, where read values went, the output's
                    resources and repeated identifiers, no value shown. As
                    JSON, encrypted (JWE) to the public key read from
                    standard input, on a line starting "sdh-export: ". The
                    transform stage only. An item with a restrictive
                    security label is refused. With a span (at most 31
                    days) instead, sums the coverage of the items whose
                    output the stage stored in it, at most 200, each entry
                    with how many items it was seen in; those seen in fewer
                    than 11 are left out, as are restricted items. Audited
                    with the key's SHA-256. With --export-form, tier 0x, as
                    for shape (DEBUG-ACCESS.md §5.2).""";
    }

    @Override
    public Set<String> options()
    {
        return Set.of("item-id", "seq", "from", "to", "sign-off");
    }

    @Override
    public Set<String> flags()
    {
        return Set.of(ShapeCommand.EXPORT_FORM);
    }

    @Override
    public Request bind(AdminArgs arguments, RecordStageAdmin<P> context)
    {
        boolean span = arguments.option("from").isPresent()
                || arguments.option("to").isPresent();
        if (span && (arguments.option("item-id").isPresent()
                || arguments.option("seq").isPresent()))
        {
            throw new AdminArgs.UsageException("Give --item-id, or --from"
                    + " and --to, not both");
        }
        return new Request(span ? null : FailureCommands.itemId(
                arguments.required("item-id")),
                arguments.option("seq").map(FailureCommands::seq)
                        .orElse(null),
                span ? ShapeCommand.time("from", arguments.required("from"))
                        : null,
                span ? ShapeCommand.time("to", arguments.required("to"))
                        : null,
                ShapeCommand.signOff(arguments),
                () -> FailureCommands.input(
                        arguments.input(context::reasonInput),
                        ExportSealer.MAX_KEY_BYTES, "public key"));
    }

    /**
     * Seals the item's coverage, or the span's sum, to the sink.
     *
     * @return how many records were mapped
     * @throws IllegalStateException if the stage gives no coverage, no
     *                               record was found, the item is
     *                               restricted, or a span has too few
     *                               items to sum
     */
    @Override
    public Integer run(Request request, RecordStageAdmin<P> context,
            Invocation invocation) throws Exception
    {
        if (request.itemId() == null)
        {
            return sum(request, context, invocation);
        }
        AuditRecord audit = invocation.audit();
        audit.add(Attr.STAGE, context.stage());
        audit.add(Attr.ITEM_ID, request.itemId());
        if (request.seq() != null)
        {
            audit.add(Attr.SEQ, request.seq());
        }
        ExportSealer sealer = new ExportSealer(request.publicKey().get());
        audit.add(Attr.RECIPIENT_KEY, sealer.fingerprint());
        // The versions the stage's mapping stamps on what it makes.
        CoverageReport report = new CoverageReport(
                String.join(",", context.releaseVersions()));
        int records = context.cover(request.itemId(), request.seq(), report);
        audit.add(Attr.COUNT, records);
        if (records == 0)
        {
            throw new IllegalStateException("The " + context.stage()
                    + " stage's input holds no record of this item to map");
        }
        if (report.restricted())
        {
            audit.add(Attr.OUTCOME, "restricted");
            throw new IllegalStateException("This item carries a"
                    + " restrictive security label, so it is read under a"
                    + " debug grant: lineage gives its forms, and replay"
                    + " what was read (DEBUG-ACCESS.md §8.2)");
        }
        byte[] json = ShapeCommand.form(report.toJson(), request.signOff(),
                audit);
        try
        {
            invocation.sink().sealed(sealer.seal(json));
        }
        finally
        {
            Arrays.fill(json, (byte) 0);
        }
        return records;
    }

    /**
     * Sums the coverage of the span's items and seals the sum.
     *
     * @param request    the span
     * @param context    the stage
     * @param invocation the run
     * @return how many records were mapped
     * @throws Exception if an item can't be read or mapped, or there are
     *                   too few
     */
    private Integer sum(Request request, RecordStageAdmin<P> context,
            Invocation invocation) throws Exception
    {
        AuditRecord audit = invocation.audit();
        audit.add(Attr.STAGE, context.stage());
        audit.add(Attr.KIND, "sum");
        audit.add(Attr.SELECTOR, request.from() + "/" + request.to());
        ShapeCommand.span(request.from(), request.to());
        ExportSealer sealer = new ExportSealer(request.publicKey().get());
        audit.add(Attr.RECIPIENT_KEY, sealer.fingerprint());
        // The items whose output was stored in the span, oldest first; the
        // records themselves aren't read here.
        Set<UUID> items = new LinkedHashSet<>();
        context.records(request.from(), request.to(), (record, content) ->
        {
            if (items.size() < MAX_SUMMED)
            {
                items.add(record.itemId());
            }
        });
        String versions = String.join(",", context.releaseVersions());
        TierZeroSum sum = new TierZeroSum("coverage");
        int records = 0;
        for (UUID item : items)
        {
            CoverageReport report = new CoverageReport(versions);
            int mapped = context.cover(item, null, report);
            if (mapped > 0)
            {
                records += mapped;
                sum.add(report);
            }
        }
        audit.add(Attr.COUNT, records);
        if (sum.restricted() > 0)
        {
            audit.add(Attr.REFUSED_COUNT, sum.restricted());
        }
        if (!sum.enough())
        {
            audit.add(Attr.OUTCOME, "too-few");
        }
        byte[] json = ShapeCommand.form(sum.toJson(), request.signOff(),
                audit);
        try
        {
            invocation.sink().sealed(sealer.seal(json));
        }
        finally
        {
            Arrays.fill(json, (byte) 0);
        }
        return records;
    }

    /**
     * Prints nothing more: the sealed line went to the sink.
     *
     * @param result how many records were mapped
     * @param out    unused
     */
    @Override
    public void print(Integer result, PrintStream out)
    {
    }
}
