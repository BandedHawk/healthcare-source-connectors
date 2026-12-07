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
import com.sdh.healthcare.connector.stage.shape.CoverageReport;
import java.io.PrintStream;
import java.util.Arrays;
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

    /**
     * What is asked.
     *
     * @param itemId    the item
     * @param seq       the one record to map; null for all of the item's
     * @param publicKey the key to seal to, PEM
     */
    public record Request(UUID itemId, Long seq, Given<byte[]> publicKey)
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
                    Maps an item's records again, with no side effect, and
                    prints their read coverage (DEBUG-ACCESS.md §5.1): each
                    input path with how many values it held and how many
                    were read, where read values went, the output's
                    resources and repeated identifiers, no value shown. As
                    JSON, encrypted (JWE) to the public key read from
                    standard input, on a line starting "sdh-export: ". The
                    transform stage only. An item with a restrictive
                    security label is refused. Audited with the key's
                    SHA-256.""";
    }

    @Override
    public Set<String> options()
    {
        return Set.of("item-id", "seq");
    }

    @Override
    public Set<String> flags()
    {
        return Set.of();
    }

    @Override
    public Request bind(AdminArgs arguments, RecordStageAdmin<P> context)
    {
        return new Request(FailureCommands.itemId(
                arguments.required("item-id")),
                arguments.option("seq").map(FailureCommands::seq)
                        .orElse(null),
                () -> FailureCommands.input(
                        arguments.input(context::reasonInput),
                        ExportSealer.MAX_KEY_BYTES, "public key"));
    }

    /**
     * Seals the item's coverage to the sink.
     *
     * @return how many records were mapped
     * @throws IllegalStateException if the stage gives no coverage, no
     *                               record was found, or the item is
     *                               restricted
     */
    @Override
    public Integer run(Request request, RecordStageAdmin<P> context,
            Invocation invocation) throws Exception
    {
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
                    + " restrictive security label, so its coverage needs a"
                    + " debug case (DEBUG-ACCESS.md §5.1), which isn't"
                    + " built yet");
        }
        byte[] json = report.toJson();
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
