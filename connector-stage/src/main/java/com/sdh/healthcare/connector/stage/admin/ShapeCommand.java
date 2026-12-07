/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.stage.shape.RecordShape;
import com.sdh.healthcare.connector.stage.shape.ShapeReport;
import java.io.PrintStream;
import java.util.Arrays;
import java.util.Set;
import java.util.UUID;

/**
 * Gives a failed record's tier 0 view (DEBUG-ACCESS.md §5.1, build step
 * DA1): its structure, and the forms and text features of its values, with
 * every value masked but a few structural ones. It is how a record that
 * breaks a stage is diagnosed without seeing its content.
 * <p>
 * The view can still be PHI (§5.1, "Why tier 0 can be PHI"), so it needs
 * {@code data.shape}, is audited, and is sealed to the caller's key as an
 * export is. A record carrying a restrictive security label (DS4P) is
 * refused: its structure alone can disclose, so it needs a debug case,
 * which build step DA5 adds.
 *
 * @param <C> the stage's context
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ShapeCommand<C extends FailureAdmin>
        implements CliOperation<C, ShapeCommand.Request, Integer>
{

    /**
     * What is asked.
     *
     * @param itemId    the failure's item
     * @param seq       its record number
     * @param publicKey the key to seal to, PEM
     */
    public record Request(UUID itemId, long seq, Given<byte[]> publicKey)
    {
    }

    /** Creates the command. */
    public ShapeCommand()
    {
    }

    @Override
    public String name()
    {
        return "shape";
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
                shape --item-id <id> --seq <n> < operator-public.pem
                    Prints a failed record's shape (DEBUG-ACCESS.md §5.1):
                    each path, how often it occurs, and its values' forms
                    and text features, every value masked. As JSON,
                    encrypted (JWE) to the public key read from standard
                    input, on a line starting "sdh-export: ". A record
                    with a restrictive security label is refused. Audited
                    with the key's SHA-256.""";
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
    public Request bind(AdminArgs arguments, C context)
    {
        return new Request(FailureCommands.itemId(
                arguments.required("item-id")),
                FailureCommands.seq(arguments.required("seq")),
                () -> FailureCommands.input(
                        arguments.input(context::reasonInput),
                        ExportSealer.MAX_KEY_BYTES, "public key"));
    }

    /**
     * Seals the failed record's view to the sink.
     *
     * @return how many paths the view holds
     * @throws IllegalStateException if there is no such failure, or the
     *                               record is restricted
     */
    @Override
    public Integer run(Request request, C context, Invocation invocation)
            throws Exception
    {
        AuditRecord audit = invocation.audit();
        UUID itemId = request.itemId();
        long seq = request.seq();
        audit.add(Attr.STAGE, context.stage());
        audit.add(Attr.ITEM_ID, itemId);
        audit.add(Attr.SEQ, seq);
        ExportSealer sealer = new ExportSealer(request.publicKey().get());
        audit.add(Attr.RECIPIENT_KEY, sealer.fingerprint());
        if (context.failures().failure(itemId, seq).isEmpty())
        {
            throw new IllegalStateException("The " + context.stage()
                    + " stage has no failure " + seq + " for this item");
        }
        byte[] content = context.failedContent(itemId, seq);
        ShapeReport report;
        try
        {
            audit.add(Attr.BYTES, content.length);
            report = RecordShape.of(content);
        }
        finally
        {
            Arrays.fill(content, (byte) 0);
        }
        audit.add(Attr.FORMAT, report.format());
        if (report.restricted())
        {
            audit.add(Attr.OUTCOME, "restricted");
            throw new IllegalStateException("This record carries a"
                    + " restrictive security label, so its shape needs a"
                    + " debug case (DEBUG-ACCESS.md §5.1), which isn't"
                    + " built yet; export needs phi.export");
        }
        audit.add(Attr.COUNT, report.pathCount());
        byte[] json = report.toJson();
        try
        {
            invocation.sink().sealed(sealer.seal(json));
        }
        finally
        {
            Arrays.fill(json, (byte) 0);
        }
        return report.pathCount();
    }

    /**
     * Prints nothing more: the sealed line went to the sink.
     *
     * @param result the number of paths
     * @param out    unused
     */
    @Override
    public void print(Integer result, PrintStream out)
    {
    }
}
