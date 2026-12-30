/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import com.sdh.healthcare.connector.stage.shape.ExportForm;
import com.sdh.healthcare.connector.stage.shape.RecordShape;
import com.sdh.healthcare.connector.core.failure.FailureStore;
import com.sdh.healthcare.connector.stage.shape.ShapeReport;
import com.sdh.healthcare.connector.stage.shape.TierZeroSum;
import java.io.PrintStream;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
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
 * refused: its structure alone can disclose, so it is read under a debug
 * grant, through {@code lineage} (build step DA6).
 * <p>
 * Given a span instead of a failure ({@code --from}, {@code --to}, at most
 * 31 days, and an error code if wanted), it sums the views of the stage's
 * open failures in it, at most {@value #MAX_SUMMED} (build step DA3,
 * {@link TierZeroSum}): each path, form and feature with how many records
 * it was seen in, those seen in fewer than {@value TierZeroSum#MINIMUM}
 * left out. Restricted records are left out of the sum, and counted.
 *
 * @param <C> the stage's context
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ShapeCommand<C extends FailureAdmin>
        implements CliOperation<C, ShapeCommand.Request, Integer>
{

    /** The most failures one sum reads. */
    public static final int MAX_SUMMED = 1_000;

    /** The flag asking for tier 0x, the export form (DEBUG-ACCESS §5.2). */
    public static final String EXPORT_FORM = "export-form";

    /** The option giving where who gets the export form is. */
    public static final String RECIPIENT = "recipient-location";

    /** The longest span one sum covers. */
    public static final Duration MAX_SPAN = Duration.ofDays(31);

    /**
     * What is asked: one failure, or the failures of a span.
     *
     * @param itemId    the failure's item; null for a span
     * @param seq       its record number; null for a span
     * @param from      the span's start; null for one failure
     * @param to        its end; null for one failure
     * @param errorCode in a span, only failures with this code; null for
     *                  any
     * @param signOff   the privacy official's sign-off of the export
     *                  form, by reference, for tier 0x (DEBUG-ACCESS.md
     *                  §5.2); null for tier 0
     * @param recipient where who gets the export form is, as stated; null
     *                  if not stated
     * @param publicKey the key to seal to, PEM
     */
    public record Request(UUID itemId, Long seq, Instant from, Instant to,
            String errorCode, String signOff, StatedLocation recipient,
            Given<byte[]> publicKey)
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
    public Lockbox lockbox()
    {
        return Lockbox.ASKS;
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
                shape --from <date|instant> --to <date|instant>
                      [--error-code <code>] < operator-public.pem
                shape ... --export-form --sign-off <reference>
                      [--recipient-location <region|country>]
                      [--location-basis <reference>]
                    Prints a failed record's shape (DEBUG-ACCESS.md §5.1):
                    each path, how often it occurs, and its values' forms
                    and text features, every value masked. As JSON,
                    encrypted (JWE) to the public key read from standard
                    input, on a line starting "sdh-export: ". A record
                    with a restrictive security label is refused. With a
                    span (at most 31 days) instead, sums the shapes of the
                    stage's open failures in it, at most 1,000, each path,
                    form and feature with how many records it was seen in;
                    those seen in fewer than 11 are left out, as are
                    restricted records. Audited with the key's SHA-256.
                    With --export-form, tier 0x (DEBUG-ACCESS.md §5.2):
                    the same view, marked as the export form the buyer's
                    privacy official signed off, with that sign-off's
                    reference, for the vendor's support. Through the
                    control API, the reference is the stage's
                    sdh.control.debug.export-sign-off, and is refused
                    unset. With a data boundary set, say where who gets it
                    is, and what allows it if that is outside
                    (DATA-BOUNDARY.md).""";
    }

    @Override
    public Set<String> options()
    {
        return Set.of("item-id", "seq", "from", "to", "error-code",
                "sign-off", RECIPIENT, StatedLocation.BASIS_OPTION);
    }

    @Override
    public Set<String> flags()
    {
        return Set.of(EXPORT_FORM);
    }

    @Override
    public Request bind(AdminArgs arguments, C context)
    {
        boolean span = arguments.option("from").isPresent()
                || arguments.option("to").isPresent();
        if (span && (arguments.option("item-id").isPresent()
                || arguments.option("seq").isPresent()))
        {
            throw new AdminArgs.UsageException("Give --item-id and --seq,"
                    + " or --from and --to, not both");
        }
        if (!span && arguments.option("error-code").isPresent())
        {
            throw new AdminArgs.UsageException("--error-code goes with a"
                    + " span");
        }
        return new Request(span ? null : FailureCommands.itemId(
                arguments.required("item-id")),
                span ? null : FailureCommands.seq(arguments.required("seq")),
                span ? AuditCommands.time("from", arguments.required("from"))
                        : null,
                span ? AuditCommands.time("to", arguments.required("to"))
                        : null,
                arguments.option("error-code").orElse(null),
                signOff(arguments), recipient(arguments),
                () -> FailureCommands.input(
                        arguments.input(context::reasonInput),
                        ExportSealer.MAX_KEY_BYTES, "public key"));
    }

    /**
     * Seals the failed record's view, or the span's sum, to the sink.
     *
     * @return how many paths the view holds, or how many records the sum
     *         holds
     * @throws IllegalStateException if there is no such failure, the
     *                               record is restricted, or a span has
     *                               too few to sum
     */
    @Override
    public Integer run(Request request, C context, Invocation invocation)
            throws Exception
    {
        if (request.itemId() == null)
        {
            return sum(request, context, invocation);
        }
        AuditRecord audit = invocation.audit();
        StatedLocation.audit(audit, request.recipient());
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
        if (context.failedRestricted(itemId, seq))
        {
            // Its row's labels restrict it (DS4P-TAGGING.md §5.4): not
            // read at all.
            Telemetry.get().labelsRestricted(context.stage(), 1);
            audit.add(Attr.OUTCOME, "restricted");
            throw new IllegalStateException("This record's labels restrict"
                    + " it, so it is read under a debug grant, through"
                    + " lineage (DEBUG-ACCESS.md §5.1, §8.1); export needs"
                    + " phi.export");
        }
        LockboxAdmin.refuseHeld(context, audit, itemId,
                seq == FailureStore.WHOLE_ITEM ? null : seq);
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
                    + " restrictive security label, so it is read under a"
                    + " debug grant, through lineage (DEBUG-ACCESS.md"
                    + " §5.1, §8.1); export needs phi.export");
        }
        audit.add(Attr.COUNT, report.pathCount());
        byte[] json = form(report.toJson(), request.signOff(), audit);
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
     * Sums the views of the span's open failures and seals the sum.
     *
     * @param <A>        the stage's context
     * @param request    the span
     * @param context    the stage
     * @param invocation the run
     * @return how many records the sum holds
     * @throws Exception if a failure can't be read, or there are too few
     */
    private static <A extends FailureAdmin> Integer sum(Request request,
            A context, Invocation invocation) throws Exception
    {
        AuditRecord audit = invocation.audit();
        StatedLocation.audit(audit, request.recipient());
        audit.add(Attr.STAGE, context.stage());
        audit.add(Attr.KIND, "sum");
        audit.add(Attr.SELECTOR, request.from() + "/" + request.to());
        if (request.errorCode() != null)
        {
            audit.add(Attr.ERROR_CODE, request.errorCode());
        }
        span(request.from(), request.to());
        ExportSealer sealer = new ExportSealer(request.publicKey().get());
        audit.add(Attr.RECIPIENT_KEY, sealer.fingerprint());
        List<FailureStore.Listed> failures = context.failures()
                .listOpenBetween(request.from(), request.to(),
                        request.errorCode(), MAX_SUMMED);
        TierZeroSum sum = new TierZeroSum("shape");
        long bytes = 0;
        for (FailureStore.Listed failure : failures)
        {
            FailureStore.Failure each = failure.stored().failure();
            if (each.seq() == FailureStore.WHOLE_ITEM)
            {
                // A whole item failed, with no record of its own to read.
                continue;
            }
            if (context.failedRestricted(each.itemId(), each.seq()))
            {
                // Its row's labels restrict it: not read at all.
                sum.leaveOutRestricted();
                Telemetry.get().labelsRestricted(context.stage(), 1);
                continue;
            }
            if (context.lockboxed(each.itemId(), each.seq()))
            {
                // A person's restriction holds it back (LOCKBOX.md §6.4):
                // not read at all, and counted as refused.
                sum.leaveOutRestricted();
                continue;
            }
            byte[] content = context.failedContent(each.itemId(),
                    each.seq());
            try
            {
                bytes += content.length;
                sum.add(RecordShape.of(content));
            }
            finally
            {
                Arrays.fill(content, (byte) 0);
            }
        }
        audit.add(Attr.BYTES, bytes);
        audit.add(Attr.COUNT, sum.views());
        if (sum.restricted() > 0)
        {
            audit.add(Attr.REFUSED_COUNT, sum.restricted());
        }
        if (!sum.enough())
        {
            audit.add(Attr.OUTCOME, "too-few");
        }
        byte[] json = form(sum.toJson(), request.signOff(), audit);
        try
        {
            invocation.sink().sealed(sealer.seal(json));
        }
        finally
        {
            Arrays.fill(json, (byte) 0);
        }
        return (int) sum.views();
    }

    /**
     * Reads a span's end: an instant, or a date, which is its start in
     * UTC.
     *
     * @param name  the option, for errors
     * @param value its value
     * @return the time
     * @throws AdminArgs.UsageException if it is neither
     */
    public static Instant time(String name, String value)
    {
        return AuditCommands.time(name, value);
    }

    /**
     * Checks a span: its end after its start, by at most 31 days.
     *
     * @param from its start
     * @param to   its end
     * @throws AdminArgs.UsageException if it isn't
     */
    public static void span(Instant from, Instant to)
    {
        if (!to.isAfter(from)
                || Duration.between(from, to).compareTo(MAX_SPAN) > 0)
        {
            throw new AdminArgs.UsageException("--to must be after --from,"
                    + " by at most 31 days");
        }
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
    /**
     * The sign-off a request for tier 0x gives: {@code --sign-off} goes
     * with {@code --export-form}, and only with it.
     *
     * @param arguments the request's arguments
     * @return the sign-off's reference; null for tier 0
     * @throws AdminArgs.UsageException if one is given without the other,
     *                                  or the reference isn't plain
     */
    public static String signOff(AdminArgs arguments)
    {
        boolean export = arguments.flag(EXPORT_FORM);
        String reference = arguments.option("sign-off").orElse(null);
        if (export != (reference != null))
        {
            throw new AdminArgs.UsageException("--export-form and"
                    + " --sign-off go together");
        }
        if (reference == null)
        {
            return null;
        }
        try
        {
            return ExportForm.signOff(reference);
        }
        catch (IllegalArgumentException failure)
        {
            throw new AdminArgs.UsageException(failure.getMessage());
        }
    }

    /**
     * Where who gets the export form is, as the request states it. Tier 0
     * goes to the caller alone, so it takes none.
     *
     * @param arguments the request's arguments
     * @return it; null for tier 0, or if none is stated and no data
     *         boundary is set
     * @throws AdminArgs.UsageException if it is given for tier 0, or isn't
     *                                  as the boundary needs
     */
    public static StatedLocation recipient(AdminArgs arguments)
    {
        if (arguments.flag(EXPORT_FORM))
        {
            return StatedLocation.of(arguments, RECIPIENT);
        }
        if (arguments.option(RECIPIENT).isPresent() || arguments
                .option(StatedLocation.BASIS_OPTION).isPresent())
        {
            throw new AdminArgs.UsageException(RECIPIENT + " and "
                    + StatedLocation.BASIS_OPTION + " go with the export"
                    + " form only");
        }
        return null;
    }

    /**
     * A view as it is sealed: tier 0, or tier 0x with its sign-off, which
     * is audited. The view given is cleared once the form is made.
     *
     * @param json    the tier 0 view, UTF-8
     * @param signOff the sign-off's reference; null for tier 0
     * @param audit   the run's audit event
     * @return what to seal
     */
    public static byte[] form(byte[] json, String signOff, AuditRecord audit)
    {
        if (signOff == null)
        {
            return json;
        }
        audit.add(Attr.TIER, "0x");
        audit.add(Attr.SIGN_OFF, signOff);
        try
        {
            return ExportForm.of(json, signOff);
        }
        finally
        {
            Arrays.fill(json, (byte) 0);
        }
    }
}
