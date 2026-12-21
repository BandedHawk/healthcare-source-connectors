/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.nimbusds.jose.util.JSONObjectUtils;
import com.sdh.healthcare.connector.core.audit.AccessLogView;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;

/**
 * {@code access-log --patient}: the access log of one patient (PHIPA
 * s. 10.1; EHDS Annex II; ACCESS-LOG.md §6), every audit event of every
 * stage about a record naming the patient, with whom it concerns, who
 * handled it, the type of information and where it came from. The caller's
 * public key, and the patient's identifiers, come on standard input, never
 * in the arguments, which may be logged; what is found is sealed to the
 * key, as {@code patients} seals what it finds. The output and the audit
 * name only counts.
 *
 * @param <C> what the command reads from
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccessLogCommand<C extends AccessLogAdmin>
        implements CliOperation<C, AccessLogCommand.Request,
                AccessLogCommand.Result>
{

    /** How many bytes of rows go in one sealed part, at most. */
    static final int PART_BYTES = 4 << 20;

    /** The longest span searched in the archive, as audit-find's. */
    static final Duration MAX_ARCHIVE_SPAN = Duration.ofDays(31);

    /**
     * What is asked.
     *
     * @param from    the span's start; null from the patient's first item
     * @param to      its end; null for now
     * @param archive whether the archives are searched too
     * @param lookup  the key to seal to, and the patient's identifiers
     */
    public record Request(Instant from, Instant to, boolean archive,
            Given<PatientsCommand.Lookup> lookup)
    {
    }

    /**
     * What was found: counts only.
     *
     * @param records the patient's records found
     * @param rows    events given about them
     * @param archive of those, found only in an archive
     * @param parts   parts sealed
     */
    public record Result(long records, long rows, long archive, int parts)
    {
    }

    /** Creates the command. */
    public AccessLogCommand()
    {
    }

    @Override
    public String name()
    {
        return "access-log";
    }

    @Override
    public String usage()
    {
        return """
                access-log --patient [--from <date|instant> --to <...>]
                        [--archive] < key-and-identifiers
                    The access log of one patient (PHIPA s. 10.1, EHDS
                    Annex II): every audit event of each stage about a
                    record naming the patient, with whom it concerns, who
                    handled or viewed it, the type of information and its
                    origin. Run at the transform stage, which reads split's
                    and its own subject registers and the journals of
                    sdh.stage.access-log.journals. Standard input is the
                    caller's public key (PEM), then the patient's
                    identifiers, one a line: system|value, or a value for
                    any system. Without a span, from a day before the
                    patient's first item landed until now; with --archive
                    the archives too, for a span of at most 31 days. The
                    result is sealed (JWE) to the key, on lines starting
                    "sdh-export: ", each a part of JSON lines, one an
                    event. Shows only counts.""";
    }

    @Override
    public Set<String> options()
    {
        return Set.of("from", "to");
    }

    @Override
    public Set<String> flags()
    {
        return Set.of("patient", "archive");
    }

    @Override
    public Permission permission()
    {
        return Permission.PHI_EXPORT;
    }

    @Override
    public Kind kind()
    {
        return Kind.SEALED;
    }

    @Override
    public Request bind(AdminArgs arguments, C context)
    {
        if (!arguments.flag("patient"))
        {
            throw new AdminArgs.UsageException("Give --patient: the log of"
                    + " a span isn't built yet");
        }
        Instant from = arguments.option("from")
                .map(text -> AuditCommands.time("from", text)).orElse(null);
        Instant to = arguments.option("to")
                .map(text -> AuditCommands.time("to", text)).orElse(null);
        boolean archive = arguments.flag("archive");
        if (from != null && to != null && !to.isAfter(from))
        {
            throw new AdminArgs.UsageException("--to must be after --from");
        }
        if (archive && (from == null || to == null
                || Duration.between(from, to).compareTo(MAX_ARCHIVE_SPAN)
                        > 0))
        {
            throw new AdminArgs.UsageException("With --archive, give --from"
                    + " and --to, at most 31 days apart");
        }
        return new Request(from, to, archive, () -> PatientsCommand.lookup(
                arguments.input(() -> System.in)));
    }

    @Override
    public Result run(Request request, C context, Invocation invocation)
            throws Exception
    {
        AuditRecord audit = invocation.audit();
        audit.add(Attr.STAGE, context.stage());
        PatientsCommand.Lookup lookup = request.lookup().get();
        if (lookup.wanted().isEmpty())
        {
            throw new AdminArgs.UsageException("Give the patient's"
                    + " identifiers after the key, one a line");
        }
        ExportSealer sealer = new ExportSealer(lookup.publicKey());
        audit.add(Attr.RECIPIENT_KEY, sealer.fingerprint());
        AccessLogView view = new AccessLogView(context.accessRegisters(),
                context.accessJournals(request.archive()),
                context.accountable().orElse(null), Clock.systemUTC());
        Parts parts = new Parts(sealer, invocation.sink());
        AccessLogView.Counts counts = view.patient(lookup.wanted(),
                request.from(), request.to(), parts::add);
        parts.finish();
        audit.add(Attr.OUTCOME, "patient");
        audit.add(Attr.COUNT, counts.rows());
        return new Result(counts.records(), counts.rows(), counts.archive(),
                parts.count);
    }

    @Override
    public void print(Result result, PrintStream out)
    {
        out.println("records found " + result.records() + ", events "
                + result.rows() + " (archive only " + result.archive()
                + "), in " + result.parts() + " sealed parts");
    }

    /** Seals the rows in parts, as patients does. */
    private static final class Parts
    {

        /** Seals the parts. */
        private final ExportSealer sealer;

        /** Where sealed parts go. */
        private final Invocation.Sink out;

        /** The part being filled. */
        private final ByteArrayOutputStream part =
                new ByteArrayOutputStream();

        /** Parts sealed. */
        private int count;

        /**
         * Creates the parts.
         *
         * @param sealer seals them
         * @param out    where they go
         */
        Parts(ExportSealer sealer, Invocation.Sink out)
        {
            this.sealer = sealer;
            this.out = out;
        }

        /**
         * Adds a row, sealing the part once it is full.
         *
         * @param row the row's fields
         */
        void add(Map<String, Object> row)
        {
            part.writeBytes((JSONObjectUtils.toJSONString(row) + "\n")
                    .getBytes(StandardCharsets.UTF_8));
            if (part.size() >= PART_BYTES)
            {
                seal(false);
            }
        }

        /** Seals what is left as the last part. */
        void finish()
        {
            seal(true);
        }

        /**
         * Seals the current part and gives it.
         *
         * @param last whether it is the last
         */
        private void seal(boolean last)
        {
            byte[] lines = part.toByteArray();
            part.reset();
            count++;
            try
            {
                out.sealed(sealer.seal(lines, Map.of("sdh_part", count,
                        "sdh_last", last)));
            }
            finally
            {
                Arrays.fill(lines, (byte) 0);
            }
        }
    }
}
