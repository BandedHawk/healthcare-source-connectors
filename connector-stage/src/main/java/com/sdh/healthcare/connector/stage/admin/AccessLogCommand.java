/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.nimbusds.jose.util.JSONObjectUtils;
import com.sdh.healthcare.connector.core.audit.AccessLogView;
import com.sdh.healthcare.connector.core.audit.AccessReview;
import com.sdh.healthcare.connector.core.audit.BalpForm;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import com.sdh.healthcare.connector.core.telemetry.Fields;
import com.sdh.healthcare.connector.core.telemetry.Telemetry;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.regex.Pattern;

/**
 * {@code access-log --patient}: the access log of one patient (PHIPA
 * s. 10.1; EHDS Annex II; ACCESS-LOG.md §6), every audit event of every
 * stage about a record naming the patient, with whom it concerns, who
 * handled it, the type of information and where it came from. The caller's
 * public key, and the patient's identifiers, come on standard input, never
 * in the arguments, which may be logged; what is found is sealed to the
 * key, as {@code patients} seals what it finds. The output and the audit
 * name only counts.
 * <p>
 * Without {@code --patient}, the log of a span of at most 31 days: every
 * event naming an item or record, with everyone those are about. It shows
 * many patients at once, so it needs a ticket and a second person's
 * approval (four eyes; through the control API, or the CLI with
 * {@code cli-four-eyes} waived).
 * <p>
 * With {@code --review}, the review of a span of at most 92 days, a
 * quarter (ACCESS-LOG.md §6.4): one sealed summary of counts, principals
 * and events to follow, never a patient ({@link AccessReview}). It shows no
 * one, so it needs no second person, and records no one as shown.
 * <p>
 * Each run is an access in itself: whom it showed is written to the
 * transform stage's register under the run's ID, and an
 * {@code access_log.produced} event naming the run as its item, so a later
 * log of one of those patients shows that their log was viewed.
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

    /** The longest span of a span's log. */
    static final Duration MAX_SPAN = Duration.ofDays(31);

    /** The longest span of a review: a quarter. */
    static final Duration MAX_REVIEW = Duration.ofDays(92);

    /** People viewed a day above which a review finds a principal. */
    static final int THRESHOLD = 50;

    /** A purpose: an HL7 purpose of use, or a buyer's own code. */
    private static final Pattern PURPOSE =
            Pattern.compile("[A-Za-z0-9._-]{1,64}");

    /** The event each run emits. */
    static final String PRODUCED = "access_log.produced";

    /** A ticket: the request or case the span is for. */
    private static final Pattern TICKET =
            Pattern.compile("[A-Za-z0-9._:/-]{1,64}");

    /** The forms the log is given in: PHIPA's JSON lines, or BALP's. */
    static final Set<String> FORMS = Set.of("phipa", "balp");

    /** The attributes of the run's own audit copied to its event. */
    private static final List<Attr> COPIED = List.of(Attr.OPERATOR,
            Attr.REQUESTED_BY, Attr.APPROVED_BY, Attr.TICKET,
            Attr.OPERATION_ID, Attr.ACTION_REASON);

    /**
     * What is asked.
     *
     * @param patient whether one patient's log is asked for, not a
     *                span's
     * @param from    the span's start; null from the patient's first item
     * @param to      its end; null for now
     * @param archive whether the archives are searched too
     * @param ticket  the request or case a span's log is for; null for a
     *                patient's
     * @param form    {@code phipa} for JSON lines, {@code balp} for FHIR
     *                AuditEvents
     * @param review  the review asked for; null for a log
     * @param lookup  the key to seal to, and the patient's identifiers
     */
    public record Request(boolean patient, Instant from, Instant to,
            boolean archive, String ticket, String form, Review review,
            Given<PatientsCommand.Lookup> lookup)
    {
    }

    /**
     * A review's settings.
     *
     * @param threshold people viewed a day above which a principal is
     *                  found
     * @param purposes  the purposes expected; empty to find only views
     *                  with none
     */
    public record Review(int threshold, Set<String> purposes)
    {

        /**
         * Keeps the purposes unchangeable.
         *
         * @param threshold as in the record, above
         * @param purposes  as in the record, above
         */
        public Review
        {
            purposes = Set.copyOf(purposes);
        }
    }

    /**
     * What was found: counts only.
     *
     * @param records  the records found
     * @param rows     events given about them
     * @param archive  of those, found only in an archive
     * @param subjects people shown
     * @param parts    parts sealed
     * @param findings a review's findings; -1 for a log
     */
    public record Result(long records, long rows, long archive,
            long subjects, int parts, long findings)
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
                        [--archive] [--form phipa|balp]
                        < key-and-identifiers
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
                    event; with --form balp, one FHIR R4 AuditEvent a line
                    (IHE BALP's patterns), one a person an event. Shows
                    only counts.
                access-log --from <date|instant> --to <...> --ticket <ref>
                        [--archive] [--form phipa|balp] < key
                    The access log of a span of at most 31 days: every
                    event naming an item or record, with everyone those are
                    about. Needs a second person's approval: through the
                    control API (POST /access-log/span), or with
                    cli-four-eyes waived. Standard input is the caller's
                    public key alone.
                access-log --review --from <date|instant> --to <...>
                        [--threshold <people a day>]
                        [--purposes <code,...>] [--archive] < key
                    The review of a span of at most 92 days (ACCESS-LOG.md
                    §6.4), one sealed summary, counts only, no patient:
                    principals who viewed more than --threshold (default
                    50) distinct people in a day; views with no purpose,
                    ticket or debug case, and, given --purposes, views with
                    another; views under a debug case naming no grant;
                    break-glass declarations and plaintext restores. Each
                    finding names its events (stage:chain:seq) to follow
                    with audit-find or --patient. Standard input is the
                    caller's public key alone.
                Each log records whom it showed, so that a later log of
                one of them shows it (access_log.produced).""";
    }

    @Override
    public Set<String> options()
    {
        return Set.of("from", "to", "ticket", "form", "threshold",
                "purposes");
    }

    @Override
    public Set<String> flags()
    {
        return Set.of("patient", "archive", "review");
    }

    @Override
    public Permission permission()
    {
        return Permission.PHI_EXPORT;
    }

    @Override
    public Lockbox lockbox()
    {
        return Lockbox.OWN_REQUEST;
    }

    @Override
    public Kind kind()
    {
        return Kind.SEALED;
    }

    /**
     * A span's log shows many patients, so a second person approves it
     * (ACCESS-LOG.md §6.1); one patient's doesn't need it.
     *
     * @param request the request
     * @return four eyes for a span
     */
    @Override
    public Approval approval(Request request)
    {
        return request.patient() || request.review() != null
                ? Approval.NONE : Approval.FOUR_EYES;
    }

    @Override
    public Request bind(AdminArgs arguments, C context)
    {
        boolean patient = arguments.flag("patient");
        Instant from = arguments.option("from")
                .map(text -> AuditCommands.time("from", text)).orElse(null);
        Instant to = arguments.option("to")
                .map(text -> AuditCommands.time("to", text)).orElse(null);
        boolean archive = arguments.flag("archive");
        if (from != null && to != null && !to.isAfter(from))
        {
            throw new AdminArgs.UsageException("--to must be after --from");
        }
        Review review = review(arguments, patient, from, to);
        if (review != null)
        {
            return new Request(false, from, to, archive, null, "phipa",
                    review, () -> PatientsCommand.lookup(arguments.input(
                            () -> System.in)));
        }
        if (archive && (from == null || to == null
                || Duration.between(from, to).compareTo(MAX_ARCHIVE_SPAN)
                        > 0))
        {
            throw new AdminArgs.UsageException("With --archive, give --from"
                    + " and --to, at most 31 days apart");
        }
        String form = arguments.option("form").orElse("phipa");
        if (!FORMS.contains(form))
        {
            throw new AdminArgs.UsageException("--form is phipa or balp");
        }
        String ticket = arguments.option("ticket").orElse(null);
        if (patient && ticket != null)
        {
            throw new AdminArgs.UsageException("--ticket is for a span's log");
        }
        if (!patient)
        {
            if (from == null || to == null
                    || Duration.between(from, to).compareTo(MAX_SPAN) > 0)
            {
                throw new AdminArgs.UsageException("Give --patient, or"
                        + " --from and --to at most 31 days apart");
            }
            if (ticket == null || !TICKET.matcher(ticket).matches())
            {
                throw new AdminArgs.UsageException("A span's log needs"
                        + " --ticket: the request or case it is for (letters,"
                        + " digits and . _ : / -, up to 64)");
            }
        }
        return new Request(patient, from, to, archive, ticket, form, null,
                () -> PatientsCommand.lookup(arguments.input(
                        () -> System.in)));
    }

    /**
     * A review's settings, if one is asked for.
     *
     * @param arguments the arguments
     * @param patient   whether {@code --patient} was given
     * @param from      the span's start; null if not given
     * @param to        its end; null if not given
     * @return the review; null if not asked for
     * @throws AdminArgs.UsageException if the review is asked for wrongly,
     *                                  or its options are given without it
     */
    static Review review(AdminArgs arguments, boolean patient, Instant from,
            Instant to)
    {
        boolean asked = arguments.flag("review");
        if (!asked)
        {
            if (arguments.option("threshold").isPresent()
                    || arguments.option("purposes").isPresent())
            {
                throw new AdminArgs.UsageException("--threshold and"
                        + " --purposes are for --review");
            }
            return null;
        }
        if (patient || arguments.option("ticket").isPresent()
                || arguments.option("form").isPresent())
        {
            throw new AdminArgs.UsageException("--review takes no --patient,"
                    + " --ticket or --form");
        }
        if (from == null || to == null
                || Duration.between(from, to).compareTo(MAX_REVIEW) > 0)
        {
            throw new AdminArgs.UsageException("--review needs --from and"
                    + " --to at most 92 days apart");
        }
        int threshold;
        try
        {
            threshold = Integer.parseInt(arguments.option("threshold")
                    .orElse(String.valueOf(THRESHOLD)).strip());
        }
        catch (NumberFormatException notANumber)
        {
            threshold = 0;
        }
        if (threshold < 1)
        {
            throw new AdminArgs.UsageException("--threshold is a number of"
                    + " people, at least 1");
        }
        Set<String> purposes = new TreeSet<>();
        for (String each : arguments.option("purposes").orElse("")
                .split(","))
        {
            String purpose = each.strip();
            if (purpose.isEmpty())
            {
                continue;
            }
            if (!PURPOSE.matcher(purpose).matches())
            {
                throw new AdminArgs.UsageException("--purposes are codes:"
                        + " letters, digits and . _ -, up to 64 each");
            }
            purposes.add(purpose);
        }
        return new Review(threshold, purposes);
    }

    @Override
    public Result run(Request request, C context, Invocation invocation)
            throws Exception
    {
        AuditRecord audit = invocation.audit();
        audit.add(Attr.STAGE, context.stage());
        PatientsCommand.Lookup lookup = request.lookup().get();
        if (request.review() != null)
        {
            return review(request, context, invocation, lookup);
        }
        if (request.patient() && lookup.wanted().isEmpty())
        {
            throw new AdminArgs.UsageException("Give the patient's"
                    + " identifiers after the key, one a line");
        }
        if (!request.patient() && !lookup.wanted().isEmpty())
        {
            throw new AdminArgs.UsageException("A span's log takes the key"
                    + " alone, no identifiers");
        }
        if (request.ticket() != null)
        {
            audit.add(Attr.TICKET, request.ticket());
        }
        ExportSealer sealer = new ExportSealer(lookup.publicKey());
        audit.add(Attr.RECIPIENT_KEY, sealer.fingerprint());
        AccessLogView view = new AccessLogView(context.accessRegisters(),
                context.accessJournals(request.archive()),
                context.accountable().orElse(null), Clock.systemUTC());
        Parts parts = new Parts(sealer, invocation.sink());
        Consumer<Map<String, Object>> rows = "balp".equals(request.form())
                ? row -> BalpForm.events(row).forEach(parts::add)
                : parts::add;
        audit.add(Attr.FORMAT, request.form());
        String mode = request.patient() ? "patient" : "span";
        AccessLogView.Counts counts;
        try
        {
            counts = request.patient() ? view.patient(lookup.wanted(),
                    request.from(), request.to(), rows)
                    : view.span(request.from(), request.to(), rows);
        }
        catch (AccessLogView.TooWide wide)
        {
            throw new AdminArgs.UsageException(wide.getMessage());
        }
        parts.finish();
        UUID run = UUID.randomUUID();
        context.recordShown(run, counts.subjects());
        audit.add(Attr.OUTCOME, mode);
        audit.add(Attr.COUNT, counts.rows());
        audit.add(Attr.ROWS, counts.subjects().size());
        audit.add(Attr.RUN_ID, run);
        Telemetry.get().audit(PRODUCED, produced(audit, context.stage(),
                mode, run, counts, sealer.fingerprint()));
        return new Result(counts.records(), counts.rows(), counts.archive(),
                counts.subjects().size(), parts.count, -1);
    }

    /**
     * Runs a review: the span's log, tallied, never given; the summary
     * sealed as one part. It shows no patient, so it records no one as
     * shown.
     *
     * @param request    the request
     * @param context    what it reads from
     * @param invocation the invocation, for its audit and output
     * @param lookup     the key to seal to
     * @return the counts
     * @throws Exception if the registers or journals can't be read
     */
    private static Result review(Request request, AccessLogAdmin context,
            Invocation invocation, PatientsCommand.Lookup lookup)
            throws Exception
    {
        AuditRecord audit = invocation.audit();
        if (!lookup.wanted().isEmpty())
        {
            throw new AdminArgs.UsageException("A review takes the key"
                    + " alone, no identifiers");
        }
        ExportSealer sealer = new ExportSealer(lookup.publicKey());
        audit.add(Attr.RECIPIENT_KEY, sealer.fingerprint());
        AccessLogView view = new AccessLogView(context.accessRegisters(),
                context.accessJournals(request.archive()),
                context.accountable().orElse(null), Clock.systemUTC());
        AccessReview review = new AccessReview(request.review().threshold(),
                request.review().purposes());
        AccessLogView.Counts counts;
        try
        {
            counts = view.span(request.from(), request.to(), review, review);
        }
        catch (AccessLogView.TooWide wide)
        {
            throw new AdminArgs.UsageException(wide.getMessage()
                    + " Review a shorter span at a time.");
        }
        Parts parts = new Parts(sealer, invocation.sink());
        parts.add(review.summary(request.from(), request.to()));
        parts.finish();
        audit.add(Attr.OUTCOME, "review");
        audit.add(Attr.COUNT, review.findings());
        audit.add(Attr.ROWS, counts.rows());
        return new Result(counts.records(), counts.rows(), counts.archive(),
                0, parts.count, review.findings());
    }

    /**
     * The run's own event (ACCESS-LOG.md §6.3): naming the run as its
     * item, so that the people it showed, recorded under the run, find it
     * in their own log; counts only, no patient.
     *
     * @param audit       the run's audit, whose principals it repeats
     * @param stage       the stage
     * @param mode        {@code patient} or {@code span}
     * @param run         the run's ID
     * @param counts      what it found
     * @param fingerprint the key it was sealed to
     * @return the event's fields
     */
    static Fields produced(AuditRecord audit, String stage, String mode,
            UUID run, AccessLogView.Counts counts, String fingerprint)
    {
        Fields fields = Fields.of(Attr.STAGE, stage)
                .with(Attr.KIND, mode)
                .with(Attr.ITEM_ID, run)
                .with(Attr.FORMAT, audit.fields().toStrings()
                        .getOrDefault(Attr.FORMAT.key(), "phipa"))
                .with(Attr.COUNT, counts.rows())
                .with(Attr.ROWS, counts.subjects().size())
                .with(Attr.RECIPIENT_KEY, fingerprint);
        Map<String, String> given = audit.fields().toStrings();
        for (Attr attribute : COPIED)
        {
            String value = given.get(attribute.key());
            if (value != null)
            {
                fields = fields.with(attribute, value);
            }
        }
        return fields;
    }

    @Override
    public void print(Result result, PrintStream out)
    {
        if (result.findings() >= 0)
        {
            out.println("events reviewed " + result.rows() + " (archive"
                    + " only " + result.archive() + "), findings "
                    + result.findings() + ", in one sealed part");
            return;
        }
        out.println("records found " + result.records() + ", events "
                + result.rows() + " (archive only " + result.archive()
                + "), people " + result.subjects() + ", in "
                + result.parts() + " sealed parts");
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
