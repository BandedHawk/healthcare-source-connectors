/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.nimbusds.jose.util.JSONObjectUtils;
import com.sdh.healthcare.connector.core.audit.AuditArchive;
import com.sdh.healthcare.connector.core.audit.AuditTrail;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Every stage's commands on its durable audit journal (HIPAA.md §3.1,
 * audit controls): {@code audit-verify} checks it for changes and gaps,
 * {@code audit-export} writes it out for the operator's SIEM, and
 * {@code audit-prune} removes chains older than the operator's retention.
 * The journal holds no PHI, so neither does their output.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
final class AuditCommands
{

    /**
     * How long an unclosed chain may go unwritten before {@code
     * audit-verify} counts its process as stopped abruptly, by default.
     */
    /** An item ID's form: a UUID. */
    private static final Pattern UUID_FORM = Pattern.compile(
            "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}"
            + "-[0-9a-fA-F]{12}");

    /** A record ID's form: base32 of an HMAC (DESIGN.md §7.3). */
    private static final Pattern RECORD_FORM =
            Pattern.compile("[A-Za-z2-7]{16,128}=*");

    static final Duration STALE = Duration.ofMinutes(10);

    /** Not instantiated. */
    private AuditCommands()
    {
    }

    /**
     * The commands.
     *
     * @return them
     */
    static List<AdminCommand<AuditTarget>> all()
    {
        return List.of(new Verify(), new Export(), new Find(), new Prune());
    }

    /**
     * Reads a time: an instant, such as {@code 2026-11-20T09:00:00Z}, or
     * a date, which is its start in UTC.
     *
     * @param name  the option, for errors
     * @param value its value
     * @return the time
     * @throws AdminArgs.UsageException if it is neither
     */
    static Instant time(String name, String value)
    {
        try
        {
            return value.contains("T") ? Instant.parse(value)
                    : LocalDate.parse(value).atStartOfDay(ZoneOffset.UTC)
                            .toInstant();
        }
        catch (DateTimeParseException malformed)
        {
            throw new AdminArgs.UsageException("--" + name + " must be a date"
                    + " (2026-11-20) or an instant (2026-11-20T09:00:00Z)");
        }
    }

    /**
     * An optional time option.
     *
     * @param arguments the options
     * @param name      the option
     * @return the time; empty if not given
     */
    private static Optional<Instant> time(AdminArgs arguments, String name)
    {
        return arguments.option(name).map(value -> time(name, value));
    }

    /** {@code audit-verify}. */
    static final class Verify implements CliOperation<AuditTarget,
            Verify.Request, Verify.Result>, Answering<Verify.Result>
    {

        /**
         * What is asked.
         *
         * @param from  the span's start; null for the first chain
         * @param to    its end; null for now
         * @param stale how long unwritten before an open chain is a
         *              warning
         * @param archive whether to check the chains against the archive
         */
        record Request(Instant from, Instant to, Duration stale,
                boolean archive)
        {
        }

        /**
         * What was found.
         *
         * @param found  each chain, with what is wrong with it
         * @param sealed whether seals were checked: false with no public
         *               signing key configured
         */
        record Result(AuditTrail.Verification found, boolean sealed)
        {
        }

        /** Creates the command. */
        Verify()
        {
        }

        @Override
        public String name()
        {
            return "audit-verify";
        }

        @Override
        public String usage()
        {
            return """
                    audit-verify [--from <date|instant>] [--to <...>]
                                 [--stale <minutes>] [--archive]
                        Checks the audit journal's chains written in the
                        span (all by default), each from its start: every
                        entry's hash and number, each chain's head, and
                        every seal against the stage's signing key. Shows
                        each chain with what is wrong: a gap, a broken or
                        rewritten entry, a missing head or a bad seal mean
                        the journal was changed (exit status 1); entries
                        after the last seal, or a chain whose process
                        stopped without closing it (not written for
                        --stale minutes, 10), are warnings. With
                        --archive, each chain is also checked against its
                        copy in the audit archive: a copied entry that
                        differs, one noted as copied but missing, entries
                        or whole chains the archive holds that the journal
                        doesn't, unless pruned, mean a change; entries not
                        copied for --stale minutes are a warning. Reads
                        only.""";
        }

        @Override
        public Set<String> options()
        {
            return Set.of("from", "to", "stale");
        }

        @Override
        public Set<String> flags()
        {
            return Set.of("archive");
        }

        @Override
        public Permission permission()
        {
            return Permission.AUDIT_READ;
        }

        @Override
        public Kind kind()
        {
            return Kind.QUERY;
        }

        @Override
        public Map<String, Object> answer(Result result)
        {
            AuditTrail.Verification found = result.found();
            return Answers.object("chains", Answers.list(found.chains(),
                    chain -> Answers.object("chainId", chain.chainId(),
                            "source", chain.source(), "pod", chain.pod(),
                            "startedAt", chain.startedAt(), "closedAt",
                            chain.closedAt(), "entries", chain.entries(),
                            "seals", chain.seals(), "sealedUpTo",
                            chain.sealedUpTo(), "changed", chain.tampered(),
                            "problems", Answers.list(chain.problems(),
                                    problem -> Answers.object("kind",
                                            problem.kind(), "changed",
                                            problem.kind().tampering(),
                                            "seq", problem.seq(), "count",
                                            problem.count())))),
                    "entries", found.entries(), "sealsChecked",
                    result.sealed(), "changed", found.chains().stream()
                            .filter(AuditTrail.ChainReport::tampered)
                            .count());
        }

        @Override
        public Request bind(AdminArgs arguments, AuditTarget context)
        {
            return new Request(time(arguments, "from").orElse(null),
                    time(arguments, "to").orElse(null),
                    arguments.option("stale").map(Verify::minutes)
                            .orElse(STALE), arguments.flag("archive"));
        }

        @Override
        public Result run(Request request, AuditTarget context,
                Invocation invocation) throws Exception
        {
            List<AuditTrail.SealKey> keys = context.sealKeys();
            AuditArchive archive = null;
            if (request.archive())
            {
                archive = context.archive().orElseThrow(() ->
                        new AdminArgs.UsageException("--archive needs the"
                                + " stage's audit archive set"
                                + " (sdh.telemetry.journal.archive"
                                + ".location)"));
            }
            AuditTrail.Verification found = context.trail().verify(
                    request.from(), request.to(), keys, Instant.now(),
                    request.stale(), archive);
            long tampered = found.chains().stream()
                    .filter(AuditTrail.ChainReport::tampered).count();
            invocation.audit().add(Attr.COUNT, found.entries());
            invocation.audit().add(Attr.OUTCOME, tampered == 0 ? "intact"
                    : "changed");
            return new Result(found, !keys.isEmpty());
        }

        /**
         * Prints each chain with what is wrong with it.
         *
         * @param result what was found
         * @param out    where to
         * @throws StatusParts.Unavailable if a chain was changed, so the
         *                                 exit status is 1
         */
        @Override
        public void print(Result result, PrintStream out)
                throws StatusParts.Unavailable
        {
            AuditTrail.Verification found = result.found();
            for (AuditTrail.ChainReport chain : found.chains())
            {
                out.println(chain.chainId() + " " + chain.source() + " pod="
                        + chain.pod() + " started=" + chain.startedAt()
                        + (chain.closedAt() == null ? " open"
                                : " closed=" + chain.closedAt())
                        + " entries=" + chain.entries() + " seals="
                        + chain.seals()
                        + (chain.sealedUpTo() < 0 ? ""
                                : " sealed-up-to=" + chain.sealedUpTo()));
                for (AuditTrail.Problem problem : chain.problems())
                {
                    out.println("    " + (problem.kind().tampering()
                            ? "CHANGED " : "warning ") + problem.kind()
                            + " at " + problem.seq()
                            + (problem.count() > 1
                                    ? " (" + problem.count() + ")" : ""));
                }
            }
            long tampered = found.chains().stream()
                    .filter(AuditTrail.ChainReport::tampered).count();
            out.println(found.chains().size() + " chains, " + found.entries()
                    + " entries"
                    + (!result.sealed() ? "; seals not checked: no public"
                            + " signing key configured" : "")
                    + "; " + (tampered == 0 ? "no changes found"
                            : tampered + " chains changed"));
            if (tampered > 0)
            {
                throw new StatusParts.Unavailable();
            }
        }

        /**
         * Reads {@code --stale}.
         *
         * @param value the option's value
         * @return the duration
         * @throws AdminArgs.UsageException if it isn't a whole number of
         *                                  minutes, at least 1
         */
        private static Duration minutes(String value)
        {
            try
            {
                long minutes = Long.parseLong(value);
                if (minutes >= 1)
                {
                    return Duration.ofMinutes(minutes);
                }
            }
            catch (NumberFormatException malformed)
            {
                // reported below
            }
            throw new AdminArgs.UsageException(
                    "--stale must be a whole number of minutes, at least 1");
        }
    }

    /** {@code audit-export}. */
    static final class Export implements CliOperation<AuditTarget,
            Export.Request, Long>
    {

        /**
         * What is asked.
         *
         * @param from the span's start; null for the first event
         * @param to   its end; null for now
         */
        record Request(Instant from, Instant to)
        {
        }

        /** Creates the command. */
        Export()
        {
        }

        @Override
        public String name()
        {
            return "audit-export";
        }

        @Override
        public String usage()
        {
            return """
                    audit-export [--from <date|instant>] [--to <...>]
                        Prints the audit journal's events emitted in the
                        span (all by default), oldest first, one JSON
                        object a line: chain, seq, at, event, severity,
                        attributes and the entry's hash, for a SIEM or an
                        archive. Events hold no PHI. Reads only.""";
        }

        @Override
        public Set<String> options()
        {
            return Set.of("from", "to");
        }

        @Override
        public Set<String> flags()
        {
            return Set.of();
        }

        @Override
        public Permission permission()
        {
            return Permission.AUDIT_READ;
        }

        @Override
        public Lockbox lockbox()
        {
            return Lockbox.NO_RECORD_CONTENT;
        }

        @Override
        public Kind kind()
        {
            return Kind.QUERY;
        }

        @Override
        public Request bind(AdminArgs arguments, AuditTarget context)
        {
            return new Request(time(arguments, "from").orElse(null),
                    time(arguments, "to").orElse(null));
        }

        /**
         * Streams the events to the sink, one row each.
         *
         * @return how many
         */
        @Override
        public Long run(Request request, AuditTarget context,
                Invocation invocation) throws Exception
        {
            HexFormat hex = HexFormat.of();
            long count = context.trail().export(request.from(),
                    request.to(), event ->
                    {
                        Map<String, Object> line = new LinkedHashMap<>();
                        line.put("chain", event.chainId().toString());
                        line.put("seq", event.seq());
                        line.put("at", event.at().toString());
                        line.put("event", event.name());
                        line.put("severity", event.severity());
                        line.put("attributes", event.attributes());
                        line.put("hash", hex.formatHex(event.hash()));
                        invocation.sink().row(line);
                    });
            invocation.audit().add(Attr.COUNT, count);
            return count;
        }

        /**
         * Prints nothing more: the events went to the sink.
         *
         * @param result how many
         * @param out    unused
         */
        @Override
        public void print(Long result, PrintStream out)
        {
        }
    }

    /**
     * {@code audit-find}: the audit events about some records, such as one
     * patient's once {@code patients} has found them: an audit report for
     * an individual, as ONC's 45 CFR 170.315(d)(3) and ASTM E2147 describe
     * one, kept apart from the journal's events, which name no patient.
     * The operator's public key and the item and record IDs come on
     * standard input; what is found is sealed to the key, since which
     * events concern one person is itself about that person.
     */
    static final class Find implements CliOperation<AuditTarget,
            Find.Request, Find.Result>
    {

        /** The longest span searched in the archive. */
        static final Duration MAX_ARCHIVE_SPAN = Duration.ofDays(31);

        /** How many bytes of found lines go in one sealed part, at most. */
        static final int PART_BYTES = 4 << 20;

        /** The longest standard input read: a key and IDs. */
        static final int MAX_INPUT = 4 << 20;

        /** The end of a PEM public key, after which the IDs follow. */
        private static final String PEM_END = "-----END PUBLIC KEY-----";

        /**
         * What is asked.
         *
         * @param from    the span's start
         * @param to      its end
         * @param archive whether the archive is searched too
         * @param wanted  the key and the IDs, read when run
         */
        record Request(Instant from, Instant to, boolean archive,
                Given<Wanted> wanted)
        {
        }

        /**
         * The key the result is sealed to, and the IDs looked for.
         *
         * @param publicKey the key, PEM
         * @param items     item IDs
         * @param records   record IDs
         */
        record Wanted(byte[] publicKey, Set<String> items,
                Set<String> records)
        {
        }

        /**
         * What was found: counts only.
         *
         * @param journal events found in the journal
         * @param archive events found only in the archive
         * @param parts   parts sealed
         */
        record Result(long journal, long archive, int parts)
        {
        }

        /** Creates the command. */
        Find()
        {
        }

        @Override
        public String name()
        {
            return "audit-find";
        }

        @Override
        public String usage()
        {
            return """
                    audit-find --from <date|instant> --to <...> [--archive]
                            < key-and-ids
                        Finds the audit events about some records, such
                        as a patient's once patients has found them (an
                        audit report for an individual). Standard input
                        is the operator's public key (PEM), then one ID a
                        line: an item's (a UUID) or a record's. Searches
                        the journal over the span, and with --archive the
                        audit archive too (at most 31 days), for events
                        the journal no longer holds. The result is sealed
                        (JWE) to the key, on lines starting "sdh-export: ",
                        each a part of JSON lines as audit-export gives
                        them. Shows only counts.""";
        }

        @Override
        public Set<String> options()
        {
            return Set.of("from", "to");
        }

        @Override
        public Set<String> flags()
        {
            return Set.of("archive");
        }

        @Override
        public Permission permission()
        {
            return Permission.PHI_EXPORT;
        }

        @Override
        public Lockbox lockbox()
        {
            return Lockbox.NO_RECORD_CONTENT;
        }

        @Override
        public Kind kind()
        {
            return Kind.SEALED;
        }

        @Override
        public Request bind(AdminArgs arguments, AuditTarget context)
        {
            Instant from = time(arguments, "from").orElseThrow(() ->
                    new AdminArgs.UsageException("--from is required"));
            Instant to = time(arguments, "to").orElseThrow(() ->
                    new AdminArgs.UsageException("--to is required"));
            boolean archive = arguments.flag("archive");
            if (!to.isAfter(from))
            {
                throw new AdminArgs.UsageException(
                        "--to must be after --from");
            }
            if (archive && Duration.between(from, to)
                    .compareTo(MAX_ARCHIVE_SPAN) > 0)
            {
                throw new AdminArgs.UsageException("With --archive, a span"
                        + " is at most 31 days");
            }
            return new Request(from, to, archive,
                    () -> wanted(arguments.input(() -> System.in)));
        }

        /**
         * Reads the key and the IDs from standard input.
         *
         * @param in standard input, or what is given in its place
         * @return them
         * @throws IOException if it can't be read
         * @throws AdminArgs.UsageException if no key or no ID is given
         */
        static Wanted wanted(InputStream in) throws IOException
        {
            byte[] input = FailureCommands.input(in, MAX_INPUT,
                    "key and IDs");
            String text = new String(input, StandardCharsets.US_ASCII);
            Arrays.fill(input, (byte) 0);
            int end = text.indexOf(PEM_END);
            if (end < 0)
            {
                throw new AdminArgs.UsageException("Give a PEM public key"
                        + " on standard input, then the IDs");
            }
            end += PEM_END.length();
            Set<String> items = new TreeSet<>();
            Set<String> records = new TreeSet<>();
            for (String line : text.substring(end).split("\\R"))
            {
                String id = line.strip();
                if (id.isEmpty() || id.startsWith("#"))
                {
                    continue;
                }
                if (UUID_FORM.matcher(id).matches())
                {
                    items.add(id.toLowerCase(Locale.ROOT));
                }
                else if (RECORD_FORM.matcher(id).matches())
                {
                    records.add(id);
                }
                else
                {
                    throw new AdminArgs.UsageException("Each line after"
                            + " the key is an item ID or a record ID");
                }
            }
            if (items.isEmpty() && records.isEmpty())
            {
                throw new AdminArgs.UsageException("Give at least one item"
                        + " or record ID after the key");
            }
            return new Wanted(text.substring(0, end)
                    .getBytes(StandardCharsets.US_ASCII), items, records);
        }

        @Override
        public Result run(Request request, AuditTarget context,
                Invocation invocation) throws Exception
        {
            Wanted wanted = request.wanted().get();
            ExportSealer sealer = new ExportSealer(wanted.publicKey());
            AuditRecord audit = invocation.audit();
            audit.add(Attr.RECIPIENT_KEY, sealer.fingerprint());
            AuditArchive archive = null;
            if (request.archive())
            {
                archive = context.archive().orElseThrow(() ->
                        new AdminArgs.UsageException("No audit archive is"
                                + " set (sdh.telemetry.journal.archive)"));
            }
            Parts parts = new Parts(sealer, invocation.sink());
            Set<String> seen = new HashSet<>();
            long inJournal = context.trail().find(request.from(),
                    request.to(), wanted.items(), wanted.records(),
                    event ->
                    {
                        seen.add(event.chainId() + ":" + event.seq());
                        parts.add(line(event.chainId(), event.seq(),
                                event.at(), event.name(), event.severity(),
                                event.attributes(), event.hash()));
                    });
            long inArchive = 0;
            if (archive != null)
            {
                inArchive = archive.scan(request.from(), request.to(),
                        entry -> matches(entry.attributes(), wanted)
                                && !seen.contains(entry.chainId() + ":"
                                        + entry.seq()),
                        (chain, entry) -> parts.add(line(entry.chainId(),
                                entry.seq(), entry.at(), entry.name(),
                                entry.severity(), entry.attributes(),
                                entry.hash())));
            }
            parts.finish();
            audit.add(Attr.COUNT, inJournal + inArchive);
            return new Result(inJournal, inArchive, parts.count);
        }

        @Override
        public void print(Result result, PrintStream out)
        {
            out.println("events found " + (result.journal()
                    + result.archive()) + " (journal " + result.journal()
                    + ", archive only " + result.archive() + "), in "
                    + result.parts() + " sealed parts");
        }

        /**
         * Whether an entry names one of the IDs.
         *
         * @param attributes its attributes
         * @param wanted     the IDs
         * @return whether it does
         */
        private static boolean matches(Map<String, String> attributes,
                Wanted wanted)
        {
            String item = attributes.get(Attr.ITEM_ID.key());
            String record = attributes.get(Attr.RECORD_ID.key());
            return item != null && wanted.items().contains(item)
                    || record != null && wanted.records().contains(record);
        }

        /**
         * One event, as audit-export prints it.
         *
         * @param chain      its chain
         * @param seq        its place in it
         * @param at         when
         * @param name       the event
         * @param severity   its severity
         * @param attributes its attributes
         * @param hash       the entry's hash
         * @return the line's fields
         */
        private static Map<String, Object> line(UUID chain, long seq,
                Instant at, String name, String severity,
                Map<String, String> attributes, byte[] hash)
        {
            Map<String, Object> line = new LinkedHashMap<>();
            line.put("chain", chain.toString());
            line.put("seq", seq);
            line.put("at", at.toString());
            line.put("event", name);
            line.put("severity", severity);
            line.put("attributes", attributes);
            line.put("hash", HexFormat.of().formatHex(hash));
            return line;
        }

        /** Seals what is found in parts, as patients does. */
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
             * Adds a line, sealing the part once it is full.
             *
             * @param line the line's fields
             */
            void add(Map<String, Object> line)
            {
                byte[] bytes = (JSONObjectUtils.toJSONString(line) + "\n")
                        .getBytes(StandardCharsets.UTF_8);
                part.writeBytes(bytes);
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

    /** {@code audit-prune}. */
    static final class Prune implements CliOperation<AuditTarget,
            Prune.Request, Prune.Result>, Answering<Prune.Result>
    {

        /**
         * What is asked.
         *
         * @param before the time the chains pruned were last written before
         */
        record Request(Instant before)
        {
        }

        /**
         * What was done.
         *
         * @param before the time asked for
         * @param pruned the chains and entries deleted
         */
        record Result(Instant before, AuditTrail.Pruned pruned)
        {
        }

        /** Creates the command. */
        Prune()
        {
        }

        @Override
        public String name()
        {
            return "audit-prune";
        }

        @Override
        public String usage()
        {
            return """
                    audit-prune --before <date|instant>
                        Deletes the audit journal's chains last written
                        before the time, whole, with their entries and
                        seals: for the retention the operator has chosen
                        for audit logs. With an audit archive set, refused
                        while any of them isn't wholly copied there, and
                        noted there first; the archive keeps them for its
                        own retention. What is left still verifies.""";
        }

        @Override
        public Set<String> options()
        {
            return Set.of("before");
        }

        @Override
        public Set<String> flags()
        {
            return Set.of();
        }

        @Override
        public Permission permission()
        {
            return Permission.AUDIT_ADMIN;
        }

        @Override
        public Kind kind()
        {
            return Kind.LONG;
        }

        /**
         * A second person approves (CONTROL-API-DESIGN.md §6).
         *
         * @param request the request
         * @return four eyes
         */
        @Override
        public Approval approval(Request request)
        {
            return Approval.FOUR_EYES;
        }

        @Override
        public Request bind(AdminArgs arguments, AuditTarget context)
        {
            return new Request(time("before", arguments.required("before")));
        }

        @Override
        public Result run(Request request, AuditTarget context,
                Invocation invocation) throws Exception
        {
            Instant before = request.before();
            if (before.isAfter(Instant.now().minus(STALE)))
            {
                throw new AdminArgs.UsageException("--before must be at least"
                        + " " + STALE.toMinutes() + " minutes ago, so no"
                        + " chain still being written is pruned");
            }
            AuditTrail.Pruned pruned = context.trailToChange().prune(before,
                    context.archive().orElse(null), Instant.now());
            invocation.audit().add(Attr.COUNT, pruned.entries());
            return new Result(before, pruned);
        }

        @Override
        public Map<String, Object> answer(Result result)
        {
            return Answers.object("before", result.before(), "chains",
                    result.pruned().chains(), "entries",
                    result.pruned().entries());
        }

        @Override
        public void print(Result result, PrintStream out)
        {
            out.println("Pruned " + result.pruned().chains() + " chains, "
                    + result.pruned().entries()
                    + " entries, last written before " + result.before());
        }
    }
}
