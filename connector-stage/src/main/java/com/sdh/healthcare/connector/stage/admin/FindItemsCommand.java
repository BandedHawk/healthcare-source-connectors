/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.admin;

import com.nimbusds.jose.util.JSONObjectUtils;
import com.sdh.healthcare.connector.core.storage.PatientIdentifiers;
import com.sdh.healthcare.connector.core.telemetry.Attr;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.text.ParseException;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * {@code find-items}: finds the items behind a fault reported in a
 * reader's terms (DEBUG-ACCESS.md §4, build step DA3), so that their tier
 * 0 views can be had, or a debug case opened for them. Two ways in:
 * <ul>
 * <li><b>A patient with data missing:</b> the patient's identifiers, on
 *     standard input after the key as {@code patients} takes them; their
 *     records are found through the patient index over any span, or
 *     without it by reading a span of at most 31 days.
 * <li><b>A FHIR resource</b> in the wrong place, or one too many: its
 *     type and ID ({@code --resource Type/id}); the stage's FHIR records
 *     in a span of at most 31 days are read for it. A reader of the FHIR
 *     server can usually find the item without this: the stage's
 *     Provenance for the resource names it (TRANSFORM-PROVENANCE.md
 *     §2.5).
 * </ul>
 * What it gives is the records found, each by item, record number and
 * record ID, sealed to the caller's key: which items name a patient is
 * PHI. It needs {@code data.shape}, as tier 0 does, and is audited with
 * the number of records read and found; every record read is audited.
 *
 * @param <C> what the command reads from
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class FindItemsCommand<C extends PatientAdmin>
        implements CliOperation<C, FindItemsCommand.Request,
                FindItemsCommand.Result>
{

    /** The most records one run lists. */
    public static final int MAX_FOUND = 10_000;

    /** What a resource is given as: its type, a slash, and its ID. */
    private static final Pattern RESOURCE = Pattern.compile(
            "[A-Z][A-Za-z]{1,63}/[A-Za-z0-9\\-.]{1,64}");

    /**
     * What is asked.
     *
     * @param from     the span's start; null for the patient index's whole
     *                 span
     * @param to       its end; null likewise
     * @param resource the resource looked for, {@code Type/id}; null to
     *                 look for patients
     * @param lookup   the key to seal to, and the patients' identifiers
     */
    public record Request(Instant from, Instant to, String resource,
            Given<PatientsCommand.Lookup> lookup)
    {
    }

    /**
     * What was found: counts only, the records having gone, sealed, to
     * the sink.
     *
     * @param read        records read
     * @param found       records found
     * @param capped      whether more were found than listed
     * @param indexedFrom from when the patient index the run used holds
     *                    every record; null if it read without one
     */
    public record Result(long read, long found, boolean capped,
            Instant indexedFrom)
    {
    }

    /** Creates the command. */
    public FindItemsCommand()
    {
    }

    @Override
    public String name()
    {
        return "find-items";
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
                find-items [--from <date|instant> --to <date|instant>]
                           [--resource <Type/id>] < key-and-identifiers
                    Finds the records behind a reported fault
                    (DEBUG-ACCESS.md §4): those naming a patient, whose
                    identifiers follow the operator's public key (PEM) on
                    standard input, one a line as system|value or a value;
                    or, with --resource, those holding that FHIR resource.
                    Patients are found through the patient index over any
                    span, or without it over at most 31 days; a resource
                    over at most 31 days. Gives each record's item, seq and
                    ID as JSON, sealed (JWE) to the key, on a line starting
                    "sdh-export: ", at most 10,000. Shows only counts.
                    Every record read is audited.""";
    }

    @Override
    public Set<String> options()
    {
        return Set.of("from", "to", "resource");
    }

    @Override
    public Set<String> flags()
    {
        return Set.of();
    }

    @Override
    public Request bind(AdminArgs arguments, C context)
    {
        String resource = arguments.option("resource").orElse(null);
        if (resource != null && !RESOURCE.matcher(resource).matches())
        {
            throw new AdminArgs.UsageException("--resource is a FHIR"
                    + " resource's type and ID: Type/id");
        }
        return new Request(
                arguments.option("from")
                        .map(text -> AuditCommands.time("from", text))
                        .orElse(null),
                arguments.option("to")
                        .map(text -> AuditCommands.time("to", text))
                        .orElse(null),
                resource,
                () -> PatientsCommand.lookup(arguments.input(
                        context::patientInput)));
    }

    /**
     * Finds the records and seals the list to the sink.
     *
     * @return the counts
     * @throws AdminArgs.UsageException if neither or both of a resource
     *                                  and identifiers are given, or the
     *                                  span is wrong
     */
    @Override
    public Result run(Request request, C context, Invocation invocation)
            throws Exception
    {
        AuditRecord audit = invocation.audit();
        audit.add(Attr.STAGE, context.stage());
        PatientsCommand.Lookup lookup = request.lookup().get();
        ExportSealer sealer = new ExportSealer(lookup.publicKey());
        audit.add(Attr.RECIPIENT_KEY, sealer.fingerprint());
        List<PatientIdentifiers.Identifier> wanted = lookup.wanted();
        if ((request.resource() == null) == wanted.isEmpty())
        {
            throw new AdminArgs.UsageException("Give a patient's"
                    + " identifiers on standard input, or --resource, not"
                    + " both");
        }
        if (request.from() != null || request.to() != null)
        {
            audit.add(Attr.SELECTOR, request.from() + "/" + request.to());
        }
        Found found = new Found(wanted, request.resource());
        long[] held = {0};
        PatientAdmin.Visitor visit = (record, content) ->
        {
            if (record.blocked()
                    || context.lockboxed(record.itemId(), record.seq()))
            {
                // Its source blocked it, or a person's restriction holds it
                // back (LOCKBOX.md §6.4): not read, not listed.
                held[0]++;
                return;
            }
            found.visit(record, content);
        };
        Instant indexedFrom = null;
        Optional<PatientAdmin.Index> index = request.resource() == null
                ? context.patientIndex() : Optional.empty();
        if (index.isPresent())
        {
            if (request.from() != null && request.to() != null
                    && !request.to().isAfter(request.from()))
            {
                throw new AdminArgs.UsageException("--to must be after"
                        + " --from");
            }
            indexedFrom = index.get().indexedFrom();
            audit.add(Attr.OUTCOME, "patient-indexed");
            index.get().records(wanted, request.from(), request.to(),
                    visit);
        }
        else
        {
            if (request.from() == null || request.to() == null)
            {
                throw new AdminArgs.UsageException("--from and --to are"
                        + " required" + (request.resource() == null
                                ? " without the patient index" : ""));
            }
            ShapeCommand.span(request.from(), request.to());
            audit.add(Attr.OUTCOME, request.resource() == null ? "patient"
                    : "resource");
            context.records(request.from(), request.to(), visit);
        }
        audit.add(Attr.COUNT, found.read);
        audit.add(Attr.ROWS, found.found);
        if (held[0] > 0)
        {
            audit.add(Attr.REFUSED_COUNT, held[0]);
        }
        Map<String, Object> document = new LinkedHashMap<>();
        document.put("kind", "found-items");
        document.put("capped", found.found > found.lines.size());
        document.put("records", found.lines);
        byte[] json = JSONObjectUtils.toJSONString(document)
                .getBytes(StandardCharsets.UTF_8);
        try
        {
            // One part, marked as patients marks its parts.
            invocation.sink().sealed(sealer.seal(json, Map.of("sdh_part",
                    1, "sdh_last", true)));
        }
        finally
        {
            Arrays.fill(json, (byte) 0);
        }
        return new Result(found.read, found.found,
                found.found > found.lines.size(), indexedFrom);
    }

    /**
     * Prints the counts.
     *
     * @param result the counts
     * @param out    where to
     */
    @Override
    public void print(Result result, PrintStream out)
    {
        out.println("records read " + result.read() + ", found "
                + result.found() + (result.capped() ? ", the first "
                        + MAX_FOUND + " listed" : ""));
        if (result.indexedFrom() != null)
        {
            out.println("through the patient index, which holds every"
                    + " record from " + result.indexedFrom() + "; run"
                    + " patients-index over any span before it");
        }
    }

    /**
     * Whether a FHIR record holds a resource: itself, or an entry of a
     * Bundle, of the type and with the ID, or a Bundle entry whose
     * {@code fullUrl} is the ID as a UUID URN.
     *
     * @param json     the record, UTF-8
     * @param resource {@code Type/id}
     * @return true if it does
     */
    static boolean holds(byte[] json, String resource)
    {
        int slash = resource.indexOf('/');
        String type = resource.substring(0, slash);
        String id = resource.substring(slash + 1);
        Map<String, Object> root;
        try
        {
            root = JSONObjectUtils.parse(new String(json,
                    StandardCharsets.UTF_8), -1);
        }
        catch (ParseException malformed)
        {
            return false;
        }
        Deque<Object> pending = new ArrayDeque<>();
        pending.push(root);
        while (!pending.isEmpty())
        {
            Object next = pending.pop();
            if (next instanceof Map<?, ?> object)
            {
                if (type.equals(object.get("resourceType"))
                        && id.equals(object.get("id")))
                {
                    return true;
                }
                if (("urn:uuid:" + id).equals(object.get("fullUrl"))
                        && object.get("resource") instanceof Map<?, ?> held
                        && type.equals(held.get("resourceType")))
                {
                    return true;
                }
                object.values().forEach(pending::push);
            }
            else if (next instanceof List<?> list)
            {
                list.forEach(pending::push);
            }
        }
        return false;
    }

    /** The records found, as the visitor meets them. */
    private static final class Found
    {

        /** The patients looked for; empty for a resource. */
        private final List<PatientIdentifiers.Identifier> wanted;

        /** The resource looked for; null for patients. */
        private final String resource;

        /** The records listed. */
        private final List<Map<String, Object>> lines = new ArrayList<>();

        /** Records read. */
        private long read;

        /** Records found, listed or not. */
        private long found;

        /**
         * Starts a search.
         *
         * @param wanted   the patients
         * @param resource the resource
         */
        Found(List<PatientIdentifiers.Identifier> wanted, String resource)
        {
            this.wanted = wanted;
            this.resource = resource;
        }

        /**
         * Reads a record and lists it if it is one looked for.
         *
         * @param record  the record
         * @param content its content
         * @throws Exception if it can't be read
         */
        void visit(PatientAdmin.StoredRecord record,
                PatientAdmin.ContentReader content) throws Exception
        {
            if (!PatientIdentifiers.isFhir(record.contentType()))
            {
                return;
            }
            byte[] bytes = content.read();
            boolean match;
            try
            {
                read++;
                if (resource != null)
                {
                    match = holds(bytes, resource);
                }
                else
                {
                    Set<PatientIdentifiers.Identifier> named;
                    try
                    {
                        named = PatientIdentifiers.in(bytes);
                    }
                    catch (IllegalArgumentException notAnObject)
                    {
                        named = Set.of();
                    }
                    match = named.stream().anyMatch(each -> wanted.stream()
                            .anyMatch(want -> want.matches(each)));
                }
            }
            finally
            {
                Arrays.fill(bytes, (byte) 0);
            }
            if (!match)
            {
                return;
            }
            found++;
            if (lines.size() < MAX_FOUND)
            {
                Map<String, Object> line = new LinkedHashMap<>();
                line.put("item", record.itemId().toString());
                line.put("seq", record.seq());
                line.put("record", record.recordId());
                lines.add(line);
            }
        }
    }
}
