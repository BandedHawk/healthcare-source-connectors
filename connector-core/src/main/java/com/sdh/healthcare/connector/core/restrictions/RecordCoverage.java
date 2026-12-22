/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.restrictions;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.sdh.healthcare.connector.core.convert.DocumentIdentity;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.Year;
import java.time.YearMonth;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * What of a gold record a restriction's scope covers (LOCKBOX.md §6.3), as
 * the register's matching writes it to {@code restricted_record}: none of
 * it, all of it, or some of its Bundle's entries.
 * <p>
 * Of the scope's lists, the document's type ({@code codes}), the document
 * itself ({@code documents}, by its identity digests) and the
 * organizations whose record it is ({@code sources}) decide whether the
 * record is covered at all; the resource types ({@code classes}), the
 * security labels ({@code labels}) and the period of the data
 * ({@code dataStart}, {@code dataEnd}) decide which entries. Recipients,
 * purposes and actions are the reader's, which {@code QueueReader} decides.
 * Where a record doesn't say what a list asks, a deny covers it and a
 * permit doesn't, so a doubt holds back more, never less.
 * <p>
 * An exception of the opposite kind that names no reader (no recipient or
 * purpose) is taken out of what is covered here; one naming a reader is
 * left to the reader.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class RecordCoverage
{

    /** The {@code resources} value for all of a record. */
    public static final String ALL = "all";

    /** The fields that decide whether a record is covered at all. */
    private static final List<String> DOCUMENT_FIELDS = List.of("codes",
            "documents", "sources");

    /** The fields that decide which entries are covered. */
    private static final List<String> ENTRY_FIELDS = List.of("classes",
            "labels", "dataStart", "dataEnd");

    /** The fields that name a reader. */
    private static final List<String> READER_FIELDS = List.of("recipients",
            "purposes");

    /**
     * Where a resource's time is, in the order looked for: the first one a
     * resource has is its time. A resource with none takes its document's.
     */
    private static final List<String> TIMES = List.of("effectiveDateTime",
            "effectiveInstant", "effectivePeriod", "onsetDateTime",
            "onsetPeriod", "occurrenceDateTime", "occurrencePeriod",
            "performedDateTime", "performedPeriod", "authoredOn",
            "recordedDate", "period", "date", "issued", "recorded",
            "created");

    /** The systems whose identifiers are OIDs or UUIDs, as C-CDA's are. */
    private static final List<String> CCDA_SYSTEMS = List.of("urn:oid:",
            "urn:uuid:");

    /** Reads scopes and records. */
    private static final JsonMapper JSON = JsonMapper.builder().build();

    /** Makes documents' identity digests. */
    private final DocumentIdentity identities;

    /**
     * Resolves scopes against records.
     *
     * @param identities makes documents' identity digests, with the
     *                   pipeline's ID key, as the register keeps them
     */
    public RecordCoverage(DocumentIdentity identities)
    {
        this.identities = identities;
    }

    /**
     * What of a record a restriction covers.
     *
     * @param all     whether all of it
     * @param entries the entries covered, each its {@code fullUrl} or
     *                {@code Type/id}, if not all
     */
    public record Coverage(boolean all, Set<String> entries)
    {

        /** None of a record. */
        public static final Coverage NONE = new Coverage(false, Set.of());

        /** All of a record. */
        public static final Coverage WHOLE = new Coverage(true, Set.of());

        /**
         * Copies the entries, sorted.
         *
         * @param all     as in the record, above
         * @param entries as in the record, above
         */
        public Coverage
        {
            entries = all ? Set.of()
                    : Collections.unmodifiableSet(
                            new TreeSet<>(entries));
        }

        /**
         * Whether it covers nothing.
         *
         * @return true if so
         */
        public boolean none()
        {
            return !all && entries.isEmpty();
        }

        /**
         * The {@code resources} column's value: {@value RecordCoverage#ALL},
         * or a JSON array of the entries.
         *
         * @return the value
         * @throws IllegalStateException if it covers nothing
         */
        public String resources()
        {
            if (none())
            {
                throw new IllegalStateException("Nothing is covered");
            }
            if (all)
            {
                return ALL;
            }
            ArrayNode array = JSON.createArrayNode();
            entries.forEach(array::add);
            return array.toString();
        }
    }

    /**
     * What of a record a restriction's scope covers.
     *
     * @param scope   the scope, as the register keeps it
     * @param record  the record, a FHIR Bundle as gold holds it
     * @param digests identity digests of the document it was made from,
     *                known where it was made (the transform stage's
     *                input's); empty for none
     * @return what it covers
     */
    public Coverage of(String scope, byte[] record,
            Collection<String> digests)
    {
        JsonNode provision = read(scope == null ? null
                : scope.getBytes(StandardCharsets.UTF_8));
        if (provision == null)
        {
            // A scope that can't be read covers all (fail closed).
            return Coverage.WHOLE;
        }
        boolean deny = !"permit".equals(provision.path("type").asText());
        Document document = document(read(record), digests);
        if (document == null)
        {
            return deny ? Coverage.WHOLE : Coverage.NONE;
        }
        Coverage covered = covers(provision, deny, document);
        for (JsonNode exception : provision.path("exceptions"))
        {
            if (covered.none())
            {
                break;
            }
            if (namesReader(exception))
            {
                continue;
            }
            covered = without(covered, covers(exception, !deny, document),
                    document);
        }
        return covered;
    }

    /**
     * What a provision covers of a document, before its exceptions.
     *
     * @param provision the provision
     * @param deny      whether it denies, so a doubt covers
     * @param document  the document
     * @return what it covers
     */
    private static Coverage covers(JsonNode provision, boolean deny,
            Document document)
    {
        for (String field : DOCUMENT_FIELDS)
        {
            JsonNode listed = provision.path(field);
            if (!listed.isArray() || listed.isEmpty())
            {
                continue;
            }
            Set<String> known = switch (field)
            {
                case "codes" -> document.types();
                case "documents" -> document.digests();
                default -> document.sources();
            };
            if (known.isEmpty() ? !deny : !any(listed, known))
            {
                return Coverage.NONE;
            }
        }
        boolean byEntry = false;
        for (String field : ENTRY_FIELDS)
        {
            byEntry |= provision.has(field);
        }
        if (!byEntry)
        {
            return Coverage.WHOLE;
        }
        Instant from = instant(provision.path("dataStart"));
        Instant to = instant(provision.path("dataEnd"));
        JsonNode classes = provision.path("classes");
        JsonNode labels = provision.path("labels");
        Set<String> covered = new LinkedHashSet<>();
        boolean unnamed = false;
        for (Entry entry : document.entries())
        {
            if (classes.isArray() && !classes.isEmpty()
                    && !any(classes, Set.of(entry.type())))
            {
                continue;
            }
            if (labels.isArray() && !labels.isEmpty()
                    && !any(labels, document.labels())
                    && !any(labels, entry.labels()))
            {
                continue;
            }
            if ((from != null || to != null)
                    && !within(entry.time(), from, to, deny))
            {
                continue;
            }
            if (entry.key() == null)
            {
                unnamed = true;
            }
            else
            {
                covered.add(entry.key());
            }
        }
        if (unnamed)
        {
            // An entry no reader could leave out by name: all of it.
            return deny ? Coverage.WHOLE : Coverage.NONE;
        }
        if (covered.isEmpty())
        {
            return Coverage.NONE;
        }
        return covered.size() == document.entries().size()
                ? Coverage.WHOLE : new Coverage(false, covered);
    }

    /**
     * What is covered once an exception's part is taken out.
     *
     * @param covered  what is covered
     * @param excepted what the exception covers
     * @param document the document
     * @return what is left
     */
    private static Coverage without(Coverage covered, Coverage excepted,
            Document document)
    {
        if (excepted.none())
        {
            return covered;
        }
        if (excepted.all())
        {
            return Coverage.NONE;
        }
        Set<String> left = new LinkedHashSet<>();
        if (covered.all())
        {
            for (Entry entry : document.entries())
            {
                left.add(entry.key());
            }
        }
        else
        {
            left.addAll(covered.entries());
        }
        left.removeAll(excepted.entries());
        return left.isEmpty() ? Coverage.NONE : new Coverage(false, left);
    }

    /**
     * Whether a provision names a reader, so the reader, not the matching,
     * applies it.
     *
     * @param provision the provision
     * @return true if it does
     */
    private static boolean namesReader(JsonNode provision)
    {
        for (String field : READER_FIELDS)
        {
            JsonNode listed = provision.path(field);
            if (listed.isArray() && !listed.isEmpty())
            {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a list holds any of some values: of text, or of actors by
     * their identifiers.
     *
     * @param listed the list
     * @param values the values
     * @return true if so
     */
    private static boolean any(JsonNode listed, Set<String> values)
    {
        for (JsonNode each : listed)
        {
            // A source is kept as its type and identifier, the rest as text.
            String text = each.isObject() ? each.path("identifier").asText()
                    : each.asText();
            if (values.contains(text))
            {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a resource's time falls in a period.
     *
     * @param time its time, as {@code [from, to]}; null if it has none
     * @param from the period's start; null for none
     * @param to   its end; null for none
     * @param deny whether a deny asks, so a time not known is within
     * @return true if so
     */
    private static boolean within(Instant[] time, Instant from, Instant to,
            boolean deny)
    {
        if (time == null)
        {
            return deny;
        }
        return (from == null || !time[1].isBefore(from))
                && (to == null || !time[0].isAfter(to));
    }

    /**
     * An instant the register wrote.
     *
     * @param node the value
     * @return it; null if there is none
     */
    private static Instant instant(JsonNode node)
    {
        if (!node.isTextual())
        {
            return null;
        }
        try
        {
            return Instant.parse(node.asText());
        }
        catch (DateTimeParseException unreadable)
        {
            return null;
        }
    }

    /**
     * Reads JSON.
     *
     * @param bytes the JSON
     * @return the object; null if it isn't one
     */
    private static JsonNode read(byte[] bytes)
    {
        if (bytes == null)
        {
            return null;
        }
        try
        {
            JsonNode node = JSON.readTree(bytes);
            return node != null && node.isObject() ? node : null;
        }
        catch (IOException unreadable)
        {
            return null;
        }
    }

    /**
     * What the scope is matched against of a Bundle.
     *
     * @param bundle  the Bundle
     * @param digests identity digests of the document it was made from
     * @return the document; null if it isn't a Bundle with entries
     */
    private Document document(JsonNode bundle, Collection<String> digests)
    {
        if (bundle == null || !"Bundle".equals(bundle.path("resourceType")
                .asText()) || !bundle.path("entry").isArray())
        {
            return null;
        }
        Map<String, JsonNode> byKey = new LinkedHashMap<>();
        JsonNode composition = null;
        for (JsonNode entry : bundle.path("entry"))
        {
            JsonNode resource = entry.path("resource");
            for (String key : keys(entry))
            {
                byKey.putIfAbsent(key, resource);
            }
            if (composition == null && "Composition".equals(
                    resource.path("resourceType").asText()))
            {
                composition = resource;
            }
        }
        Instant[] documentTime = composition == null ? null
                : time(composition.path("date"));
        if (documentTime == null)
        {
            documentTime = time(bundle.path("timestamp"));
        }
        List<Entry> entries = new ArrayList<>();
        for (JsonNode entry : bundle.path("entry"))
        {
            JsonNode resource = entry.path("resource");
            List<String> keys = keys(entry);
            Instant[] time = resourceTime(resource);
            entries.add(new Entry(keys.isEmpty() ? null : keys.getFirst(),
                    resource.path("resourceType").asText(),
                    codings(resource.path("meta").path("security")),
                    time == null ? documentTime : time));
        }
        Set<String> types = composition == null ? Set.of()
                : codings(composition.path("type").path("coding"));
        Set<String> found = new HashSet<>(digests);
        identifier(bundle.path("identifier"), "fhir", found);
        Set<String> sources = new HashSet<>();
        if (composition != null)
        {
            for (JsonNode relation : composition.path("relatesTo"))
            {
                JsonNode target = relation.path("targetIdentifier");
                identifier(target, "fhir", found);
                identifier(target, "ccda", found);
            }
            organization(composition.path("custodian"), byKey, sources);
            for (JsonNode author : composition.path("author"))
            {
                organization(author, byKey, sources);
            }
        }
        return new Document(entries, types, found, sources,
                codings(bundle.path("meta").path("security")));
    }

    /**
     * Adds an identifier's identity digest as a format would give it: for
     * C-CDA, only one whose system is an OID or UUID, whose root it is.
     *
     * @param identifier the identifier
     * @param format     {@code fhir} or {@code ccda}
     * @param found      added to
     */
    private void identifier(JsonNode identifier, String format,
            Set<String> found)
    {
        String system = identifier.path("system").asText("");
        String value = identifier.path("value").asText("");
        if (system.isEmpty() && value.isEmpty())
        {
            return;
        }
        if ("fhir".equals(format))
        {
            identities.digestOf(format, system, value).ifPresent(found::add);
            return;
        }
        for (String prefix : CCDA_SYSTEMS)
        {
            if (system.startsWith(prefix))
            {
                identities.digestOf(format, system.substring(
                        prefix.length()), value).ifPresent(found::add);
            }
        }
    }

    /**
     * Adds the identifiers of the Organization a reference names: its own
     * identifier, or the entry it points to.
     *
     * @param reference the reference
     * @param byKey     the Bundle's resources, by each name of their entry
     * @param sources   added to, each {@code system|value}
     */
    private static void organization(JsonNode reference,
            Map<String, JsonNode> byKey, Set<String> sources)
    {
        JsonNode own = reference.path("identifier");
        if (own.isObject())
        {
            add(own, sources);
        }
        JsonNode target = byKey.get(reference.path("reference").asText(""));
        if (target != null && "Organization".equals(
                target.path("resourceType").asText()))
        {
            for (JsonNode identifier : target.path("identifier"))
            {
                add(identifier, sources);
            }
        }
    }

    /**
     * Adds an identifier as {@code system|value}, if it has both.
     *
     * @param identifier the identifier
     * @param to         added to
     */
    private static void add(JsonNode identifier, Set<String> to)
    {
        String system = identifier.path("system").asText("");
        String value = identifier.path("value").asText("");
        if (!system.isEmpty() && !value.isEmpty())
        {
            to.add(system + "|" + value);
        }
    }

    /**
     * Codings as {@code system|code}.
     *
     * @param codings the codings
     * @return them
     */
    private static Set<String> codings(JsonNode codings)
    {
        Set<String> found = new HashSet<>();
        for (JsonNode coding : codings)
        {
            String system = coding.path("system").asText("");
            String code = coding.path("code").asText("");
            if (!code.isEmpty())
            {
                found.add(system + "|" + code);
            }
        }
        return found;
    }

    /**
     * The names an entry is referred to by, as the reader names them:
     * its {@code fullUrl}, then its resource's {@code Type/id}.
     *
     * @param entry the entry
     * @return the names
     */
    static List<String> keys(JsonNode entry)
    {
        List<String> keys = new ArrayList<>();
        if (entry.path("fullUrl").isTextual())
        {
            keys.add(entry.get("fullUrl").asText());
        }
        JsonNode resource = entry.path("resource");
        if (resource.path("resourceType").isTextual()
                && resource.path("id").isTextual())
        {
            keys.add(resource.get("resourceType").asText() + "/"
                    + resource.get("id").asText());
        }
        return keys;
    }

    /**
     * A resource's own time: the first of {@link #TIMES} it has.
     *
     * @param resource the resource
     * @return its time, as {@code [from, to]}; null if it has none
     */
    private static Instant[] resourceTime(JsonNode resource)
    {
        for (String field : TIMES)
        {
            JsonNode value = resource.path(field);
            if (value.isObject())
            {
                Instant[] start = time(value.path("start"));
                Instant[] end = time(value.path("end"));
                if (start != null || end != null)
                {
                    return new Instant[] {
                        start == null ? Instant.MIN : start[0],
                        end == null ? Instant.MAX : end[1]};
                }
            }
            Instant[] found = time(value);
            if (found != null)
            {
                return found;
            }
        }
        return null;
    }

    /**
     * The span a FHIR date, dateTime or instant stands for: a year, month
     * or day from its start to its end, a time as itself.
     *
     * @param value the value
     * @return the span, as {@code [from, to]}; null if it isn't one
     */
    static Instant[] time(JsonNode value)
    {
        if (!value.isTextual())
        {
            return null;
        }
        String text = value.asText();
        try
        {
            switch (text.length())
            {
                case 4 ->
                {
                    Year year = Year.parse(text);
                    return new Instant[] {
                        year.atDay(1).atStartOfDay(ZoneOffset.UTC)
                                .toInstant(),
                        year.plusYears(1).atDay(1).atStartOfDay(
                                ZoneOffset.UTC).toInstant().minusNanos(1)};
                }
                case 7 ->
                {
                    YearMonth month = YearMonth.parse(text);
                    return new Instant[] {
                        month.atDay(1).atStartOfDay(ZoneOffset.UTC)
                                .toInstant(),
                        month.plusMonths(1).atDay(1).atStartOfDay(
                                ZoneOffset.UTC).toInstant().minusNanos(1)};
                }
                case 10 ->
                {
                    LocalDate day = LocalDate.parse(text);
                    return new Instant[] {
                        day.atStartOfDay(ZoneOffset.UTC).toInstant(),
                        day.plusDays(1).atStartOfDay(ZoneOffset.UTC)
                                .toInstant().minusNanos(1)};
                }
                default ->
                {
                    Instant at = OffsetDateTime.parse(text).toInstant();
                    return new Instant[] {at, at};
                }
            }
        }
        catch (DateTimeParseException unreadable)
        {
            return null;
        }
    }

    /**
     * A Bundle entry, as the scope is matched against it.
     *
     * @param key    its name, as the reader leaves it out by; null if it
     *               has none
     * @param type   its resource's type
     * @param labels its resource's security labels, {@code system|code}
     * @param time   its resource's time, else its document's, as
     *               {@code [from, to]}; null if neither has one
     */
    private record Entry(String key, String type, Set<String> labels,
            Instant[] time)
    {
    }

    /**
     * A Bundle, as the scope is matched against it.
     *
     * @param entries its entries
     * @param types   its Composition's types, {@code system|code}
     * @param digests the identity digests of the document it is, and of
     *                the documents it was made from
     * @param sources the identifiers of the organizations whose record it
     *                is (its Composition's custodian and authors),
     *                {@code system|value}
     * @param labels  the Bundle's own security labels, {@code system|code}
     */
    private record Document(List<Entry> entries, Set<String> types,
            Set<String> digests, Set<String> sources, Set<String> labels)
    {
    }
}
