/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.convert;

import com.ctc.wstx.stax.WstxInputFactory;
import com.nimbusds.jose.util.JSONObjectUtils;
import com.sdh.healthcare.connector.core.crypto.RecordIds;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.text.ParseException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;

/**
 * A document's own identity, kept only as a keyed digest (STAGES.md §15.9,
 * 4d): what lets an operator be shown which later document may be the
 * producer's resend of one that failed, when the resend named none, without
 * anything being decrypted or any identifier kept in the clear.
 * <p>
 * The identity is what the document's standard says names it across
 * versions, read from whichever form a stage has it in, so the same
 * document gives the same identity at every stage:
 * <ul>
 * <li><b>C-CDA:</b> {@code ClinicalDocument/setId}, its root and extension,
 * which a replacement keeps (it is the document's {@code relatedDocument
 * typeCode="RPLC"} that changes {@code id}); {@code ClinicalDocument/id} if
 * there is no {@code setId}. Read from the XML ({@code ccda}) or from its
 * JSON ({@code ccda/2}).</li>
 * <li><b>X12:</b> the first claim's {@code CLM01}, the submitter's claim
 * identifier, from the JSON ({@code x12/1}).</li>
 * <li><b>FHIR:</b> a Bundle's {@code identifier}, its system and value.</li>
 * <li><b>CSV:</b> the column the stage is told holds a row's key
 * ({@code sdh.stage.identity-column}), from the JSON ({@code csv-row/2});
 * none if no column is named.</li>
 * </ul>
 * Other formats have none. Reading it never fails a record: a document
 * whose identity can't be read, damaged or absent, has none, and an
 * operator falls back on the pipeline's own name for it.
 * <p>
 * The digest is an HMAC with the pipeline's ID key under a label of its
 * own (DESIGN.md §7.3), as the patient index's keys are, so it is never a
 * record ID or another MAC of that key, and without the key it doesn't say
 * what it was made from.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class DocumentIdentity
{

    /** The label of the digest's key. */
    static final String LABEL = "document-identity";

    /** The longest identity digested; a longer one is no identity. */
    static final int MAX_CHARACTERS = 1024;

    /** Separates the parts of an identity. */
    private static final char SEPARATOR = '\u0000';

    /** The C-CDA document element. */
    private static final String DOCUMENT = "ClinicalDocument";

    /** Reads C-CDA safely: no DTDs, no external entities. */
    private static final XMLInputFactory FACTORY = factory();

    /** The ID key, which the digest is made with. */
    private final RecordIds ids;

    /** The column of a CSV row holding its key, from 0; null if none. */
    private final Integer csvColumn;

    /**
     * Creates the reader.
     *
     * @param ids       the pipeline's ID key
     * @param csvColumn the column of a CSV row holding its key, counted
     *                  from 0; null if rows have none
     * @throws IllegalArgumentException if the column is negative
     */
    public DocumentIdentity(RecordIds ids, Integer csvColumn)
    {
        if (csvColumn != null && csvColumn < 0)
        {
            throw new IllegalArgumentException(
                    "sdh.stage.identity-column must not be negative");
        }
        this.ids = ids;
        this.csvColumn = csvColumn;
    }

    /**
     * The keyed digest of a document's identity.
     *
     * @param format  the record's format, such as {@code ccda}
     * @param mapping the JSON mapping it is in, such as {@code ccda/2};
     *                null if it is as split
     * @param bytes   the record
     * @return the digest; empty if the document has no identity that can
     *         be read
     */
    public Optional<String> digest(String format, String mapping,
            byte[] bytes)
    {
        return identity(format, mapping, bytes, csvColumn)
                .map(identity -> RecordIds.encode(ids.newLabelledMac(LABEL)
                        .doFinal(identity.getBytes(StandardCharsets.UTF_8))));
    }

    /**
     * The keyed digest a document of a format would have, given its
     * identity's two parts as that format's reading gives them: a C-CDA
     * {@code setId}'s root and extension, a FHIR Bundle identifier's system
     * and value. For a restriction naming a specific document by its own
     * identifier (LOCKBOX.md §6.2), so it is matched without being kept.
     *
     * @param format the format, such as {@code ccda} or {@code fhir}
     * @param first  the identity's first part
     * @param second its second part
     * @return the digest; empty if both parts are blank, or the identity is
     *         longer than one is digested
     */
    public Optional<String> digestOf(String format, String first,
            String second)
    {
        String found = parts(first, second);
        if (found == null || found.length() > MAX_CHARACTERS)
        {
            return Optional.empty();
        }
        String identity = format + SEPARATOR + found;
        return Optional.of(RecordIds.encode(ids.newLabelledMac(LABEL)
                .doFinal(identity.getBytes(StandardCharsets.UTF_8))));
    }

    /**
     * A document's own identity, in the clear, for the producer's failure
     * report only (STAGES.md §15.9, 4e), which is sealed to the producer
     * whose document it is: never kept, logged or audited.
     *
     * @param format    the record's format
     * @param mapping   its JSON mapping; null if it is as split
     * @param bytes     the record
     * @param csvColumn the column of a CSV row holding its key; null if
     *                  none
     * @return the identity's parts, such as a C-CDA {@code setId}'s root
     *         and extension; empty if none can be read
     */
    public static Optional<List<String>> parts(String format,
            String mapping, byte[] bytes, Integer csvColumn)
    {
        return identity(format, mapping, bytes, csvColumn)
                .map(identity -> List.of(identity.split(
                        String.valueOf(SEPARATOR), -1)))
                .map(all -> all.subList(1, all.size()));
    }

    /**
     * A document's identity, in the clear, held only in memory.
     *
     * @param format    the record's format
     * @param mapping   its JSON mapping; null if it is as split
     * @param bytes     the record
     * @param csvColumn the column of a CSV row holding its key; null if
     *                  none
     * @return the format and the identity's parts, joined; empty if none
     */
    static Optional<String> identity(String format, String mapping,
            byte[] bytes, Integer csvColumn)
    {
        if (format == null || bytes == null || bytes.length == 0)
        {
            return Optional.empty();
        }
        try
        {
            String found;
            if (mapping == null || mapping.isEmpty()
                    || "none".equals(mapping))
            {
                found = switch (format)
                {
                    case "ccda" -> fromXml(bytes);
                    case "fhir" -> fromBundle(bytes);
                    default -> null;
                };
            }
            else if (mapping.startsWith("ccda/"))
            {
                found = fromCcdaJson(bytes);
            }
            else if (mapping.startsWith("x12/"))
            {
                found = fromX12Json(bytes);
            }
            else if (mapping.startsWith("csv-row/"))
            {
                found = csvColumn == null ? null
                        : fromCsvJson(bytes, csvColumn);
            }
            else
            {
                found = null;
            }
            if (found == null || found.length() > MAX_CHARACTERS)
            {
                return Optional.empty();
            }
            return Optional.of(format + SEPARATOR + found);
        }
        catch (RuntimeException | ParseException | XMLStreamException damaged)
        {
            // Damaged or of another shape: no identity, never a failure.
            return Optional.empty();
        }
    }

    /**
     * A C-CDA document's identity, from its XML: the {@code setId}, or
     * the {@code id}, among the document element's children, read no
     * further than its body.
     *
     * @param bytes the XML
     * @return the identity's parts; null if none
     * @throws XMLStreamException if the XML can't be read that far
     */
    private static String fromXml(byte[] bytes) throws XMLStreamException
    {
        XMLStreamReader reader = FACTORY.createXMLStreamReader(
                new ByteArrayInputStream(bytes));
        try
        {
            int depth = 0;
            String id = null;
            while (reader.hasNext())
            {
                int event = reader.next();
                if (event == XMLStreamConstants.END_ELEMENT)
                {
                    depth--;
                    continue;
                }
                if (event != XMLStreamConstants.START_ELEMENT)
                {
                    continue;
                }
                depth++;
                String name = reader.getLocalName();
                if (depth == 1 && !DOCUMENT.equals(name))
                {
                    return null;
                }
                if (depth != 2)
                {
                    continue;
                }
                if ("component".equals(name))
                {
                    break;
                }
                if ("setId".equals(name) || "id".equals(name) && id == null)
                {
                    String parts = parts(reader.getAttributeValue(null,
                            "root"), reader.getAttributeValue(null,
                                    "extension"));
                    if ("setId".equals(name) && parts != null)
                    {
                        return parts;
                    }
                    id = "id".equals(name) ? parts : id;
                }
            }
            return id;
        }
        finally
        {
            reader.close();
        }
    }

    /**
     * A C-CDA document's identity, from its JSON.
     *
     * @param bytes the JSON
     * @return the identity's parts; null if none
     * @throws ParseException if a member found isn't JSON
     */
    private static String fromCcdaJson(byte[] bytes) throws ParseException
    {
        String parts = idParts(JsonMember.find(bytes, DOCUMENT, "setId"));
        return parts != null ? parts
                : idParts(JsonMember.find(bytes, DOCUMENT, "id"));
    }

    /**
     * An X12 transaction's identity: the first {@code CLM} segment's first
     * element.
     *
     * @param bytes the JSON
     * @return the identity; null if none
     * @throws ParseException if the segments aren't JSON
     */
    private static String fromX12Json(byte[] bytes) throws ParseException
    {
        if (!(JsonMember.find(bytes, "segments") instanceof List<?> all))
        {
            return null;
        }
        for (Object each : all)
        {
            if (each instanceof Map<?, ?> segment
                    && "CLM".equals(segment.get("segment_id"))
                    && segment.get("elements") instanceof List<?> elements
                    && !elements.isEmpty()
                    && elements.get(0) instanceof String first)
            {
                return blank(first) ? null : first.strip();
            }
        }
        return null;
    }

    /**
     * A FHIR Bundle's identity: its {@code identifier}.
     *
     * @param bytes the JSON
     * @return the identity's parts; null if none
     * @throws ParseException if a member found isn't JSON
     */
    private static String fromBundle(byte[] bytes) throws ParseException
    {
        if (!"Bundle".equals(JsonMember.find(bytes, "resourceType")))
        {
            return null;
        }
        if (JsonMember.find(bytes, "identifier") instanceof Map<?, ?> found)
        {
            return parts(text(found.get("system")), text(found.get("value")));
        }
        return null;
    }

    /**
     * A CSV row's identity: the field in its key column.
     *
     * @param bytes  the JSON
     * @param column the column, from 0
     * @return the field; null if there is no such field, or it is blank
     * @throws ParseException if the fields aren't JSON
     */
    private static String fromCsvJson(byte[] bytes, int column)
            throws ParseException
    {
        if (JsonMember.find(bytes, "fields") instanceof List<?> fields
                && column < fields.size()
                && fields.get(column) instanceof String field
                && !blank(field))
        {
            return field.strip();
        }
        return null;
    }

    /**
     * The parts of an instance identifier in the JSON of a C-CDA document:
     * an object, or the first of a list.
     *
     * @param value the member's value; may be null
     * @return its root and extension, joined; null if it has neither
     */
    private static String idParts(Object value)
    {
        Object first = value instanceof List<?> list && !list.isEmpty()
                ? list.get(0) : value;
        return first instanceof Map<?, ?> id
                ? parts(text(id.get("root")), text(id.get("extension")))
                : null;
    }

    /**
     * Two parts of an identity, joined.
     *
     * @param first  the first, such as a root or system; may be null
     * @param second the second, such as an extension or value; may be null
     * @return the two, stripped and joined; null if both are blank
     */
    private static String parts(String first, String second)
    {
        if (blank(first) && blank(second))
        {
            return null;
        }
        return (first == null ? "" : first.strip()) + SEPARATOR
                + (second == null ? "" : second.strip());
    }

    /**
     * A JSON value as text.
     *
     * @param value the value; may be null
     * @return the text; null unless it is a string
     */
    private static String text(Object value)
    {
        return value instanceof String string ? string : null;
    }

    /**
     * Whether text is missing or blank.
     *
     * @param text the text; may be null
     * @return true if it is null or blank
     */
    private static boolean blank(String text)
    {
        return text == null || text.isBlank();
    }

    /**
     * Makes the XML reader, as the C-CDA converter's is made: no DTDs and no
     * external entities.
     *
     * @return the reader's factory
     */
    private static XMLInputFactory factory()
    {
        XMLInputFactory factory = new WstxInputFactory();
        factory.setProperty(XMLInputFactory.IS_NAMESPACE_AWARE, true);
        factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
        factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES,
                false);
        factory.setProperty(XMLInputFactory.IS_COALESCING, false);
        return factory;
    }

    /**
     * Finds one member of a JSON document by its path through objects,
     * scanning past everything else without parsing it, so a large document
     * costs a pass over its bytes and nothing more.
     */
    static final class JsonMember
    {

        /** The JSON. */
        private final byte[] bytes;

        /** Where the scan is. */
        private int at;

        /**
         * Starts a scan.
         *
         * @param bytes the JSON
         */
        private JsonMember(byte[] bytes)
        {
            this.bytes = bytes;
        }

        /**
         * The value at a path of object members from the document's top.
         *
         * @param bytes the JSON
         * @param path  each member's name, outermost first
         * @return the value, parsed: a map, list, string, number, boolean;
         *         null if it isn't there or is JSON null
         * @throws ParseException            if the value found isn't JSON
         * @throws IndexOutOfBoundsException if the JSON ends too soon
         */
        static Object find(byte[] bytes, String... path)
                throws ParseException
        {
            JsonMember scan = new JsonMember(bytes);
            for (String name : path)
            {
                if (!scan.enter(name))
                {
                    return null;
                }
            }
            scan.space();
            int from = scan.at;
            scan.skipValue();
            String value = new String(bytes, from, scan.at - from,
                    StandardCharsets.UTF_8);
            return JSONObjectUtils.parse("{\"v\":" + value + "}").get("v");
        }

        /**
         * Moves into the object here, to the value of one of its members.
         *
         * @param name the member's name
         * @return false if there is no object here, or no such member
         */
        private boolean enter(String name)
        {
            space();
            if (bytes[at] != '{')
            {
                return false;
            }
            at++;
            while (true)
            {
                space();
                if (bytes[at] != '"')
                {
                    return false;
                }
                boolean matches = key(name);
                space();
                if (bytes[at++] != ':')
                {
                    return false;
                }
                if (matches)
                {
                    return true;
                }
                skipValue();
                space();
                if (bytes[at] != ',')
                {
                    return false;
                }
                at++;
            }
        }

        /**
         * Reads a member's name and says whether it is the one wanted.
         * A name with escapes is never the one: none of the names looked
         * for has any.
         *
         * @param name the name wanted
         * @return true if this is it
         */
        private boolean key(String name)
        {
            int from = at + 1;
            boolean escaped = skipString();
            if (escaped)
            {
                return false;
            }
            return name.equals(new String(bytes, from, at - 1 - from,
                    StandardCharsets.UTF_8));
        }

        /**
         * Moves past the string here.
         *
         * @return whether it held an escape
         */
        private boolean skipString()
        {
            boolean escaped = false;
            at++;
            while (bytes[at] != '"')
            {
                if (bytes[at] == '\\')
                {
                    escaped = true;
                    at++;
                }
                at++;
            }
            at++;
            return escaped;
        }

        /** Moves past the value here, whatever it is. */
        private void skipValue()
        {
            space();
            byte first = bytes[at];
            if (first == '"')
            {
                skipString();
                return;
            }
            if (first != '{' && first != '[')
            {
                while (at < bytes.length && bytes[at] != ','
                        && bytes[at] != '}' && bytes[at] != ']'
                        && !whitespace(bytes[at]))
                {
                    at++;
                }
                return;
            }
            int depth = 0;
            do
            {
                byte here = bytes[at];
                if (here == '"')
                {
                    skipString();
                    continue;
                }
                if (here == '{' || here == '[')
                {
                    depth++;
                }
                else if (here == '}' || here == ']')
                {
                    depth--;
                }
                at++;
            }
            while (depth > 0);
        }

        /** Moves past white space. */
        private void space()
        {
            while (whitespace(bytes[at]))
            {
                at++;
            }
        }

        /**
         * Whether a byte is JSON white space.
         *
         * @param value the byte
         * @return true for a space, tab, line feed or carriage return
         */
        private static boolean whitespace(byte value)
        {
            return value == ' ' || value == '\t' || value == '\n'
                    || value == '\r';
        }
    }
}
