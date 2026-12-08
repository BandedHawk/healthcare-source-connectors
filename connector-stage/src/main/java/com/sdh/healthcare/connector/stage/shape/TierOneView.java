/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.shape;

import com.ctc.wstx.exc.WstxLazyException;
import com.ctc.wstx.stax.WstxInputFactory;
import com.ctc.wstx.stax.WstxOutputFactory;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Set;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLOutputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;
import javax.xml.stream.XMLStreamWriter;

/**
 * A record at tier 1 (DEBUG-ACCESS.md §5, build step DA6): the record
 * itself, its structure as written, with only terminology shown: codes,
 * code systems and units, and what tier 0 shows ({@link Vocabulary}).
 * Every other value, free text and identifiers among them, is written as
 * its tier 0 form ({@link ValueForm}), so a date still shows its precision
 * and a number its digits' count, or, if it is longer than a form is given
 * for, as its length's bucket.
 * <p>
 * The line between terminology and the rest, per format (§12, "the codes
 * tier's line"):
 * <ul>
 * <li><b>XML</b> (C-CDA, and other HL7 v3): the attributes {@code code},
 * {@code codeSystem}, {@code codeSystemName}, {@code codeSystemVersion} and
 * {@code unit} of any element. {@code displayName} and {@code
 * originalText} are free text, and masked. Comments and processing
 * instructions are left out, as they can hold anything.</li>
 * <li><b>JSON</b> (FHIR): the keys {@code system}, {@code code}, {@code
 * version} and {@code unit} anywhere, which are a Coding's, a Quantity's
 * and an Identifier's system; {@code resourceType}; and the code-typed
 * elements that decide a mapping ({@link #FHIR_CODES}). {@code display}
 * and {@code text} are free text, and masked; an Identifier's {@code
 * value} is masked. Numbers are written as their forms, in quotes;
 * {@code true}, {@code false} and {@code null} as written.</li>
 * <li><b>Anything else</b> (delimited, X12, EDIFACT, HL7 v2) has no rule
 * yet, and is refused at tier 1: tier 2 shows it.</li>
 * </ul>
 * A shown value must also look like a code: at most {@value #CODE_LIMIT}
 * characters of letters, digits and the punctuation codes and UCUM units
 * use, with no space; a system at most {@value #SYSTEM_LIMIT}, single
 * spaces allowed ({@code SNOMED CT}). One that doesn't, such as a sentence
 * in a {@code code} attribute, is masked.
 *
 * @param format    {@code xml} or {@code json}; {@code text} if refused
 * @param content   the record at tier 1, UTF-8; empty if refused
 * @param shown     how many values are shown as written
 * @param masked    how many are written as their forms
 * @param restricted whether the record carries a restrictive security label
 *                  (DS4P), which a grant lets be read
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public record TierOneView(String format, byte[] content, long shown,
        long masked, boolean restricted)
{

    /** The longest code or unit shown. */
    static final int CODE_LIMIT = 64;

    /** The longest code system shown: an OID or URI. */
    static final int SYSTEM_LIMIT = 256;

    /** The deepest JSON read. */
    private static final int MAX_DEPTH = 512;

    /** The attributes or keys whose values are codes. */
    private static final Set<String> CODES = Set.of("code", "unit",
            "codeSystemVersion", "version");

    /** The attributes or keys whose values are code systems. */
    private static final Set<String> SYSTEMS = Set.of("codeSystem",
            "codeSystemName", "system");

    /**
     * FHIR's code-typed elements, as JSON keys, that decide a mapping: a
     * resource's status and intent, an address's or name's use, and the
     * like.
     */
    static final Set<String> FHIR_CODES = Set.of("resourceType", "status",
            "intent", "priority", "use", "type", "mode", "kind", "gender",
            "language", "comparator", "criticality", "severity");

    /** The parser factory: no DTD, no external entities, text joined. */
    private static final XMLInputFactory INPUT = input();

    /** The writer factory. */
    private static final XMLOutputFactory OUTPUT = new WstxOutputFactory();

    /**
     * Keeps the content as given: it is handed on, not copied.
     *
     * @param format     the format
     * @param content    the record at tier 1
     * @param shown      the values shown
     * @param masked     the values masked
     * @param restricted whether it carries a restrictive label
     */
    public TierOneView
    {
    }

    /**
     * A record's tier 1 view.
     *
     * @param record the record, which is neither kept nor changed
     * @return its view; {@link #refused()} for a format with no rule
     * @throws IllegalStateException if the record can't be read as its
     *                               format
     */
    public static TierOneView of(byte[] record)
    {
        int first = 0;
        if (record.length >= 3 && (record[0] & 0xFF) == 0xEF
                && (record[1] & 0xFF) == 0xBB && (record[2] & 0xFF) == 0xBF)
        {
            first = 3;
        }
        while (first < record.length && (record[first] == ' '
                || record[first] == '\t' || record[first] == '\r'
                || record[first] == '\n'))
        {
            first++;
        }
        char lead = first < record.length ? (char) record[first] : ' ';
        if (lead == '<')
        {
            return xml(record);
        }
        if (lead == '{' || lead == '[')
        {
            return new Json(new String(record, first, record.length - first,
                    StandardCharsets.UTF_8)).view();
        }
        return new TierOneView("text", new byte[0], 0, 0, false);
    }

    /**
     * Whether the format has no tier 1 rule, so nothing was given.
     *
     * @return true if refused
     */
    public boolean refused()
    {
        return "text".equals(format);
    }

    /**
     * Whether a value is shown at tier 1.
     *
     * @param parent the element or object it belongs to, by name
     * @param name   its attribute's or key's name
     * @param value  the value
     * @return true if it is
     */
    static boolean shown(String parent, String name, String value)
    {
        if (Vocabulary.shown(parent, name, value))
        {
            return true;
        }
        if (CODES.contains(name) || FHIR_CODES.contains(name))
        {
            return codeLike(value, CODE_LIMIT) && value.indexOf(' ') < 0;
        }
        return SYSTEMS.contains(name) && codeLike(value, SYSTEM_LIMIT);
    }

    /**
     * Whether a value looks like a code: short, of letters, digits, single
     * spaces and the punctuation codes, URIs and UCUM units use.
     *
     * @param value the value
     * @param limit its longest
     * @return true if it does
     */
    static boolean codeLike(String value, int limit)
    {
        if (value.isEmpty() || value.length() > limit
                || value.contains("  ") || value.isBlank()
                || !value.strip().equals(value))
        {
            return false;
        }
        for (int position = 0; position < value.length(); position++)
        {
            char each = value.charAt(position);
            if (!(each < 0x80 && (Character.isLetterOrDigit(each)
                    || ":./-_#+*^%[]{}()'=&?~ ".indexOf(each) >= 0)))
            {
                return false;
            }
        }
        return true;
    }

    /**
     * What a masked value is written as: its form, or for a long one its
     * length's bucket in brackets.
     *
     * @param value the value
     * @return its mask
     */
    static String mask(String value)
    {
        ValueForm form = ValueForm.of(value);
        return form.form() != null ? form.form()
                : "[" + form.length() + "]";
    }

    /**
     * An XML record's view.
     *
     * @param record the record
     * @return its view
     * @throws IllegalStateException if it isn't well-formed XML
     */
    private static TierOneView xml(byte[] record)
    {
        ByteArrayOutputStream out = new ByteArrayOutputStream(
                record.length);
        long shown = 0;
        long masked = 0;
        boolean restricted = false;
        Deque<String> names = new ArrayDeque<>();
        XMLStreamReader reader = null;
        XMLStreamWriter writer = null;
        try
        {
            reader = INPUT.createXMLStreamReader(
                    new ByteArrayInputStream(record));
            writer = OUTPUT.createXMLStreamWriter(out, "UTF-8");
            writer.writeStartDocument("UTF-8", "1.0");
            while (reader.hasNext())
            {
                int event = reader.next();
                if (event == XMLStreamConstants.START_ELEMENT)
                {
                    String local = reader.getLocalName();
                    names.push(local);
                    String prefix = reader.getPrefix() == null ? ""
                            : reader.getPrefix();
                    String namespace = reader.getNamespaceURI() == null ? ""
                            : reader.getNamespaceURI();
                    writer.writeStartElement(prefix, local, namespace);
                    for (int index = 0; index < reader.getNamespaceCount();
                            index++)
                    {
                        String declared = reader.getNamespacePrefix(index);
                        String uri = reader.getNamespaceURI(index);
                        if (declared == null || declared.isEmpty())
                        {
                            writer.writeDefaultNamespace(uri);
                        }
                        else
                        {
                            writer.writeNamespace(declared, uri);
                        }
                    }
                    for (int index = 0; index < reader.getAttributeCount();
                            index++)
                    {
                        String attributePrefix =
                                reader.getAttributePrefix(index);
                        String attribute = reader.getAttributeLocalName(
                                index);
                        String name = attributePrefix == null
                                || attributePrefix.isEmpty() ? attribute
                                        : attributePrefix + ":" + attribute;
                        String value = reader.getAttributeValue(index);
                        restricted |= Vocabulary.restricts(local, attribute,
                                value);
                        String written;
                        if (shown(local, name, value))
                        {
                            written = value;
                            shown++;
                        }
                        else
                        {
                            written = mask(value);
                            masked++;
                        }
                        String attributeNamespace =
                                reader.getAttributeNamespace(index);
                        if (attributeNamespace == null
                                || attributeNamespace.isEmpty())
                        {
                            writer.writeAttribute(attribute, written);
                        }
                        else
                        {
                            writer.writeAttribute(attributePrefix,
                                    attributeNamespace, attribute, written);
                        }
                    }
                }
                else if (event == XMLStreamConstants.END_ELEMENT)
                {
                    names.pop();
                    writer.writeEndElement();
                }
                else if (event == XMLStreamConstants.CHARACTERS
                        || event == XMLStreamConstants.CDATA
                        || event == XMLStreamConstants.SPACE)
                {
                    String text = reader.getText();
                    if (text.isBlank())
                    {
                        writer.writeCharacters(text);
                    }
                    else
                    {
                        String core = text.strip();
                        int lead = text.indexOf(core);
                        writer.writeCharacters(text.substring(0, lead)
                                + mask(core) + text.substring(lead
                                        + core.length()));
                        masked++;
                    }
                }
                // Comments, processing instructions and the DTD are left
                // out: they can hold anything.
            }
            writer.writeEndDocument();
            writer.flush();
        }
        catch (XMLStreamException | WstxLazyException unreadable)
        {
            // Woodstox reads text lazily, and reports a fault found then,
            // such as an undeclared entity, unchecked.
            throw new IllegalStateException("The record isn't well-formed"
                    + " XML", unreadable);
        }
        finally
        {
            close(reader, writer);
        }
        return new TierOneView("xml", out.toByteArray(), shown, masked,
                restricted);
    }

    /**
     * Closes a reader and a writer, either of which may be null.
     *
     * @param reader the reader
     * @param writer the writer
     */
    private static void close(XMLStreamReader reader, XMLStreamWriter writer)
    {
        try
        {
            if (writer != null)
            {
                writer.close();
            }
        }
        catch (XMLStreamException ignored)
        {
            // Nothing to keep: the output is in memory.
        }
        try
        {
            if (reader != null)
            {
                reader.close();
            }
        }
        catch (XMLStreamException ignored)
        {
            // Nothing to keep: the input is in memory.
        }
    }

    /**
     * The parser factory, configured as {@link XmlShape}'s but joining
     * text, so a value is masked whole.
     *
     * @return it
     */
    private static XMLInputFactory input()
    {
        XMLInputFactory factory = new WstxInputFactory();
        factory.setProperty(XMLInputFactory.IS_NAMESPACE_AWARE, true);
        factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
        factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES,
                false);
        factory.setProperty(XMLInputFactory.IS_COALESCING, true);
        return factory;
    }

    /**
     * A JSON record, rewritten as it is read.
     */
    private static final class Json
    {

        /** The record. */
        private final String text;

        /** The view, as written. */
        private final StringBuilder out;

        /** Where reading is. */
        private int position;

        /** The values shown. */
        private long shown;

        /** The values masked. */
        private long masked;

        /** Whether a restrictive label was seen. */
        private boolean restricted;

        /**
         * Reads a record.
         *
         * @param text the record, from its first brace or bracket
         */
        Json(String text)
        {
            this.text = text;
            this.out = new StringBuilder(text.length());
        }

        /**
         * The record's view.
         *
         * @return it
         * @throws IllegalStateException if it isn't JSON
         */
        TierOneView view()
        {
            value(null, null, 0);
            space();
            if (position != text.length())
            {
                throw malformed();
            }
            return new TierOneView("json",
                    out.toString().getBytes(StandardCharsets.UTF_8), shown,
                    masked, restricted);
        }

        /**
         * Reads and writes one value.
         *
         * @param parent the key of the object it is in, or its array's
         * @param name   its key; null in an array or at the top
         * @param depth  how deep it is
         */
        private void value(String parent, String name, int depth)
        {
            if (depth > MAX_DEPTH)
            {
                throw malformed();
            }
            space();
            if (position >= text.length())
            {
                throw malformed();
            }
            char lead = text.charAt(position);
            switch (lead)
            {
                case '{' -> object(name == null ? parent : name, depth);
                case '[' -> array(name == null ? parent : name, depth);
                case '"' -> scalar(parent, name, string());
                default ->
                {
                    int start = position;
                    while (position < text.length()
                            && "{}[],: \t\r\n".indexOf(text.charAt(
                                    position)) < 0)
                    {
                        position++;
                    }
                    String literal = text.substring(start, position);
                    if ("true".equals(literal) || "false".equals(literal)
                            || "null".equals(literal))
                    {
                        out.append(literal);
                    }
                    else if (literal.matches(
                            "-?\\d+(\\.\\d+)?([eE][+-]?\\d+)?"))
                    {
                        quoted(mask(literal));
                        masked++;
                    }
                    else
                    {
                        throw malformed();
                    }
                }
            }
        }

        /**
         * Writes a string value, shown or masked.
         *
         * @param parent the object it is in
         * @param name   its key; null in an array
         * @param value  the value
         */
        private void scalar(String parent, String name, String value)
        {
            restricted |= Vocabulary.restricts(parent, name, value);
            if (name != null && shown(parent, name, value))
            {
                quoted(value);
                shown++;
            }
            else
            {
                quoted(mask(value));
                masked++;
            }
        }

        /**
         * Reads and writes an object.
         *
         * @param name  its key, which its members' parent is
         * @param depth how deep it is
         */
        private void object(String name, int depth)
        {
            position++;
            out.append('{');
            space();
            if (peek() == '}')
            {
                position++;
                out.append('}');
                return;
            }
            while (true)
            {
                space();
                String key = string();
                quoted(key);
                space();
                expect(':');
                out.append(':');
                value(name, key, depth + 1);
                space();
                char next = peek();
                position++;
                if (next == '}')
                {
                    out.append('}');
                    return;
                }
                if (next != ',')
                {
                    throw malformed();
                }
                out.append(',');
            }
        }

        /**
         * Reads and writes an array.
         *
         * @param name  its key, which its items' parent is
         * @param depth how deep it is
         */
        private void array(String name, int depth)
        {
            position++;
            out.append('[');
            space();
            if (peek() == ']')
            {
                position++;
                out.append(']');
                return;
            }
            while (true)
            {
                value(name, null, depth + 1);
                space();
                char next = peek();
                position++;
                if (next == ']')
                {
                    out.append(']');
                    return;
                }
                if (next != ',')
                {
                    throw malformed();
                }
                out.append(',');
            }
        }

        /**
         * Reads a string, unescaped.
         *
         * @return it
         */
        private String string()
        {
            expect('"');
            StringBuilder value = new StringBuilder();
            while (position < text.length())
            {
                char each = text.charAt(position++);
                if (each == '"')
                {
                    return value.toString();
                }
                if (each != '\\')
                {
                    value.append(each);
                    continue;
                }
                if (position >= text.length())
                {
                    break;
                }
                char escaped = text.charAt(position++);
                switch (escaped)
                {
                    case 'n' -> value.append('\n');
                    case 't' -> value.append('\t');
                    case 'r' -> value.append('\r');
                    case 'b' -> value.append('\b');
                    case 'f' -> value.append('\f');
                    case 'u' ->
                    {
                        if (position + 4 > text.length())
                        {
                            throw malformed();
                        }
                        try
                        {
                            value.append((char) Integer.parseInt(
                                    text.substring(position, position + 4),
                                    16));
                        }
                        catch (NumberFormatException wrong)
                        {
                            throw malformed();
                        }
                        position += 4;
                    }
                    default -> value.append(escaped);
                }
            }
            throw malformed();
        }

        /**
         * Writes a string, quoted and escaped.
         *
         * @param value the string
         */
        private void quoted(String value)
        {
            out.append('"');
            for (int index = 0; index < value.length(); index++)
            {
                char each = value.charAt(index);
                if (each == '"' || each == '\\')
                {
                    out.append('\\').append(each);
                }
                else if (each < 0x20)
                {
                    out.append(String.format("\\u%04x", (int) each));
                }
                else
                {
                    out.append(each);
                }
            }
            out.append('"');
        }

        /** Passes white space, writing none: the view is compact. */
        private void space()
        {
            while (position < text.length()
                    && " \t\r\n".indexOf(text.charAt(position)) >= 0)
            {
                position++;
            }
        }

        /**
         * The next character, not read.
         *
         * @return it
         * @throws IllegalStateException at the end
         */
        private char peek()
        {
            if (position >= text.length())
            {
                throw malformed();
            }
            return text.charAt(position);
        }

        /**
         * Reads an expected character.
         *
         * @param wanted the character
         * @throws IllegalStateException if it isn't next
         */
        private void expect(char wanted)
        {
            if (peek() != wanted)
            {
                throw malformed();
            }
            position++;
        }

        /**
         * The refusal of a record that isn't JSON, naming no value.
         *
         * @return it
         */
        private IllegalStateException malformed()
        {
            return new IllegalStateException("The record isn't JSON, at"
                    + " character " + position);
        }
    }
}
