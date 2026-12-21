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
import com.sdh.healthcare.connector.core.split.SplitConfig;
import com.sdh.healthcare.connector.core.split.builtin.CsvSplitter;
import com.sdh.healthcare.connector.core.storage.PatientIdentifiers.Identifier;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.text.ParseException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;

/**
 * Reads whom a record is about, for the access log's subject register
 * (ACCESS-LOG.md §5, AL1): the people a record names as its patient, their
 * identifiers, name and birth date where the form has them, and the types
 * of information it holds. The split stage reads it from the record as
 * split; the transform stage from its FHIR output.
 * <p>
 * Where each form names its subject:
 * <ul>
 * <li><b>C-CDA</b> ({@code ccda}, as XML): each
 * {@code recordTarget/patientRole/id}, its root and extension; the first
 * {@code patient/name} and {@code patient/birthTime}. Types: the document's
 * {@code code} and each section's {@code code}. Ids elsewhere in the
 * header, such as a guardian's or a provider's, are not the subject's.</li>
 * <li><b>FHIR</b> ({@code fhir}, as JSON): every {@code Patient} at any
 * depth, its {@code identifier}s, first {@code name} and
 * {@code birthDate}. Types: the resource types it holds.</li>
 * <li><b>CSV</b> ({@code csv}, a row as split, with the header in front
 * when {@code csv.header} is on): the columns the stage is told hold a
 * patient's identifiers ({@code sdh.stage.subject-columns}), each given by
 * its place from 0, or by its header name, with an optional
 * {@code =system}. Type: the one the stage is told
 * ({@code sdh.stage.subject-category}).</li>
 * <li><b>X12</b> ({@code x12}, a transaction set as split, in its
 * envelope): each {@code NM1} for a subscriber ({@code IL}) or a patient
 * ({@code QC}), its {@code NM109} under the qualifier in {@code NM108},
 * its name, and the date in the {@code DMG} that follows it. Type: the
 * transaction set, such as {@code 837}.</li>
 * </ul>
 * A record may name several people: an X12 claim's subscriber and a
 * dependant, or several claims. Other formats have no reader yet.
 * <p>
 * Reading never fails a record, as {@link DocumentIdentity} doesn't: a
 * record that can't be read, damaged, of another shape or naming no one,
 * gives a subject that is {@link Subject#resolved() unresolved}.
 * <p>
 * Each identifier's keys ({@link #keys(Subject)}) are HMACs with the
 * pipeline's ID key under a label of its own (DESIGN.md §7.3), one for the
 * system and value and one for the value alone, so a patient can be found
 * by an identifier given without its system, or one whose system each
 * form writes differently.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class SubjectReader
{

    /** The label of the keys' MAC. */
    static final String LABEL = "access-subject";

    /** The longest identifier, name or date kept; a longer one is left out. */
    static final int MAX_CHARACTERS = 1024;

    /** The most people kept for one record. */
    static final int MAX_PEOPLE = 64;

    /** The most identifiers kept for one person. */
    static final int MAX_IDENTIFIERS = 32;

    /** The most types of information kept for one record. */
    static final int MAX_CATEGORIES = 64;

    /** The type given to CSV rows when the stage is told none. */
    static final String CSV_CATEGORY = "csv";

    /** The system of an X12 identifier, before its {@code NM108}. */
    static final String X12_SYSTEM = "urn:x12:nm108:";

    /** LOINC's OID, the code system of C-CDA document and section types. */
    private static final String LOINC_OID = "2.16.840.1.113883.6.1";

    /** LOINC's URI, as FHIR names it. */
    private static final String LOINC = "http://loinc.org";

    /** Separates the system and the value in a key's input. */
    private static final char SEPARATOR = '\u0000';

    /** The C-CDA document element. */
    private static final String DOCUMENT = "ClinicalDocument";

    /** Reads C-CDA safely: no DTDs, no external entities. */
    private static final XMLInputFactory FACTORY = factory();

    /** The ID key, which the keys are made with. */
    private final RecordIds ids;

    /** The CSV field separator. */
    private final byte delimiter;

    /** Whether a CSV row has the header in front of it. */
    private final boolean header;

    /** The CSV columns holding identifiers; empty if none. */
    private final List<Column> columns;

    /** The type given to CSV rows. */
    private final String csvCategory;

    /**
     * A person a record names.
     *
     * @param identifiers their identifiers, in the order found
     * @param name        their name as the form writes it; null if none
     * @param birthDate   their birth date as the form writes it; null if
     *                    none
     */
    public record Person(List<Identifier> identifiers, String name,
            String birthDate)
    {

        /**
         * Keeps the identifiers unchangeable.
         *
         * @param identifiers their identifiers
         * @param name        their name; null if none
         * @param birthDate   their birth date; null if none
         */
        public Person
        {
            identifiers = List.copyOf(identifiers);
        }
    }

    /**
     * Whom a record is about.
     *
     * @param people     the people it names; empty if none can be read
     * @param categories the types of information it holds, such as
     *                   {@code http://loinc.org|34133-9} or
     *                   {@code fhir:Observation}; empty if none
     */
    public record Subject(List<Person> people, List<String> categories)
    {

        /** A subject that couldn't be read. */
        public static final Subject UNRESOLVED =
                new Subject(List.of(), List.of());

        /**
         * Keeps the lists unchangeable, each person once.
         *
         * @param people     the people it names
         * @param categories the types of information it holds
         */
        public Subject
        {
            people = people.stream().distinct().toList();
            categories = List.copyOf(categories);
        }

        /**
         * Whether anyone with an identifier was found: an unresolved
         * subject gives a register row with no key.
         *
         * @return true if some person has an identifier
         */
        public boolean resolved()
        {
            return people.stream()
                    .anyMatch(person -> !person.identifiers().isEmpty());
        }
    }

    /**
     * A CSV column holding a patient's identifier.
     *
     * @param place  its place, from 0; -1 if given by name
     * @param name   its header name; null if given by place
     * @param system the system of its identifiers; empty if none
     */
    record Column(int place, String name, String system)
    {

        /**
         * Reads a column as the setting writes it: {@code 3},
         * {@code mrn} or either followed by {@code =system}.
         *
         * @param text the setting's entry
         * @return the column
         * @throws IllegalArgumentException if it is blank or a negative
         *                                  place
         */
        static Column parse(String text)
        {
            int equals = text.indexOf('=');
            String column = (equals < 0 ? text : text.substring(0, equals))
                    .strip();
            String system = equals < 0 ? ""
                    : text.substring(equals + 1).strip();
            if (column.isEmpty())
            {
                throw new IllegalArgumentException(
                        "sdh.stage.subject-columns has a blank column");
            }
            if (column.chars().allMatch(Character::isDigit))
            {
                return new Column(Integer.parseInt(column), null, system);
            }
            if (column.startsWith("-"))
            {
                throw new IllegalArgumentException(
                        "sdh.stage.subject-columns must not be negative");
            }
            return new Column(-1, column, system);
        }
    }

    /**
     * Creates the reader.
     *
     * @param ids         the pipeline's ID key
     * @param split       the split settings, for {@code csv.delimiter} and
     *                    {@code csv.header}
     * @param columns     the CSV columns holding identifiers, as
     *                    {@code sdh.stage.subject-columns} lists them;
     *                    empty if rows have none
     * @param csvCategory the type given to CSV rows; null or blank for
     *                    {@value #CSV_CATEGORY}
     * @throws IllegalArgumentException if a column is blank or negative,
     *                                  one is named without
     *                                  {@code csv.header}, or the
     *                                  delimiter is invalid
     */
    public SubjectReader(RecordIds ids, SplitConfig split,
            List<String> columns, String csvCategory)
    {
        this.ids = ids;
        this.delimiter = (byte) CsvSplitter.delimiter(split);
        this.header = split.booleanOption("csv.header", false);
        this.columns = columns.stream().map(Column::parse).toList();
        if (!header && this.columns.stream()
                .anyMatch(column -> column.name() != null))
        {
            throw new IllegalArgumentException("sdh.stage.subject-columns"
                    + " names a column, which needs csv.header=true");
        }
        this.csvCategory = csvCategory == null || csvCategory.isBlank()
                ? CSV_CATEGORY : csvCategory.strip();
    }

    /**
     * Reads whom a record is about.
     *
     * @param format the record's format, such as {@code ccda}; the
     *               transform stage gives {@code fhir} for its output
     * @param bytes  the record, as split, or as FHIR JSON
     * @return the subject; {@link Subject#UNRESOLVED} if none can be read
     */
    public Subject read(String format, byte[] bytes)
    {
        if (format == null || bytes == null || bytes.length == 0)
        {
            return Subject.UNRESOLVED;
        }
        try
        {
            return switch (format)
            {
                case "ccda" -> fromCcda(bytes);
                case "fhir" -> fromFhir(bytes);
                case "csv" -> fromCsv(bytes);
                case "x12" -> fromX12(bytes);
                default -> Subject.UNRESOLVED;
            };
        }
        catch (RuntimeException | ParseException | XMLStreamException damaged)
        {
            // Damaged or of another shape: unresolved, never a failure.
            return Subject.UNRESOLVED;
        }
    }

    /**
     * The keys a subject is found by: for each identifier, an HMAC of its
     * system and value, and one of its value alone.
     *
     * @param subject the subject
     * @return its keys, each once, in the order made; empty if it is
     *         unresolved
     */
    public Set<String> keys(Subject subject)
    {
        Set<String> keys = new LinkedHashSet<>();
        for (Person person : subject.people())
        {
            for (Identifier identifier : person.identifiers())
            {
                keys.add(key(identifier.system(), identifier.value()));
                keys.add(key("", identifier.value()));
            }
        }
        return keys;
    }

    /**
     * The key of an identifier, as {@link #keys(Subject)} makes it, for
     * looking up a patient an operator names.
     *
     * @param identifier the identifier; an empty system for its value
     *                   alone
     * @return its key
     */
    public String key(Identifier identifier)
    {
        return key(identifier.system(), identifier.value());
    }

    /**
     * An identifier's key.
     *
     * @param system its system; empty for none
     * @param value  its value
     * @return the HMAC, in base32
     */
    private String key(String system, String value)
    {
        return RecordIds.encode(ids.newLabelledMac(LABEL).doFinal(
                (system + SEPARATOR + value)
                        .getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * Whom a C-CDA document is about, from its XML.
     *
     * @param bytes the XML
     * @return the subject
     * @throws XMLStreamException if the XML can't be read
     */
    private static Subject fromCcda(byte[] bytes) throws XMLStreamException
    {
        XMLStreamReader reader = FACTORY.createXMLStreamReader(
                new ByteArrayInputStream(bytes));
        try
        {
            // The names of the elements the reader is inside, outermost
            // first.
            Deque<String> path = new ArrayDeque<>();
            List<Person> people = new ArrayList<>();
            Set<String> categories = new LinkedHashSet<>();
            // The person of the recordTarget being read; null outside one.
            List<Identifier> identifiers = null;
            String name = null;
            String birth = null;
            // The name being read: its given names, then its family name.
            StringBuilder given = null;
            StringBuilder family = null;
            // Which part of the name the text read belongs to.
            StringBuilder part = null;
            while (reader.hasNext())
            {
                int event = reader.next();
                if (event == XMLStreamConstants.CHARACTERS
                        || event == XMLStreamConstants.CDATA)
                {
                    if (part != null)
                    {
                        part.append(reader.getText());
                    }
                    continue;
                }
                if (event == XMLStreamConstants.END_ELEMENT)
                {
                    String ended = path.removeLast();
                    if (part != null && (ended.equals("given")
                            || ended.equals("family")))
                    {
                        part.append(' ');
                        part = null;
                    }
                    else if (ended.equals("name") && given != null
                            && path.size() == 4)
                    {
                        name = name != null ? name
                                : text((given + " " + family)
                                        .replaceAll("\\s+", " "));
                        given = null;
                        family = null;
                    }
                    else if (ended.equals("recordTarget")
                            && path.size() == 1 && identifiers != null)
                    {
                        if (people.size() < MAX_PEOPLE)
                        {
                            people.add(new Person(identifiers, name, birth));
                        }
                        identifiers = null;
                    }
                    continue;
                }
                if (event != XMLStreamConstants.START_ELEMENT)
                {
                    continue;
                }
                String element = reader.getLocalName();
                path.addLast(element);
                int depth = path.size();
                if (depth == 1 && !DOCUMENT.equals(element))
                {
                    return Subject.UNRESOLVED;
                }
                if (depth == 2 && element.equals("code")
                        || element.equals("code") && depth > 2
                        && "section".equals(parent(path)))
                {
                    add(categories, code(reader));
                    continue;
                }
                if (depth == 2 && element.equals("recordTarget"))
                {
                    identifiers = new ArrayList<>();
                    name = null;
                    birth = null;
                    continue;
                }
                if (identifiers == null || depth < 4
                        || !inPatientRole(path))
                {
                    continue;
                }
                if (depth == 4 && element.equals("id"))
                {
                    Identifier found = ccdaId(
                            reader.getAttributeValue(null, "root"),
                            reader.getAttributeValue(null, "extension"));
                    if (found != null
                            && identifiers.size() < MAX_IDENTIFIERS)
                    {
                        identifiers.add(found);
                    }
                }
                else if (depth == 5 && "patient".equals(parent(path)))
                {
                    if (element.equals("name") && name == null)
                    {
                        given = new StringBuilder();
                        family = new StringBuilder();
                    }
                    else if (element.equals("birthTime") && birth == null)
                    {
                        birth = text(reader.getAttributeValue(null,
                                "value"));
                    }
                }
                else if (depth == 6 && given != null
                        && "name".equals(parent(path)))
                {
                    part = element.equals("given") ? given
                            : element.equals("family") ? family : null;
                }
            }
            return new Subject(people, cap(categories));
        }
        finally
        {
            reader.close();
        }
    }

    /**
     * Whether the path is inside the document's
     * {@code recordTarget/patientRole}.
     *
     * @param path the elements, outermost first
     * @return true if it is
     */
    private static boolean inPatientRole(Deque<String> path)
    {
        Iterator<String> names = path.iterator();
        names.next();
        return "recordTarget".equals(names.next())
                && "patientRole".equals(names.next());
    }

    /**
     * The element containing the one just started.
     *
     * @param path the elements, outermost first
     * @return the containing element's name; null at the top
     */
    private static String parent(Deque<String> path)
    {
        Iterator<String> names = path.descendingIterator();
        names.next();
        return names.hasNext() ? names.next() : null;
    }

    /**
     * A C-CDA code's type, from the element's attributes.
     *
     * @param reader the reader, at the code's start
     * @return its system and code, such as
     *         {@code http://loinc.org|34133-9}; null if it has no code
     */
    private static String code(XMLStreamReader reader)
    {
        String code = text(reader.getAttributeValue(null, "code"));
        if (code == null)
        {
            return null;
        }
        String system = reader.getAttributeValue(null, "codeSystem");
        return system(system == null ? "" : system.strip()) + "|" + code;
    }

    /**
     * A C-CDA instance identifier as a patient identifier: the extension
     * under the root, or the root alone when there is no extension.
     *
     * @param root      the root, an OID or UUID; may be null
     * @param extension the extension; may be null
     * @return the identifier; null if it has neither
     */
    private static Identifier ccdaId(String root, String extension)
    {
        String value = text(extension);
        String system = text(root);
        if (value == null)
        {
            return system == null ? null : new Identifier("", system);
        }
        return new Identifier(system == null ? "" : system(system), value);
    }

    /**
     * The URI of a C-CDA root or code system: LOINC's own URI, an OID as
     * {@code urn:oid:}, a UUID as {@code urn:uuid:}, anything else as it
     * is.
     *
     * @param root the root
     * @return its URI
     */
    private static String system(String root)
    {
        if (root.equals(LOINC_OID))
        {
            return LOINC;
        }
        if (root.matches("[0-2](\\.(0|[1-9][0-9]*))+"))
        {
            return "urn:oid:" + root;
        }
        if (root.matches("[0-9A-Fa-f]{8}(-[0-9A-Fa-f]{4}){3}-[0-9A-Fa-f]{12}"))
        {
            return "urn:uuid:" + root.toLowerCase(Locale.ROOT);
        }
        return root;
    }

    /**
     * Whom a FHIR resource is about: every Patient in it.
     *
     * @param bytes the JSON
     * @return the subject
     * @throws ParseException if it isn't JSON
     */
    private static Subject fromFhir(byte[] bytes) throws ParseException
    {
        Map<String, Object> root = JSONObjectUtils.parse(
                new String(bytes, StandardCharsets.UTF_8), -1);
        List<Person> people = new ArrayList<>();
        Set<String> categories = new LinkedHashSet<>();
        Deque<Object> pending = new ArrayDeque<>();
        pending.push(root);
        while (!pending.isEmpty())
        {
            Object next = pending.pop();
            if (next instanceof Map<?, ?> object)
            {
                if (object.get("resourceType") instanceof String type)
                {
                    if (!type.equals("Bundle"))
                    {
                        add(categories, "fhir:" + type);
                    }
                    if (type.equals("Patient") && people.size() < MAX_PEOPLE)
                    {
                        people.add(patient(object));
                    }
                }
                object.values().forEach(pending::push);
            }
            else if (next instanceof List<?> list)
            {
                list.forEach(pending::push);
            }
        }
        return new Subject(people, cap(categories));
    }

    /**
     * A FHIR Patient as a person.
     *
     * @param patient the Patient
     * @return its identifiers, first name and birth date
     */
    private static Person patient(Map<?, ?> patient)
    {
        List<Identifier> identifiers = new ArrayList<>();
        if (patient.get("identifier") instanceof List<?> list)
        {
            for (Object each : list)
            {
                if (each instanceof Map<?, ?> identifier
                        && text(identifier.get("value")) instanceof String value
                        && identifiers.size() < MAX_IDENTIFIERS)
                {
                    String system = text(identifier.get("system"));
                    identifiers.add(new Identifier(
                            system == null ? "" : system, value));
                }
            }
        }
        String name = null;
        if (patient.get("name") instanceof List<?> names && !names.isEmpty()
                && names.get(0) instanceof Map<?, ?> first)
        {
            name = text(first.get("text"));
            if (name == null)
            {
                StringBuilder parts = new StringBuilder();
                if (first.get("given") instanceof List<?> given)
                {
                    given.forEach(part -> parts.append(part).append(' '));
                }
                if (first.get("family") instanceof String family)
                {
                    parts.append(family);
                }
                name = text(parts.toString());
            }
        }
        return new Person(identifiers, name,
                text(patient.get("birthDate")));
    }

    /**
     * Whom a CSV row is about: the identifiers in the columns the stage
     * is told of.
     *
     * @param bytes the row as split, with the header in front if
     *              {@code csv.header} is on
     * @return the subject; one person if any column holds a value
     */
    private Subject fromCsv(byte[] bytes)
    {
        int start = Text.bom(bytes, 0);
        List<List<String>> rows = CsvFields.rows(bytes, start, delimiter);
        if (rows.size() != (header ? 2 : 1))
        {
            return Subject.UNRESOLVED;
        }
        List<String> names = header ? rows.get(0) : List.of();
        List<String> fields = rows.get(header ? 1 : 0);
        List<Identifier> identifiers = new ArrayList<>();
        for (Column column : columns)
        {
            int place = column.name() == null ? column.place()
                    : names.indexOf(column.name());
            if (place >= 0 && place < fields.size()
                    && text(fields.get(place)) instanceof String value
                    && identifiers.size() < MAX_IDENTIFIERS)
            {
                identifiers.add(new Identifier(column.system(), value));
            }
        }
        return new Subject(identifiers.isEmpty() ? List.of()
                : List.of(new Person(identifiers, null, null)),
                List.of(csvCategory));
    }

    /**
     * Whom an X12 transaction set is about: each subscriber and patient
     * it names.
     *
     * @param bytes the transaction set in its envelope, starting with
     *              {@code ISA}
     * @return the subject
     */
    private static Subject fromX12(byte[] bytes)
    {
        int start = X12Segments.start(bytes);
        if (start < 0)
        {
            return Subject.UNRESOLVED;
        }
        X12Segments segments = new X12Segments(bytes, start);
        List<Person> people = new ArrayList<>();
        Set<String> categories = new LinkedHashSet<>();
        // The person of the NM1 just read, until the next NM1.
        Identifier identifier = null;
        String name = null;
        String birth = null;
        boolean naming = false;
        for (List<String> segment = segments.next(); segment != null;
                segment = segments.next())
        {
            String id = segment.get(0);
            if (id.equals("ST"))
            {
                add(categories, "x12:" + element(segment, 1));
            }
            else if (id.equals("NM1") || id.equals("SE"))
            {
                if (naming && identifier != null
                        && people.size() < MAX_PEOPLE)
                {
                    people.add(new Person(List.of(identifier), name, birth));
                }
                String entity = element(segment, 1);
                naming = id.equals("NM1")
                        && ("IL".equals(entity) || "QC".equals(entity));
                identifier = null;
                name = null;
                birth = null;
                if (naming)
                {
                    String value = text(element(segment, 9));
                    String qualifier = text(element(segment, 8));
                    identifier = value == null ? null
                            : new Identifier(qualifier == null ? ""
                                    : X12_SYSTEM + qualifier, value);
                    name = text((nonNull(element(segment, 4)) + " "
                            + nonNull(element(segment, 3))).strip());
                }
            }
            else if (id.equals("DMG") && naming && birth == null)
            {
                birth = text(element(segment, 2));
            }
        }
        if (naming && identifier != null && people.size() < MAX_PEOPLE)
        {
            people.add(new Person(List.of(identifier), name, birth));
        }
        return new Subject(people, cap(categories));
    }

    /**
     * One element of a segment.
     *
     * @param segment its ID, then its elements
     * @param place   the element's place, from 1
     * @return the element; null if the segment is shorter
     */
    private static String element(List<String> segment, int place)
    {
        return place < segment.size() ? segment.get(place) : null;
    }

    /**
     * Text, or an empty string for none.
     *
     * @param text the text; may be null
     * @return it, or {@code ""}
     */
    private static String nonNull(String text)
    {
        return text == null ? "" : text;
    }

    /**
     * Adds a type of information, if there is one and room for it.
     *
     * @param categories the types so far
     * @param category   the type; null if none
     */
    private static void add(Set<String> categories, String category)
    {
        if (category != null && categories.size() < MAX_CATEGORIES
                && category.length() <= MAX_CHARACTERS)
        {
            categories.add(category);
        }
    }

    /**
     * The types, as a list.
     *
     * @param categories the types found
     * @return them, in the order found
     */
    private static List<String> cap(Set<String> categories)
    {
        return List.copyOf(categories);
    }

    /**
     * A value as text to keep: stripped, and none if blank or too long.
     *
     * @param value the value; may be null or not a string
     * @return the text; null if there is none to keep
     */
    private static String text(Object value)
    {
        if (!(value instanceof String string))
        {
            return null;
        }
        String stripped = string.strip();
        return stripped.isEmpty() || stripped.length() > MAX_CHARACTERS
                ? null : stripped;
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
     * Reads the fields of CSV rows by RFC 4180, as {@link CsvConverter}
     * does: quotes around a field hold delimiters and line breaks, two
     * quotes stand for one, and a quote that doesn't start a field is
     * ordinary text.
     */
    static final class CsvFields
    {

        /** Not instantiated. */
        private CsvFields()
        {
        }

        /**
         * Reads every row.
         *
         * @param bytes     the text, UTF-8
         * @param start     where the first row starts
         * @param delimiter the field separator
         * @return each row's fields
         * @throws IllegalArgumentException if a quoted field is never
         *                                  closed
         */
        static List<List<String>> rows(byte[] bytes, int start,
                byte delimiter)
        {
            List<List<String>> rows = new ArrayList<>();
            int at = start;
            while (at < bytes.length)
            {
                List<String> fields = new ArrayList<>();
                // Whether the row has ended at a line break.
                boolean ended = false;
                while (!ended)
                {
                    StringBuilder field = new StringBuilder();
                    int from = at;
                    if (at < bytes.length && bytes[at] == '"')
                    {
                        at++;
                        from = at;
                        ByteArrayOutputStream value =
                                new ByteArrayOutputStream();
                        while (true)
                        {
                            if (at >= bytes.length)
                            {
                                throw new IllegalArgumentException(
                                        "Unclosed quote");
                            }
                            if (bytes[at] == '"')
                            {
                                if (at + 1 < bytes.length
                                        && bytes[at + 1] == '"')
                                {
                                    value.write('"');
                                    at += 2;
                                    continue;
                                }
                                at++;
                                break;
                            }
                            value.write(bytes[at++]);
                        }
                        field.append(value.toString(StandardCharsets.UTF_8));
                        from = at;
                    }
                    while (at < bytes.length && bytes[at] != delimiter
                            && bytes[at] != '\n')
                    {
                        at++;
                    }
                    int end = at;
                    if (end > from && bytes[end - 1] == '\r'
                            && (at >= bytes.length || bytes[at] == '\n'))
                    {
                        end--;
                    }
                    field.append(new String(bytes, from, end - from,
                            StandardCharsets.UTF_8));
                    fields.add(field.toString());
                    if (at >= bytes.length || bytes[at] == '\n')
                    {
                        ended = true;
                    }
                    at++;
                }
                rows.add(fields);
            }
            return rows;
        }
    }

    /**
     * Reads the segments of an X12 interchange, with the separators its
     * {@code ISA} declares: the element separator at its fourth byte, the
     * segment terminator after its sixteenth element. Line breaks between
     * segments are ignored.
     */
    static final class X12Segments
    {

        /** The length of an {@code ISA} segment, its terminator excluded. */
        private static final int ISA_LENGTH = 105;

        /** The interchange. */
        private final byte[] bytes;

        /** The element separator. */
        private final byte separator;

        /** The segment terminator. */
        private final byte terminator;

        /** Where the next segment starts. */
        private int at;

        /**
         * Starts reading.
         *
         * @param bytes the interchange
         * @param start where its {@code ISA} starts
         */
        X12Segments(byte[] bytes, int start)
        {
            this.bytes = bytes;
            this.separator = bytes[start + 3];
            this.terminator = bytes[start + ISA_LENGTH];
            this.at = start;
        }

        /**
         * Where an interchange's {@code ISA} starts, after any byte order
         * mark and white space.
         *
         * @param bytes the interchange
         * @return its start; -1 if it doesn't start with a whole
         *         {@code ISA}
         */
        static int start(byte[] bytes)
        {
            int start = Text.bom(bytes, 0);
            while (start < bytes.length && (bytes[start] == ' '
                    || bytes[start] == '\r' || bytes[start] == '\n'
                    || bytes[start] == '\t'))
            {
                start++;
            }
            if (bytes.length <= start + ISA_LENGTH || bytes[start] != 'I'
                    || bytes[start + 1] != 'S' || bytes[start + 2] != 'A')
            {
                return -1;
            }
            return start;
        }

        /**
         * Reads the next segment.
         *
         * @return its ID, then its elements; null when there are no more
         */
        List<String> next()
        {
            while (at < bytes.length && (bytes[at] == '\r'
                    || bytes[at] == '\n'))
            {
                at++;
            }
            if (at >= bytes.length)
            {
                return null;
            }
            int end = at;
            while (end < bytes.length && bytes[end] != terminator)
            {
                end++;
            }
            List<String> elements = new ArrayList<>();
            int from = at;
            for (int place = at; place <= end; place++)
            {
                if (place == end || bytes[place] == separator)
                {
                    elements.add(new String(bytes, from, place - from,
                            StandardCharsets.UTF_8));
                    from = place + 1;
                }
            }
            at = end + 1;
            return elements;
        }
    }
}
