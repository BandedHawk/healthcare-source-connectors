/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.shape;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * A record's tier 0 view (DEBUG-ACCESS.md §5.1), built as its record is
 * read: each path in it, how often it occurs, and the forms of the values
 * at it (or the values, where {@link Vocabulary} shows them), each with how
 * often it occurs. Written as JSON by {@link #toJson()}.
 * <p>
 * It is bounded whatever the record: at most {@value #MAX_PATHS} paths, and
 * {@value #MAX_FORMS} forms a path, the rest counted. It holds no value but
 * those {@link Vocabulary} shows, and is handled as PHI all the same.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class ShapeReport
{

    /** The most paths kept; further ones are counted. */
    static final int MAX_PATHS = 5_000;

    /** The most distinct forms kept for one path; further ones counted. */
    static final int MAX_FORMS = 20;

    /** The record's format: {@code xml}, {@code json} or {@code text}. */
    private final String format;

    /** The record's size's bucket, in bytes. */
    private final String size;

    /** The paths, in the order first met. */
    private final Map<String, Path> paths = new LinkedHashMap<>();

    /** Features of the record as a whole, such as a byte order mark. */
    private final Set<String> documentFeatures = new TreeSet<>();

    /** Occurrences of paths not kept, past {@link #MAX_PATHS}. */
    private long pathsNotKept;

    /** Whether a value marks the record restricted. */
    private boolean restricted;

    /** Where the record stopped being readable; null if it was read. */
    private ParseError parseError;

    /**
     * Where a record stopped being readable as its format: a type 1
     * problem's place, with no message, since a parser's can quote the
     * text.
     *
     * @param line   the line, from 1
     * @param column the column, from 1
     * @param error  the parser's exception's class, by simple name
     */
    public record ParseError(long line, long column, String error)
    {
    }

    /**
     * One path: how often it occurs, and its values' forms.
     */
    private static final class Path
    {

        /** How often the path occurs. */
        private long count;

        /** The values' forms (or shown values), with their counts. */
        private final Map<String, Long> forms = new LinkedHashMap<>();

        /** Values whose form wasn't kept, past {@link #MAX_FORMS}. */
        private long formsNotKept;

        /** Creates a path not yet counted. */
        Path()
        {
        }
    }

    /**
     * Starts a report.
     *
     * @param format the record's format
     * @param bytes  the record's size, in bytes
     */
    ShapeReport(String format, long bytes)
    {
        this.format = format;
        this.size = ValueForm.bucket(bytes);
    }

    /**
     * The record's format.
     *
     * @return {@code xml}, {@code json} or {@code text}
     */
    public String format()
    {
        return format;
    }

    /**
     * Whether a value marks the record restricted (DS4P), so its shape
     * needs a debug case (DEBUG-ACCESS.md §5.1).
     *
     * @return true if one does
     */
    public boolean restricted()
    {
        return restricted;
    }

    /**
     * How many distinct paths the report holds.
     *
     * @return the number
     */
    public int pathCount()
    {
        return paths.size();
    }

    /**
     * Where the record stopped being readable.
     *
     * @return the place; null if it was read to its end
     */
    public ParseError parseError()
    {
        return parseError;
    }

    /**
     * Counts an occurrence of a path: an element, an object or an array.
     *
     * @param path the path
     */
    void element(String path)
    {
        Path entry = path(path);
        if (entry != null)
        {
            entry.count++;
        }
    }

    /**
     * Counts a value at a path, by its form, or as written where
     * {@link Vocabulary} shows it; and notes whether it restricts the
     * record.
     *
     * @param path   the path
     * @param parent the element or object it belongs to, by name; null at
     *               the top
     * @param name   its attribute's or key's name; null for an element's
     *               text or an array's item
     * @param value  the value
     * @param extra  features the parser saw, such as {@code cdata}; may be
     *               empty
     */
    void value(String path, String parent, String name, String value,
            Set<String> extra)
    {
        String key = name == null ? "" : name;
        if (Vocabulary.restricts(parent, key, value))
        {
            restricted = true;
        }
        Path entry = path(path);
        if (entry == null)
        {
            return;
        }
        entry.count++;
        String form;
        if (Vocabulary.shown(parent, key, value))
        {
            form = "{\"value\":" + quote(value);
        }
        else
        {
            ValueForm shape = ValueForm.of(value);
            Set<String> features = new TreeSet<>(shape.features());
            features.addAll(extra);
            StringBuilder written = new StringBuilder("{");
            if (shape.form() != null)
            {
                written.append("\"form\":").append(quote(shape.form()))
                        .append(',');
            }
            written.append("\"length\":").append(quote(shape.length()));
            if (!features.isEmpty())
            {
                written.append(",\"features\":[");
                String separator = "";
                for (String feature : features)
                {
                    written.append(separator).append(quote(feature));
                    separator = ",";
                }
                written.append(']');
            }
            form = written.toString();
        }
        count(entry, form);
    }

    /**
     * Counts a JSON literal ({@code true}, {@code false}, {@code null}) at
     * a path, shown as written: it is a type, not content.
     *
     * @param path    the path
     * @param literal the literal
     */
    void literal(String path, String literal)
    {
        Path entry = path(path);
        if (entry != null)
        {
            entry.count++;
            count(entry, "{\"value\":" + quote(literal));
        }
    }

    /**
     * Counts a form at a path, if there is room for it.
     *
     * @param entry the path's entry
     * @param form  the form, as the start of its JSON object
     */
    private static void count(Path entry, String form)
    {
        Long count = entry.forms.get(form);
        if (count != null)
        {
            entry.forms.put(form, count + 1);
        }
        else if (entry.forms.size() < MAX_FORMS)
        {
            entry.forms.put(form, 1L);
        }
        else
        {
            entry.formsNotKept++;
        }
    }

    /**
     * Notes a feature of the record as a whole.
     *
     * @param feature the feature, such as {@code BOM}
     */
    void documentFeature(String feature)
    {
        documentFeatures.add(feature);
    }

    /**
     * Notes where the record stopped being readable.
     *
     * @param error the place
     */
    void parseError(ParseError error)
    {
        parseError = error;
    }

    /**
     * Gives this view's entries to a sum ({@link TierZeroSum}): its
     * format, size, whether it parsed whole, its features, the class of
     * the parser's error, and each path and each form with its count.
     *
     * @param facts where they go
     */
    void facts(TierZeroSum.Facts facts)
    {
        facts.fact("format", format, 1, 0);
        facts.fact("size", size, 1, 0);
        facts.fact("complete", String.valueOf(parseError == null), 1, 0);
        for (String feature : documentFeatures)
        {
            facts.fact("feature", feature, 1, 0);
        }
        if (parseError != null)
        {
            facts.fact("parse-error", parseError.error(), 1, 0);
        }
        for (Map.Entry<String, Path> each : paths.entrySet())
        {
            facts.fact("path", each.getKey(), each.getValue().count, 0);
            for (Map.Entry<String, Long> form
                    : each.getValue().forms.entrySet())
            {
                facts.fact("form", each.getKey() + "\t" + form.getKey(),
                        form.getValue(), 0);
            }
        }
    }

    /**
     * The report as JSON, UTF-8.
     *
     * @return the JSON
     */
    public byte[] toJson()
    {
        StringBuilder json = new StringBuilder(4096);
        json.append("{\"tier\":0,\"format\":").append(quote(format))
                .append(",\"size\":").append(quote(size))
                .append(",\"complete\":").append(parseError == null);
        if (!documentFeatures.isEmpty())
        {
            json.append(",\"features\":[");
            String separator = "";
            for (String feature : documentFeatures)
            {
                json.append(separator).append(quote(feature));
                separator = ",";
            }
            json.append(']');
        }
        if (parseError != null)
        {
            json.append(",\"parseError\":{\"line\":")
                    .append(parseError.line()).append(",\"column\":")
                    .append(parseError.column()).append(",\"error\":")
                    .append(quote(parseError.error())).append('}');
        }
        json.append(",\"pathsNotKept\":").append(pathsNotKept)
                .append(",\"paths\":[");
        String separator = "";
        for (Map.Entry<String, Path> each : paths.entrySet())
        {
            Path entry = each.getValue();
            json.append(separator).append("{\"path\":")
                    .append(quote(each.getKey())).append(",\"count\":")
                    .append(entry.count);
            if (!entry.forms.isEmpty())
            {
                json.append(",\"values\":[");
                String inner = "";
                for (Map.Entry<String, Long> form : entry.forms.entrySet())
                {
                    json.append(inner).append(form.getKey())
                            .append(",\"count\":").append(form.getValue())
                            .append('}');
                    inner = ",";
                }
                json.append(']');
            }
            if (entry.formsNotKept > 0)
            {
                json.append(",\"formsNotKept\":")
                        .append(entry.formsNotKept);
            }
            json.append('}');
            separator = ",";
        }
        json.append("]}");
        return json.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * A path's entry, made if there is room.
     *
     * @param path the path
     * @return its entry; null if there is no room, the occurrence counted
     */
    private Path path(String path)
    {
        Path entry = paths.get(path);
        if (entry == null)
        {
            if (paths.size() >= MAX_PATHS)
            {
                pathsNotKept++;
                return null;
            }
            entry = new Path();
            paths.put(path, entry);
        }
        return entry;
    }

    /**
     * Text as a JSON string.
     *
     * @param text the text
     * @return it quoted and escaped
     */
    static String quote(String text)
    {
        StringBuilder quoted = new StringBuilder(text.length() + 2);
        quoted.append('"');
        for (int position = 0; position < text.length(); position++)
        {
            char current = text.charAt(position);
            switch (current)
            {
                case '"' -> quoted.append("\\\"");
                case '\\' -> quoted.append("\\\\");
                case '\n' -> quoted.append("\\n");
                case '\r' -> quoted.append("\\r");
                case '\t' -> quoted.append("\\t");
                default ->
                {
                    if (current < 0x20 || current == 0x2028
                            || current == 0x2029)
                    {
                        quoted.append(String.format("\\u%04x",
                                (int) current));
                    }
                    else
                    {
                        quoted.append(current);
                    }
                }
            }
        }
        return quoted.append('"').toString();
    }
}
