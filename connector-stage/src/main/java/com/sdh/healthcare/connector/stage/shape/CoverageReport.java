/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.shape;

import com.sdh.healthcare.connector.contract.table.RecordIssue;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * An item's read coverage (DEBUG-ACCESS.md §5.1, build step DA2): what a
 * stage's mapping did with each part of its input, with no value shown.
 * Built as a stage maps the item's records again, with nothing kept:
 * <ul>
 * <li><b>input:</b> each path of the input, as a general path ({@code [*]}
 * for every index), with how many values it held and what the mapping did
 * with them ({@link Use}): how many it read, how many it only tested (in a
 * condition or a comparison) and how many it only took the hash of. A
 * path whose values were never read is where data was dropped, though a
 * value only tested may have decided what the mapping made;</li>
 * <li><b>pairs:</b> where read values went, found by equal value: each
 * input path with each output path holding the same text, and how often.
 * A value the mapping changes (a date reformatted, a code translated) is
 * read but has no pair;</li>
 * <li><b>output:</b> each path of the output, as a general path, with how
 * many values it holds. A value the mapping read but lost (a date it
 * couldn't read, say) shows only here, as one fewer than there should be:
 * against a copy of the item's size it is a difference;</li>
 * <li><b>resources:</b> the output's resources by type;</li>
 * <li><b>duplicates:</b> identifiers that occur more than once on
 * resources of one type, by type and identifier system, counted, never
 * shown;</li>
 * <li><b>issues:</b> the issues the mapping raised, by rule ID and
 * severity, counted; a rule ID names a check in the set's catalogue,
 * never a value;</li>
 * <li><b>records:</b> each record mapped, with its outcome.</li>
 * </ul>
 * Paths name keys as {@link ShapeKeys} shows them, and an object with a
 * {@code resourceType} as {@code <Type>} after its key. A value marking
 * the input or output restricted (as {@link Vocabulary} decides) is
 * noted, and the caller refuses the report.
 * <p>
 * It is bounded whatever the item: at most {@value #MAX_ENTRIES} input
 * paths, output paths, pairs and duplicates each, the rest counted.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class CoverageReport
{

    /** The most entries kept in each part; further ones are counted. */
    static final int MAX_ENTRIES = 5_000;

    /** The shortest value paired: shorter ones match by chance. */
    public static final int PAIR_MIN_LENGTH = 4;

    /** The arcs and prefixes of identifier systems shown as written. */
    private static final List<String> PUBLIC_SYSTEMS = List.of(
            "http://hl7.org/", "https://hl7.org/",
            "http://terminology.hl7.org/", "https://terminology.hl7.org/");

    /** The version of the mapping that made the report. */
    private final String version;

    /** Each record mapped, by number: its outcome. */
    private final Map<Long, String> records = new TreeMap<>();

    /**
     * Each record, by number, as it was stored for the stage: its content
     * type, then the mapping it was stored in (null for none). They say
     * why a stage refuses a record as one its mapping doesn't read.
     */
    private final Map<Long, String[]> stored = new TreeMap<>();

    /**
     * What a mapping did with an input value, from the most to the least:
     * took its content ({@code READ}), only compared or tested it
     * ({@code TESTED}), only took its hash ({@code KEYED}), or none of
     * these ({@code UNREAD}).
     */
    public enum Use
    {
        /** Its content taken, so it may be in the output. */
        READ,
        /** Only compared, or tested for presence, truth or type. */
        TESTED,
        /** Only its hash taken. */
        KEYED,
        /** None of these. */
        UNREAD
    }

    /** A representation's name, shown as written. */
    private static final Pattern PLAIN =
            Pattern.compile("[A-Za-z0-9][A-Za-z0-9._/+-]{0,99}");

    /** Each input path: values held, read, tested, keyed. */
    private final Map<String, long[]> input = new TreeMap<>();

    /** Each output path: how many values it holds. */
    private final Map<String, Long> outputs = new TreeMap<>();

    /** Each pair of input and output path: how often. */
    private final Map<String, Long> pairs = new TreeMap<>();

    /** Each resource type: how many. */
    private final Map<String, Long> resources = new TreeMap<>();

    /** The issues raised, by severity, a tab, and rule ID: how many. */
    private final Map<String, Long> issues = new TreeMap<>();

    /**
     * Each identifier, by its resource type, its system as shown and a
     * digest of its system and value: how often. Held only while the
     * report is built; only repeated ones are written, counted.
     */
    private final Map<String, Long> identifiers = new LinkedHashMap<>();

    /** Entries not kept, past {@link #MAX_ENTRIES}. */
    private long notKept;

    /** Whether a value marks the input or output restricted. */
    private boolean restricted;

    /**
     * Starts a report.
     *
     * @param version the version of the mapping, such as its set's
     */
    public CoverageReport(String version)
    {
        this.version = version;
    }

    /**
     * Notes a record mapped.
     *
     * @param seq     its number in its item
     * @param outcome {@code mapped}, or the failure's class or code; never
     *                a message
     */
    public void record(long seq, String outcome)
    {
        records.put(seq, outcome);
    }

    /**
     * Notes how a record was stored for the stage: names of
     * representations, never values. A name that isn't plain (a letter or
     * digit, then letters, digits and {@code . _ / + -}, at most 100) is
     * written as {@code other}.
     *
     * @param seq         its number in its item
     * @param contentType its content type, such as {@code application/json};
     *                    null if not known
     * @param mapping     the mapping it was stored in, such as
     *                    {@code ccda-json/1}; null for none
     */
    public void stored(long seq, String contentType, String mapping)
    {
        stored.put(seq, new String[] {plain(contentType), plain(mapping)});
    }

    /**
     * A representation's name as the report shows it.
     *
     * @param name the name; null for none
     * @return it, {@code other} if it isn't plain, or null
     */
    private static String plain(String name)
    {
        if (name == null)
        {
            return null;
        }
        return PLAIN.matcher(name).matches() ? name : "other";
    }

    /**
     * Counts a value of the input, read or not.
     *
     * @param path   its general path
     * @param parent the key of the object it is in; null at the top
     * @param name   its key; null for an array's item
     * @param value  the value, which is only tested
     * @param read   whether the mapping read it
     */
    public void input(String path, String parent, String name, String value,
            boolean read)
    {
        input(path, parent, name, value, read ? Use.READ : Use.UNREAD);
    }

    /**
     * Counts a value of the input.
     *
     * @param path   its general path
     * @param parent the key of the object it is in; null at the top
     * @param name   its key; null for an array's item
     * @param value  the value, which is only tested
     * @param use    what the mapping did with it
     */
    public void input(String path, String parent, String name, String value,
            Use use)
    {
        note(parent, name, value);
        long[] counts = input.get(path);
        if (counts == null)
        {
            if (input.size() >= MAX_ENTRIES)
            {
                notKept++;
                return;
            }
            counts = new long[4];
            input.put(path, counts);
        }
        counts[0]++;
        if (use != Use.UNREAD)
        {
            counts[use.ordinal() + 1]++;
        }
    }

    /**
     * Counts a value of the output, which is only tested for a restrictive
     * label.
     *
     * @param path   its general path
     * @param parent the key of the object it is in; null at the top
     * @param name   its key; null for an array's item
     * @param value  the value
     */
    public void output(String path, String parent, String name,
            String value)
    {
        note(parent, name, value);
        count(outputs, path);
    }

    /**
     * Counts a value found at an input path and an output path.
     *
     * @param from the input's general path
     * @param to   the output's general path
     */
    public void pair(String from, String to)
    {
        count(pairs, from + " -> " + to);
    }

    /**
     * Counts a resource of the output.
     *
     * @param type its {@code resourceType}
     */
    public void resource(String type)
    {
        resources.merge(ShapeKeys.shown(type), 1L, Long::sum);
    }

    /**
     * Counts an issue the mapping raised.
     *
     * @param severity its severity
     * @param rule     the rule ID of the check that raised it; null if it
     *                 named none, counted as {@code none}
     * @throws IllegalArgumentException if the rule isn't a rule ID
     */
    public void issue(RecordIssue.Severity severity, String rule)
    {
        if (rule != null && !RecordIssue.isRule(rule))
        {
            throw new IllegalArgumentException("Not a rule ID");
        }
        issues.merge(severity.label() + "\t" + (rule == null ? "none"
                : rule), 1L, Long::sum);
    }

    /**
     * Counts an identifier on a resource of the output.
     *
     * @param type   the resource's type
     * @param system the identifier's system; null if none
     * @param value  its value, which is only digested
     */
    public void identifier(String type, String system, String value)
    {
        String key = ShapeKeys.shown(type) + "\t" + system(system) + "\t"
                + digest((system == null ? "" : system) + "|" + value);
        count(identifiers, key);
    }

    /**
     * Marks the report restricted: a record it covers has a row whose
     * labels restrict it (DS4P-TAGGING.md §5.4), whatever its content says.
     */
    public void restrict()
    {
        restricted = true;
    }

    /**
     * Whether a value marks the input or output restricted (DS4P), so the
     * report needs a debug case.
     *
     * @return true if one does
     */
    public boolean restricted()
    {
        return restricted;
    }

    /**
     * How many input paths the report holds.
     *
     * @return the number
     */
    public int pathCount()
    {
        return input.size();
    }

    /**
     * The versions the stage's mapping stamps, as given.
     *
     * @return them; null if not known
     */
    public String version()
    {
        return version;
    }

    /**
     * Gives this view's entries to a sum ({@link TierZeroSum}): its
     * records' outcomes, each input path with its values and reads, each
     * output path with its values, each pair, each resource type and each
     * repeated identifier system.
     *
     * @param facts where they go
     */
    void facts(TierZeroSum.Facts facts)
    {
        Map<String, Long> outcomes = new TreeMap<>();
        for (String outcome : records.values())
        {
            outcomes.merge(outcome, 1L, Long::sum);
        }
        for (Map.Entry<String, Long> each : outcomes.entrySet())
        {
            facts.fact("outcome", each.getKey(), each.getValue(), 0);
        }
        Map<String, Long> mappings = new TreeMap<>();
        for (String[] each : stored.values())
        {
            mappings.merge(each[1] == null ? "none" : each[1], 1L,
                    Long::sum);
        }
        for (Map.Entry<String, Long> each : mappings.entrySet())
        {
            facts.fact("mapping", each.getKey(), each.getValue(), 0);
        }
        for (Map.Entry<String, long[]> each : input.entrySet())
        {
            facts.fact("input", each.getKey(), each.getValue()[0],
                    each.getValue()[1]);
        }
        for (Map.Entry<String, Long> each : outputs.entrySet())
        {
            facts.fact("output", each.getKey(), each.getValue(), 0);
        }
        for (Map.Entry<String, Long> each : pairs.entrySet())
        {
            facts.fact("pair", each.getKey(), each.getValue(), 0);
        }
        for (Map.Entry<String, Long> each : resources.entrySet())
        {
            facts.fact("resource", each.getKey(), each.getValue(), 0);
        }
        for (Map.Entry<String, Long> each : duplicates().entrySet())
        {
            facts.fact("duplicate", each.getKey(), each.getValue(), 0);
        }
        for (Map.Entry<String, Long> each : issues.entrySet())
        {
            facts.fact("issue", each.getKey(), each.getValue(), 0);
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
        json.append("{\"tier\":0,\"kind\":\"coverage\",\"version\":")
                .append(version == null ? "null"
                        : ShapeReport.quote(version))
                .append(",\"records\":[");
        String separator = "";
        for (Map.Entry<Long, String> each : records.entrySet())
        {
            json.append(separator).append("{\"seq\":").append(each.getKey())
                    .append(",\"outcome\":")
                    .append(ShapeReport.quote(each.getValue()));
            String[] how = stored.get(each.getKey());
            if (how != null)
            {
                json.append(",\"contentType\":").append(how[0] == null
                        ? "null" : ShapeReport.quote(how[0]))
                        .append(",\"mapping\":").append(how[1] == null
                        ? "null" : ShapeReport.quote(how[1]));
            }
            json.append('}');
            separator = ",";
        }
        json.append("],\"input\":[");
        separator = "";
        for (Map.Entry<String, long[]> each : input.entrySet())
        {
            long[] counts = each.getValue();
            json.append(separator).append("{\"path\":")
                    .append(ShapeReport.quote(each.getKey()))
                    .append(",\"values\":").append(counts[0])
                    .append(",\"read\":").append(counts[1])
                    .append(",\"tested\":").append(counts[2])
                    .append(",\"keyed\":").append(counts[3]).append('}');
            separator = ",";
        }
        json.append("],\"output\":[");
        separator = "";
        for (Map.Entry<String, Long> each : outputs.entrySet())
        {
            json.append(separator).append("{\"path\":")
                    .append(ShapeReport.quote(each.getKey()))
                    .append(",\"values\":").append(each.getValue())
                    .append('}');
            separator = ",";
        }
        json.append("],\"pairs\":[");
        separator = "";
        for (Map.Entry<String, Long> each : pairs.entrySet())
        {
            int arrow = each.getKey().indexOf(" -> ");
            json.append(separator).append("{\"from\":")
                    .append(ShapeReport.quote(each.getKey()
                            .substring(0, arrow)))
                    .append(",\"to\":")
                    .append(ShapeReport.quote(each.getKey()
                            .substring(arrow + 4)))
                    .append(",\"count\":").append(each.getValue())
                    .append('}');
            separator = ",";
        }
        json.append("],\"resources\":[");
        separator = "";
        for (Map.Entry<String, Long> each : resources.entrySet())
        {
            json.append(separator).append("{\"type\":")
                    .append(ShapeReport.quote(each.getKey()))
                    .append(",\"count\":").append(each.getValue())
                    .append('}');
            separator = ",";
        }
        json.append("],\"duplicates\":[");
        separator = "";
        for (Map.Entry<String, Long> each : duplicates().entrySet())
        {
            String[] parts = each.getKey().split("\t", 2);
            json.append(separator).append("{\"type\":")
                    .append(ShapeReport.quote(parts[0]))
                    .append(",\"system\":")
                    .append(ShapeReport.quote(parts[1]))
                    .append(",\"repeated\":").append(each.getValue())
                    .append('}');
            separator = ",";
        }
        json.append("],\"issues\":[");
        separator = "";
        for (Map.Entry<String, Long> each : issues.entrySet())
        {
            String[] parts = each.getKey().split("\t", 2);
            json.append(separator).append("{\"rule\":")
                    .append(ShapeReport.quote(parts[1]))
                    .append(",\"severity\":")
                    .append(ShapeReport.quote(parts[0]))
                    .append(",\"count\":").append(each.getValue())
                    .append('}');
            separator = ",";
        }
        json.append("],\"notKept\":").append(notKept).append('}');
        return json.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * The identifiers that repeat, by resource type and system: how many
     * distinct values repeat.
     *
     * @return them, sorted
     */
    private Map<String, Long> duplicates()
    {
        Map<String, Long> repeated = new TreeMap<>();
        for (Map.Entry<String, Long> each : identifiers.entrySet())
        {
            if (each.getValue() > 1)
            {
                String key = each.getKey();
                repeated.merge(key.substring(0, key.lastIndexOf('\t')), 1L,
                        Long::sum);
            }
        }
        return repeated;
    }

    /**
     * Counts an entry, if there is room for it.
     *
     * @param counts the part
     * @param key    the entry
     */
    private void count(Map<String, Long> counts, String key)
    {
        Long count = counts.get(key);
        if (count != null)
        {
            counts.put(key, count + 1);
        }
        else if (counts.size() < MAX_ENTRIES)
        {
            counts.put(key, 1L);
        }
        else
        {
            notKept++;
        }
    }

    /**
     * Notes whether a value restricts the record.
     *
     * @param parent the key of the object it is in; null at the top
     * @param name   its key; null for an array's item
     * @param value  the value
     */
    private void note(String parent, String name, String value)
    {
        if (Vocabulary.restricts(parent, name == null ? "" : name, value))
        {
            restricted = true;
        }
    }

    /**
     * An identifier system as the report shows it: as written under HL7's
     * public arcs and URLs, else {@code local}, as another can name the
     * organization that issued it.
     *
     * @param system the system; null if none
     * @return how it is shown
     */
    static String system(String system)
    {
        if (system == null)
        {
            return "none";
        }
        if (system.startsWith("urn:oid:"))
        {
            return Vocabulary.publicOid(system.substring(8)) ? system
                    : "local";
        }
        for (String prefix : PUBLIC_SYSTEMS)
        {
            if (system.startsWith(prefix) && system.length() <= 200)
            {
                return system;
            }
        }
        return "local";
    }

    /**
     * A digest of text, to count equal values without keeping them.
     *
     * @param text the text
     * @return its SHA-256, hex
     */
    private static String digest(String text)
    {
        try
        {
            return HexFormat.of().formatHex(MessageDigest
                    .getInstance("SHA-256")
                    .digest(text.getBytes(StandardCharsets.UTF_8)));
        }
        catch (NoSuchAlgorithmException missing)
        {
            throw new IllegalStateException("SHA-256 is always present",
                    missing);
        }
    }
}
