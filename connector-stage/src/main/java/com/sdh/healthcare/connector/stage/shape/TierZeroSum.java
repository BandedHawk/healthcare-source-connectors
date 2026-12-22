/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.stage.shape;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Tier 0 summed over many records or items (DEBUG-ACCESS.md §5.1, build
 * step DA3): the views of {@link ShapeReport} or {@link CoverageReport},
 * one for each, added together, with small counts suppressed. Each entry
 * says in how many of the views it was seen ({@code reports}) and how
 * often in all ({@code count}); an entry seen in fewer than the minimum
 * is left out, and only how many were left out is said. A section whose
 * entries split the views between them (each view's format, size, and
 * whether it parsed whole) has a second entry left out where one alone
 * would be, so the one can't be had by taking the others from the total.
 * A view with a restrictive security label isn't added: how many were
 * left out is given, as a range when below the minimum. Fewer views than
 * the minimum give no sum at all.
 *
 * <p>Not thread-safe: one sum is built by one thread.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class TierZeroSum
{

    /** Where a view gives its entries. */
    @FunctionalInterface
    interface Facts
    {

        /**
         * Notes one entry of a view.
         *
         * @param section the section
         * @param key     the entry
         * @param count   how often the view has it
         * @param second  a second count; 0 where there is none
         */
        void fact(String section, String key, long count, long second);
    }

    /**
     * The fewest views an entry must be seen in to be shown: 11, as the
     * CMS cell-size rule suppresses counts of 1 to 10.
     */
    public static final int MINIMUM = 11;

    /** The most entries kept in one section; the rest are counted. */
    static final int MAX_ENTRIES = 5_000;

    /** The sections whose entries split the views between them. */
    private static final Set<String> PARTITIONS = Set.of("format", "size",
            "complete");

    /** What is summed: {@code shape} or {@code coverage}. */
    private final String kind;

    /** The fewest views an entry is shown for. */
    private final int minimum;

    /** Each section's entries: views seen in, count, second count. */
    private final Map<String, Map<String, long[]>> sections =
            new TreeMap<>();

    /** The versions the coverage views name. */
    private final Set<String> versions = new HashSet<>();

    /** Views added. */
    private long views;

    /** Views not added, for a restrictive label. */
    private long restricted;

    /** Entries not kept, past {@link #MAX_ENTRIES}. */
    private long notKept;

    /**
     * Creates a sum, with the {@link #MINIMUM}.
     *
     * @param kind {@code shape} or {@code coverage}
     */
    public TierZeroSum(String kind)
    {
        this(kind, MINIMUM);
    }

    /**
     * Creates a sum with a minimum of its own, for tests.
     *
     * @param kind    {@code shape} or {@code coverage}
     * @param minimum the fewest views an entry is shown for, at least 2
     */
    TierZeroSum(String kind, int minimum)
    {
        if (minimum < 2)
        {
            throw new IllegalArgumentException("A minimum below 2 shows"
                    + " single records");
        }
        this.kind = kind;
        this.minimum = minimum;
    }

    /**
     * Leaves out a record whose row's labels restrict it
     * (DS4P-TAGGING.md §5.4), counted as one whose content does.
     */
    public void leaveOutRestricted()
    {
        restricted++;
    }

    /**
     * Adds a record's shape, unless it carries a restrictive label.
     *
     * @param report the shape
     */
    public void add(ShapeReport report)
    {
        if (report.restricted())
        {
            restricted++;
            return;
        }
        views++;
        report.facts(this::fact);
    }

    /**
     * Adds an item's coverage, unless it carries a restrictive label.
     *
     * @param report the coverage
     */
    public void add(CoverageReport report)
    {
        if (report.restricted())
        {
            restricted++;
            return;
        }
        views++;
        if (report.version() != null)
        {
            versions.add(report.version());
        }
        report.facts(this::fact);
    }

    /**
     * How many views were added.
     *
     * @return the count
     */
    public long views()
    {
        return views;
    }

    /**
     * How many views were left out for a restrictive label.
     *
     * @return the count
     */
    public long restricted()
    {
        return restricted;
    }

    /**
     * Whether there are enough views to sum.
     *
     * @return true if at least the minimum were added
     */
    public boolean enough()
    {
        return views >= minimum;
    }

    /**
     * Notes one entry of one view. Each view gives each of its entries
     * once.
     *
     * @param section the section
     * @param key     the entry
     * @param count   how often the view has it
     * @param second  a second count, such as how many of its values were
     *                read; 0 where there is none
     */
    void fact(String section, String key, long count, long second)
    {
        Map<String, long[]> entries = sections.computeIfAbsent(section,
                name -> new TreeMap<>());
        long[] totals = entries.get(key);
        if (totals == null)
        {
            if (entries.size() >= MAX_ENTRIES)
            {
                notKept++;
                return;
            }
            totals = new long[3];
            entries.put(key, totals);
        }
        totals[0]++;
        totals[1] += count;
        totals[2] += second;
    }

    /**
     * The sum, as JSON.
     *
     * @return UTF-8 JSON
     * @throws IllegalStateException if fewer views than the minimum were
     *                               added
     */
    public byte[] toJson()
    {
        if (!enough())
        {
            throw new IllegalStateException("Only " + views + " to sum: a"
                    + " sum needs at least " + minimum + ", so that no"
                    + " record stands alone");
        }
        StringBuilder json = new StringBuilder(8192);
        json.append("{\"tier\":0,\"kind\":").append(ShapeReport.quote(
                kind + "-sum")).append(",\"minimum\":").append(minimum)
                .append(",\"views\":").append(views)
                .append(",\"restrictedLeftOut\":")
                .append(ShapeReport.quote(range(restricted)));
        if (!versions.isEmpty())
        {
            json.append(",\"versions\":[");
            String separator = "";
            for (String version : versions.stream().sorted().toList())
            {
                json.append(separator).append(ShapeReport.quote(version));
                separator = ",";
            }
            json.append(']');
        }
        json.append(",\"notKept\":").append(notKept)
                .append(",\"sections\":{");
        String separator = "";
        Map<String, Long> suppressed = new TreeMap<>();
        for (Map.Entry<String, Map<String, long[]>> section
                : sections.entrySet())
        {
            Set<String> hidden = hidden(section.getKey(),
                    section.getValue());
            suppressed.put(section.getKey(), (long) hidden.size());
            json.append(separator).append(ShapeReport.quote(
                    section.getKey())).append(":[");
            String inner = "";
            for (Map.Entry<String, long[]> entry
                    : section.getValue().entrySet())
            {
                if (hidden.contains(entry.getKey()))
                {
                    continue;
                }
                json.append(inner);
                entry(json, section.getKey(), entry.getKey(),
                        entry.getValue());
                inner = ",";
            }
            json.append(']');
            separator = ",";
        }
        json.append("},\"suppressed\":{");
        separator = "";
        for (Map.Entry<String, Long> each : suppressed.entrySet())
        {
            json.append(separator).append(ShapeReport.quote(each.getKey()))
                    .append(':').append(each.getValue());
            separator = ",";
        }
        json.append("}}");
        return json.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * The entries of a section that aren't shown: those seen in fewer
     * views than the minimum, and in a section that splits the views, the
     * next smallest where one alone would be left out.
     *
     * @param section its name
     * @param entries its entries
     * @return the keys not shown
     */
    private Set<String> hidden(String section, Map<String, long[]> entries)
    {
        Set<String> hidden = new HashSet<>();
        for (Map.Entry<String, long[]> entry : entries.entrySet())
        {
            if (entry.getValue()[0] < minimum)
            {
                hidden.add(entry.getKey());
            }
        }
        if (PARTITIONS.contains(section) && hidden.size() == 1
                && entries.size() > 1)
        {
            List<Map.Entry<String, long[]>> shown = new ArrayList<>();
            for (Map.Entry<String, long[]> entry : entries.entrySet())
            {
                if (!hidden.contains(entry.getKey()))
                {
                    shown.add(entry);
                }
            }
            shown.sort(Comparator.comparingLong(entry -> entry.getValue()[0]));
            hidden.add(shown.getFirst().getKey());
        }
        return hidden;
    }

    /**
     * Writes one entry.
     *
     * @param json    where to
     * @param section its section
     * @param key     its key
     * @param totals  views seen in, count, second count
     */
    private static void entry(StringBuilder json, String section,
            String key, long[] totals)
    {
        json.append('{');
        switch (section)
        {
            case "form" ->
            {
                int tab = key.indexOf('\t');
                json.append("\"path\":").append(ShapeReport.quote(
                        key.substring(0, tab))).append(",\"value\":")
                        .append(key.substring(tab + 1)).append("},");
            }
            case "pair" ->
            {
                int arrow = key.indexOf(" -> ");
                json.append("\"from\":").append(ShapeReport.quote(
                        key.substring(0, arrow))).append(",\"to\":")
                        .append(ShapeReport.quote(key.substring(arrow + 4)))
                        .append(',');
            }
            case "duplicate" ->
            {
                int tab = key.indexOf('\t');
                json.append("\"type\":").append(ShapeReport.quote(
                        key.substring(0, tab))).append(",\"system\":")
                        .append(ShapeReport.quote(key.substring(tab + 1)))
                        .append(',');
            }
            default -> json.append("\"key\":").append(ShapeReport.quote(key))
                    .append(',');
        }
        json.append("\"views\":").append(totals[0]).append(",\"count\":")
                .append(totals[1]);
        if (section.equals("input"))
        {
            json.append(",\"read\":").append(totals[2]);
        }
        json.append('}');
    }

    /**
     * A count as shown: exact at 0 or from the minimum, else a range.
     *
     * @param count the count
     * @return as shown
     */
    private String range(long count)
    {
        return count == 0 || count >= minimum ? Long.toString(count)
                : "1-" + (minimum - 1);
    }
}
