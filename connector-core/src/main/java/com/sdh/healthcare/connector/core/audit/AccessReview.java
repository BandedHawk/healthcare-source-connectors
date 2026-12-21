/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.audit;

import com.sdh.healthcare.connector.core.telemetry.Attr;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * The access log's review (ACCESS-LOG.md §6.4; PHIPA s. 10.1(1)(b), EHDS
 * Annex II 3.3): what a reviewer looks for in a span's log, as counts and
 * the events to follow, never a patient. It takes the span's rows and the
 * events naming no record ({@link AccessLogView#span(Instant, Instant,
 * Consumer, BiConsumer)}) and finds:
 * <ul>
 *   <li>principals who viewed more distinct people in a day (UTC) than
 *       the threshold;</li>
 *   <li>views with no purpose, ticket or debug case, and, where expected
 *       purposes are given, views with another;</li>
 *   <li>views under a debug case naming no grant;</li>
 *   <li>break-glass declarations and plaintext restores.</li>
 * </ul>
 * A view is a row the log gives as {@code viewed} or {@code disclosed}.
 * People are told apart by their identifiers, in memory only. Each finding
 * names at most {@value #MAX_EVENTS} events, as {@code stage:chain:seq},
 * with how many there were.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class AccessReview implements Consumer<Map<String, Object>>,
        BiConsumer<String, AuditEntry>
{

    /** The most events a finding names. */
    public static final int MAX_EVENTS = 1000;

    /** The parts of a row's persons that view. */
    private static final Set<String> VIEWERS =
            Set.of("operator", "requester", "reader");

    /** The kinds of row that are views. */
    private static final Set<String> VIEWS = Set.of("viewed", "disclosed");

    /** The break-glass event. */
    static final String BREAK_GLASS = "admin.break_glass";

    /** People viewed a day above which a principal is found. */
    private final int threshold;

    /** The purposes expected; empty to find only views with none. */
    private final Set<String> expected;

    /** The people each principal viewed, by principal and day. */
    private final Map<String, Map<LocalDate, Set<String>>> viewed =
            new TreeMap<>();

    /** The events of each principal's views, by principal and day. */
    private final Map<String, Map<LocalDate, Finding>> viewEvents =
            new TreeMap<>();

    /** Views with no purpose. */
    private final Finding noPurpose = new Finding();

    /** Views with an unexpected purpose, by purpose. */
    private final Map<String, Finding> unexpected = new TreeMap<>();

    /** Views by purpose, all of them. */
    private final Map<String, Long> purposes = new TreeMap<>();

    /** Views under a debug case with no grant. */
    private final Finding outsideGrant = new Finding();

    /** Break-glass declarations. */
    private final Finding breakGlass = new Finding();

    /** Plaintext restores. */
    private final Finding plaintext = new Finding();

    /** Views counted. */
    private long views;

    /**
     * A review.
     *
     * @param threshold people viewed a day above which a principal is
     *                  found
     * @param expected  the purposes expected; empty to find only views
     *                  with none
     */
    public AccessReview(int threshold, Set<String> expected)
    {
        if (threshold < 1)
        {
            throw new IllegalArgumentException("The threshold must be at"
                    + " least 1");
        }
        this.threshold = threshold;
        this.expected = Set.copyOf(expected);
    }

    /** One finding's events: how many, and the first of them. */
    private static final class Finding
    {

        /** How many events. */
        private long count;

        /** The first {@value AccessReview#MAX_EVENTS} of them. */
        private final List<String> events = new ArrayList<>();

        /** Creates a finding with no event yet. */
        Finding()
        {
        }

        /**
         * Adds an event.
         *
         * @param event the event, as {@code stage:chain:seq}
         */
        void add(String event)
        {
            count++;
            if (events.size() < MAX_EVENTS)
            {
                events.add(event);
            }
        }

        /**
         * The finding as the summary gives it.
         *
         * @return its count and events
         */
        Map<String, Object> summary()
        {
            Map<String, Object> summary = new LinkedHashMap<>();
            summary.put("count", count);
            summary.put("events", List.copyOf(events));
            return summary;
        }
    }

    /**
     * Takes one row of the span's log.
     *
     * @param row the row, as {@link AccessLogView} gives it
     */
    @Override
    public void accept(Map<String, Object> row)
    {
        String event = row.get("stage") + ":" + row.get("chain") + ":"
                + row.get("eventSeq");
        String name = String.valueOf(AccessLogView.bare(
                (String) row.get("event")));
        if (name.endsWith("restore")
                && "plaintext".equals(row.get("outcome")))
        {
            plaintext.add(event);
        }
        if (!VIEWS.contains(row.get("kind")))
        {
            return;
        }
        views++;
        Object purpose = row.get("purpose");
        if (purpose != null)
        {
            purposes.merge(purpose.toString(), 1L, Long::sum);
            if (!expected.isEmpty() && !expected.contains(purpose.toString()))
            {
                unexpected.computeIfAbsent(purpose.toString(),
                        each -> new Finding()).add(event);
            }
        }
        else if (row.get("ticket") == null && row.get("case") == null)
        {
            noPurpose.add(event);
        }
        if (row.get("case") != null && row.get("grant") == null)
        {
            outsideGrant.add(event);
        }
        LocalDate day = LocalDate.ofInstant(Instant.parse(
                row.get("at").toString()), ZoneOffset.UTC);
        Set<String> people = people(row);
        for (String principal : principals(row))
        {
            viewed.computeIfAbsent(principal, each -> new TreeMap<>())
                    .computeIfAbsent(day, each -> new HashSet<>())
                    .addAll(people);
            viewEvents.computeIfAbsent(principal, each -> new TreeMap<>())
                    .computeIfAbsent(day, each -> new Finding()).add(event);
        }
    }

    /**
     * Takes one event of the span naming no record.
     *
     * @param stage its journal's stage
     * @param entry the event
     */
    @Override
    public void accept(String stage, AuditEntry entry)
    {
        String event = stage + ":" + entry.chainId() + ":" + entry.seq();
        String name = String.valueOf(AccessLogView.bare(entry.name()));
        if (BREAK_GLASS.equals(name))
        {
            breakGlass.add(event);
        }
        else if (name.endsWith("restore") && "plaintext".equals(
                entry.attributes().get(Attr.OUTCOME.key())))
        {
            plaintext.add(event);
        }
    }

    /**
     * The review's summary: counts, principals and events, no patient.
     *
     * @param from the span's start
     * @param to   its end
     * @return the summary's fields
     */
    public Map<String, Object> summary(Instant from, Instant to)
    {
        Map<String, Object> summary = new LinkedHashMap<>();
        summary.put("from", from.toString());
        summary.put("to", to.toString());
        summary.put("views", views);
        summary.put("threshold", threshold);
        List<Object> wide = new ArrayList<>();
        viewed.forEach((principal, days) -> days.forEach((day, people) ->
        {
            if (people.size() > threshold)
            {
                Map<String, Object> one = new LinkedHashMap<>();
                one.put("principal", principal);
                one.put("day", day.toString());
                one.put("people", people.size());
                one.putAll(viewEvents.get(principal).get(day).summary());
                wide.add(one);
            }
        }));
        summary.put("wideViewing", wide);
        summary.put("purposes", new LinkedHashMap<>(purposes));
        summary.put("expectedPurposes", sorted(expected));
        summary.put("noPurpose", noPurpose.summary());
        Map<String, Object> others = new LinkedHashMap<>();
        unexpected.forEach((purpose, finding) ->
                others.put(purpose, finding.summary()));
        summary.put("unexpectedPurpose", others);
        summary.put("outsideGrant", outsideGrant.summary());
        summary.put("breakGlass", breakGlass.summary());
        summary.put("plaintextRestores", plaintext.summary());
        return summary;
    }

    /**
     * How many findings there are: principals over the threshold, and each
     * event found.
     *
     * @return the count
     */
    public long findings()
    {
        long wide = viewed.values().stream().flatMap(days -> days.values()
                .stream()).filter(people -> people.size() > threshold)
                .count();
        long others = unexpected.values().stream()
                .mapToLong(finding -> finding.count).sum();
        return wide + noPurpose.count + others + outsideGrant.count
                + breakGlass.count + plaintext.count;
    }

    /**
     * The purposes, sorted.
     *
     * @param purposes the purposes
     * @return them, sorted
     */
    private static List<String> sorted(Set<String> purposes)
    {
        return purposes.stream().sorted().toList();
    }

    /**
     * Who viewed, as a row's persons name them.
     *
     * @param row the row
     * @return their IDs, each once
     */
    private static Set<String> principals(Map<String, Object> row)
    {
        Set<String> principals = new HashSet<>();
        if (row.get("persons") instanceof List<?> persons)
        {
            for (Object each : persons)
            {
                if (each instanceof Map<?, ?> person
                        && VIEWERS.contains(person.get("type")))
                {
                    principals.add(String.valueOf(person.get("id")));
                }
            }
        }
        return principals;
    }

    /**
     * The people a row is about, each told apart by their identifiers.
     *
     * @param row the row
     * @return their identifiers, as text; empty if unresolved
     */
    private static Set<String> people(Map<String, Object> row)
    {
        Set<String> people = new HashSet<>();
        if (row.get("subject") instanceof Map<?, ?> subject
                && subject.get("people") instanceof List<?> list)
        {
            for (Object each : list)
            {
                if (each instanceof Map<?, ?> person)
                {
                    people.add(String.valueOf(person.get("identifiers")));
                }
            }
        }
        return people;
    }
}
