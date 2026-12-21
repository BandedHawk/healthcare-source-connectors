/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.audit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link AccessReview} (ACCESS-LOG.md §6.4): what it finds in a
 * span's rows and unnamed events, and that its summary names no patient.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class AccessReviewTest
{

    /** The chain the rows' events are on. */
    private static final UUID CHAIN = UUID.randomUUID();

    /** Creates the tests; JUnit runs each test on a new instance. */
    AccessReviewTest()
    {
    }

    /**
     * A principal viewing more people in a day than the threshold is
     * found, by day; the same people again, or another day, aren't added
     * to it; handling isn't a view.
     */
    @Test
    void findsWideViewingByPrincipalAndDay()
    {
        AccessReview review = new AccessReview(2, Set.of());
        review.accept(row(1, "2026-12-01T09:00:00Z", "viewed", "olga",
                "TREAT", "1", "2"));
        review.accept(row(2, "2026-12-01T10:00:00Z", "viewed", "olga",
                "TREAT", "2", "3"));
        review.accept(row(3, "2026-12-02T10:00:00Z", "viewed", "olga",
                "TREAT", "4"));
        review.accept(row(4, "2026-12-01T11:00:00Z", "viewed", "ivan",
                "TREAT", "1", "2"));
        review.accept(row(5, "2026-12-01T11:00:00Z", "handled", "olga",
                null, "5", "6", "7"));

        Map<String, Object> summary = summary(review);

        assertThat(summary).containsEntry("views", 4L);
        assertThat((List<?>) summary.get("wideViewing")).singleElement()
                .satisfies(one -> assertThat(map(one))
                        .containsEntry("principal", "olga")
                        .containsEntry("day", "2026-12-01")
                        .containsEntry("people", 3)
                        .containsEntry("count", 2L)
                        .containsEntry("events", List.of(
                                "transform:" + CHAIN + ":1",
                                "transform:" + CHAIN + ":2")));
        assertThat(review.findings()).isEqualTo(1);
    }

    /**
     * A view with no purpose, ticket or case is found; given expected
     * purposes, one with another is found by purpose; every purpose is
     * counted.
     */
    @Test
    void findsViewsWithNoPurposeOrAnUnexpectedOne()
    {
        AccessReview review = new AccessReview(50, Set.of("TREAT"));
        review.accept(row(1, "2026-12-01T09:00:00Z", "disclosed", "app",
                "TREAT", "1"));
        review.accept(row(2, "2026-12-01T09:00:00Z", "disclosed", "app",
                "HMARKT", "1"));
        review.accept(row(3, "2026-12-01T09:00:00Z", "viewed", "olga",
                null, "1"));
        Map<String, Object> ticketed = row(4, "2026-12-01T09:00:00Z",
                "viewed", "olga", null, "1");
        ticketed.put("ticket", "PRIV-1");
        review.accept(ticketed);

        Map<String, Object> summary = summary(review);

        assertThat(summary.get("purposes"))
                .isEqualTo(Map.of("HMARKT", 1L, "TREAT", 1L));
        assertThat(map(summary.get("noPurpose")))
                .containsEntry("count", 1L);
        assertThat(map(summary.get("unexpectedPurpose")))
                .containsOnlyKeys("HMARKT");
        assertThat(review.findings()).isEqualTo(2);
    }

    /**
     * A view under a debug case with no grant is found; one with a grant
     * isn't. A break-glass and a plaintext restore are found, named or
     * not, and under the name the journal stores or the catalogue's; a
     * sealed restore isn't.
     */
    @Test
    void findsViewsOutsideAGrantBreakGlassAndPlaintextRestores()
    {
        AccessReview review = new AccessReview(50, Set.of());
        Map<String, Object> granted = row(1, "2026-12-01T09:00:00Z",
                "viewed", "dev", null, "1");
        granted.put("case", "case-1");
        granted.put("grant", "grant-1");
        review.accept(granted);
        Map<String, Object> ungranted = row(2, "2026-12-01T09:00:00Z",
                "viewed", "dev", null, "1");
        ungranted.put("case", "case-1");
        review.accept(ungranted);
        Map<String, Object> restored = row(3, "2026-12-01T09:00:00Z",
                "handled", "ops", null, "1");
        restored.put("event", "sdh.audit.admin.restore");
        restored.put("outcome", "plaintext");
        review.accept(restored);
        review.accept("split", entry(4, "sdh.audit.admin.break_glass",
                Map.of()));
        review.accept("split", entry(5, "sdh.audit.admin.restore",
                Map.of("sdh.outcome", "sealed")));
        review.accept("split", entry(6, "admin.restore",
                Map.of("sdh.outcome", "plaintext")));

        Map<String, Object> summary = summary(review);

        assertThat(map(summary.get("outsideGrant")))
                .containsEntry("count", 1L);
        assertThat(map(summary.get("noPurpose")))
                .containsEntry("count", 0L);
        assertThat(map(summary.get("breakGlass")))
                .containsEntry("events", List.of("split:" + CHAIN + ":4"));
        assertThat(map(summary.get("plaintextRestores")))
                .containsEntry("events", List.of(
                        "transform:" + CHAIN + ":3", "split:" + CHAIN + ":6"));
        assertThat(review.findings()).isEqualTo(4);
    }

    /**
     * The summary names principals and events, never a person's
     * identifiers; a threshold under one is refused.
     */
    @Test
    void namesNoPatient()
    {
        AccessReview review = new AccessReview(1, Set.of());
        review.accept(row(1, "2026-12-01T09:00:00Z", "viewed", "olga",
                null, "998991", "998992"));

        assertThat(summary(review).toString()).doesNotContain("998991")
                .doesNotContain("urn:mrn").contains("olga");
        assertThatThrownBy(() -> new AccessReview(0, Set.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * A part of the summary, as a map.
     *
     * @param part the part
     * @return it, typed
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(Object part)
    {
        return (Map<String, Object>) part;
    }

    /**
     * A review's summary over a span.
     *
     * @param review the review
     * @return its summary
     */
    private static Map<String, Object> summary(AccessReview review)
    {
        return review.summary(Instant.parse("2026-12-01T00:00:00Z"),
                Instant.parse("2026-12-08T00:00:00Z"));
    }

    /**
     * A row of a span's log, as {@link AccessLogView} gives it.
     *
     * @param seq     the event's number
     * @param at      when
     * @param kind    the row's kind
     * @param viewer  who viewed, as operator
     * @param purpose the purpose; null for none
     * @param mrns    the people's identifiers, one each
     * @return the row
     */
    private static Map<String, Object> row(long seq, String at, String kind,
            String viewer, String purpose, String... mrns)
    {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("at", at);
        row.put("stage", "transform");
        row.put("event", "admin.records");
        row.put("kind", kind);
        row.put("persons", List.of(Map.of("type", "operator", "id", viewer),
                Map.of("type", "stage", "id", "transform-p")));
        if (purpose != null)
        {
            row.put("purpose", purpose);
        }
        List<Object> people = new ArrayList<>();
        for (String mrn : mrns)
        {
            people.add(Map.of("identifiers", List.of(Map.of("system",
                    "urn:mrn", "value", mrn))));
        }
        row.put("subject", Map.of("people", people));
        row.put("chain", CHAIN.toString());
        row.put("eventSeq", seq);
        return row;
    }

    /**
     * An event naming no record.
     *
     * @param seq        its number
     * @param name       its name
     * @param attributes its attributes
     * @return the event
     */
    private static AuditEntry entry(long seq, String name,
            Map<String, String> attributes)
    {
        return new AuditEntry(CHAIN, seq, Instant.parse(
                "2026-12-01T09:00:00Z"), name, "INFO",
                new TreeMap<>(attributes),
                new byte[32]);
    }
}
