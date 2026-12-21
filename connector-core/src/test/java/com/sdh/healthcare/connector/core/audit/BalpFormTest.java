/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.audit;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The access log's BALP form (ACCESS-LOG.md §6.2): each row as AuditEvents,
 * one a person, following BALP's patterns. {@link BalpFormConformanceTest}
 * has the HL7 validator check the same rows' events.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
class BalpFormTest
{

    /** The journal's chain of the sample rows. */
    static final String CHAIN = "0193f0a0-0000-7000-8000-000000000001";

    /** Creates the test. */
    BalpFormTest()
    {
    }

    /**
     * Sample rows, as {@link AccessLogView} gives them: a stage's handling
     * of two patients' records, an operator's view with an approver, a
     * disclosure to a reader, a purge, a reprocess, and an unresolved
     * event.
     *
     * @return the rows
     */
    static List<Map<String, Object>> rows()
    {
        Map<String, Object> alice = person("urn:oid:2.16.840.1.113883.19.5",
                "998991", "Alice Newman", "1970-05-01");
        Map<String, Object> bob = person("mrn", "B-17", null, null);
        return List.of(
                row(1, "split", "stage.item_completed", "handled",
                        List.of(alice, bob), persons("stage", "split/sp-1")),
                row(2, "transform", "control.access_log", "viewed",
                        List.of(alice), persons("requester", "dana",
                                "approver", "quinn", "stage", "transform")),
                row(3, "transform", "reader.read", "disclosed",
                        List.of(alice), persons("reader", "fhir-loader",
                                "stage", "transform")),
                row(4, "transform", "data.purged", "modified",
                        List.of(alice), persons("operator", "ops",
                                "stage", "transform")),
                row(5, "convert", "admin.reprocess_queued", "modified",
                        List.of(alice), persons("operator", "ops",
                                "stage", "convert")),
                row(6, "split", "item.failed", "handled", List.of(),
                        persons("stage", "split")));
    }

    /**
     * A person of a row.
     *
     * @param system    their identifier's system
     * @param value     its value
     * @param name      their name; null if none
     * @param birthDate their birth date; null if none
     * @return the person
     */
    private static Map<String, Object> person(String system, String value,
            String name, String birthDate)
    {
        Map<String, Object> person = new LinkedHashMap<>();
        person.put("identifiers", List.of(Map.of("system", system, "value",
                value)));
        if (name != null)
        {
            person.put("name", name);
            person.put("birthDate", birthDate);
        }
        return person;
    }

    /**
     * Persons of a row: pairs of type and ID, with the accountable role.
     *
     * @param pairs the types and IDs
     * @return the persons
     */
    private static List<Object> persons(String... pairs)
    {
        List<Object> persons = new java.util.ArrayList<>();
        for (int i = 0; i < pairs.length; i += 2)
        {
            persons.add(Map.of("type", pairs[i], "id", pairs[i + 1]));
        }
        persons.add(Map.of("type", "accountable",
                "id", "Example Health / privacy office"));
        return persons;
    }

    /**
     * A row.
     *
     * @param seq     the event's number in its chain
     * @param stage   the stage that recorded it
     * @param event   the event
     * @param kind    its kind
     * @param people  whom its records are about
     * @param persons who handled or viewed them
     * @return the row
     */
    private static Map<String, Object> row(int seq, String stage, String event,
            String kind, List<Map<String, Object>> people,
            List<Object> persons)
    {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("at", "2026-12-21T10:00:0" + seq + "Z");
        row.put("stage", stage);
        row.put("event", event);
        row.put("kind", kind);
        row.put("persons", persons);
        if ("disclosed".equals(kind))
        {
            row.put("purpose", "TREAT");
        }
        row.put("subject", people.isEmpty() ? "unresolved"
                : Map.of("people", people));
        boolean resolved = !people.isEmpty();
        row.put("types", resolved ? List.of("ccda:34133-9") : List.of());
        row.put("categories", List.of());
        row.put("origin", resolved ? Map.of("intake", "ccda_push",
                "format", "ccda", "landedAt", "2026-12-21T09:59:00Z")
                : Map.of());
        row.put("item", "0193f0a0-1111-7000-8000-00000000000" + seq);
        Map<String, Object> record = new LinkedHashMap<>();
        record.put("stage", "split");
        record.put("item", row.get("item"));
        record.put("seq", 3L);
        record.put("record", "r-" + seq);
        record.put("generation", 1);
        row.put("records", resolved ? List.of(record) : List.of());
        row.put("chain", CHAIN);
        row.put("eventSeq", (long) seq);
        row.put("hash", "ab".repeat(32));
        return row;
    }

    /**
     * A row naming two people gives two events, one patient each, with
     * distinct, stable IDs; an unresolved row gives one, with no patient.
     */
    @Test
    void givesOneEventAPersonAndOneForAnUnresolvedRow()
    {
        List<Map<String, Object>> rows = rows();
        List<Map<String, Object>> two = BalpForm.events(rows.get(0));
        assertThat(two).hasSize(2);
        assertThat(two.get(0).get("id")).isNotEqualTo(two.get(1).get("id"))
                .isEqualTo(BalpForm.events(rows.get(0)).get(0).get("id"));
        assertThat(patients(two.get(0))).hasSize(1);
        assertThat(two.get(0).toString()).contains("998991", "Alice Newman")
                .doesNotContain("B-17");
        assertThat(two.get(1).toString()).contains("B-17")
                .doesNotContain("998991");
        List<Map<String, Object>> unresolved = BalpForm.events(rows.get(5));
        assertThat(unresolved).hasSize(1);
        assertThat(patients(unresolved.get(0))).isEmpty();
        assertThat(unresolved.get(0).get("outcome")).isEqualTo("4");
    }

    /**
     * Each kind has its event type, ISO 21089 subtype and action: a
     * disclosure an Export, a purge a destruction, a stage's handling by
     * the stage.
     */
    @Test
    void eachKindHasItsTypeSubtypeAndAction()
    {
        List<Map<String, Object>> rows = rows();
        assertThat(summary(rows.get(0))).isEqualTo("110110 extract E");
        assertThat(summary(rows.get(1))).isEqualTo("110110 access R");
        assertThat(summary(rows.get(2))).isEqualTo("110106 disclose R");
        assertThat(summary(rows.get(3))).isEqualTo("110110 destroy D");
        assertThat(summary(rows.get(4))).isEqualTo("110110 amend U");
        assertThat(BalpForm.lifecycle("handled", "stage.item_completed",
                "landing")).isEqualTo("receive");
        assertThat(BalpForm.lifecycle("handled", "x", "convert"))
                .isEqualTo("transform");
    }

    /**
     * The agents: the requester asked, the approver didn't and verified,
     * the stage is an application, the accountable role the custodian;
     * on a disclosure the reader asked and is the destination, the stage
     * the source.
     */
    @Test
    void agentsSayWhoAskedAndTheirPart()
    {
        List<Map<String, Object>> rows = rows();
        assertThat(agents(rows.get(1))).containsExactly(
                "IRCP dana true", "verifier quinn false",
                "110150 transform false",
                "custodian Example Health / privacy office false");
        assertThat(agents(rows.get(2))).containsExactly(
                "110152 fhir-loader true", "110153 transform false",
                "custodian Example Health / privacy office false");
        assertThat(agents(rows.get(3))).first().isEqualTo("AGNT ops true");
        assertThat(BalpForm.events(rows.get(2)).get(0).get("purposeOfEvent")
                .toString()).contains("v3-ActReason", "TREAT");
    }

    /**
     * A patient's identifier whose system is a URI is the reference's; one
     * whose system isn't (a CSV column's configured name) gives the
     * reference its value alone, and a detail its system and value; and
     * the birth date a detail; records, their origin and the journal's
     * event are entities too.
     */
    @Test
    @SuppressWarnings("unchecked")
    void entitiesNameThePatientRecordsOriginAndJournalEvent()
    {
        List<Map<String, Object>> rows = rows();
        Map<String, Object> alice = patients(BalpForm.events(rows.get(1))
                .get(0)).get(0);
        Map<String, Object> what = (Map<String, Object>) alice.get("what");
        assertThat(what.get("identifier")).isEqualTo(Map.of(
                "system", "urn:oid:2.16.840.1.113883.19.5",
                "value", "998991"));
        assertThat(what.get("display")).isEqualTo("Alice Newman");
        assertThat(alice.get("detail").toString()).contains("1970-05-01");
        Map<String, Object> bob = patients(BalpForm.events(rows.get(0))
                .get(1)).get(0);
        assertThat(((Map<String, Object>) bob.get("what"))
                .get("identifier")).isEqualTo(Map.of("value", "B-17"));
        assertThat(bob.get("detail").toString()).contains("mrn|B-17");
        String entities = BalpForm.events(rows.get(1)).get(0).get("entity")
                .toString();
        assertThat(entities).contains("sid/record", "r-2", "ccda_push",
                "ccda:34133-9", "sid/audit-event", CHAIN + "/2",
                "control.access_log");
    }

    /**
     * An event's patient entities.
     *
     * @param event the event
     * @return the entities whose role is Patient
     */
    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> patients(Map<String, Object> event)
    {
        return ((List<Map<String, Object>>) event.get("entity")).stream()
                .filter(entity -> entity.get("role") instanceof Map<?, ?> role
                        && "1".equals(role.get("code")))
                .toList();
    }

    /**
     * A row's first event's type code, subtype code and action.
     *
     * @param row the row
     * @return them, a space between
     */
    @SuppressWarnings("unchecked")
    private static String summary(Map<String, Object> row)
    {
        Map<String, Object> event = BalpForm.events(row).get(0);
        Map<String, Object> type = (Map<String, Object>) event.get("type");
        Map<String, Object> subtype = ((List<Map<String, Object>>) event
                .get("subtype")).get(0);
        return type.get("code") + " " + subtype.get("code") + " "
                + event.get("action");
    }

    /**
     * A row's first event's agents.
     *
     * @param row the row
     * @return each agent's type code, who and whether it asked
     */
    @SuppressWarnings("unchecked")
    private static List<String> agents(Map<String, Object> row)
    {
        return ((List<Map<String, Object>>) BalpForm.events(row).get(0)
                .get("agent")).stream().map(agent ->
                {
                    Map<String, Object> type = (Map<String, Object>) agent
                            .get("type");
                    Map<String, Object> coding = ((List<Map<String, Object>>)
                            type.get("coding")).get(0);
                    Map<String, Object> who = (Map<String, Object>) agent
                            .get("who");
                    return coding.get("code") + " " + who.get("display") + " "
                            + agent.get("requestor");
                }).toList();
    }
}
