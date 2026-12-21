/*
 * Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.
 *
 * Proprietary and confidential. Use is subject to the terms in the LICENSE file
 * in the root of this project.
 */
package com.sdh.healthcare.connector.core.audit;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * The access log's BALP form (ACCESS-LOG.md §6.2, AL5): each row of an
 * {@link AccessLogView} as FHIR R4 AuditEvents following IHE Basic Audit
 * Log Patterns (BALP 1.1), one for each person the row names, or one with
 * no patient for an unresolved row, so a log holds one patient an event.
 * <p>
 * The events follow BALP's patterns: the patient an entity of type Person
 * and role Patient, each record a System Object in the role of a Domain
 * Resource, each person or system an agent with its part and whether it
 * asked, the stage that recorded the event the source's observer, a
 * disclosure an Export with ISO 21089's {@code disclose}. They claim none
 * of BALP's profiles: those are for RESTful interactions and disclosures
 * across a network, and need {@code type} {@code rest} and each agent's
 * network address, which a stage's handling has not and the journal never
 * records. What each would lack is checked by {@code BalpFormConformanceTest}
 * and listed in ACCESS-LOG.md §6.2.
 *
 * @author Jonas Barnett
 * @since 0.1.0
 */
public final class BalpForm
{

    /** The product's base for the systems of its own identifiers. */
    static final String SID =
            "https://www.smiledigitalhealth.com/fhir/sdh/sid/";

    /** DICOM's codes for the event and the agents' parts. */
    static final String DCM = "http://dicom.nema.org/resources/ontology/DCM";

    /** ISO 21089's record lifecycle events, BALP's subtypes. */
    static final String LIFECYCLE =
            "http://terminology.hl7.org/CodeSystem/iso-21089-lifecycle";

    /** The kinds of an entity: a person or a system object. */
    static final String ENTITY_TYPE =
            "http://terminology.hl7.org/CodeSystem/audit-entity-type";

    /** An entity's role: the patient, or a domain resource. */
    static final String OBJECT_ROLE =
            "http://terminology.hl7.org/CodeSystem/object-role";

    /** A person's part in an act, for one who looked or was shown. */
    static final String PARTICIPATION =
            "http://terminology.hl7.org/CodeSystem/v3-ParticipationType";

    /** A role's class, for one acting for the buyer. */
    static final String ROLE_CLASS =
            "http://terminology.hl7.org/CodeSystem/v3-RoleClass";

    /** Provenance's parts: the custodian and a verifier. */
    static final String PROVENANCE =
            "http://terminology.hl7.org/CodeSystem/provenance-participant-type";

    /** The kinds of an audit source. */
    static final String SOURCE_TYPE =
            "http://terminology.hl7.org/CodeSystem/security-source-type";

    /** HL7's purposes of use, as a reader gives its purpose. */
    static final String ACT_REASON =
            "http://terminology.hl7.org/CodeSystem/v3-ActReason";

    /** A purpose given as an HL7 code, such as {@code TREAT}. */
    private static final Pattern CODE = Pattern.compile("[A-Z][A-Z-]{1,19}");

    /** An absolute URI, as an Identifier's system must be. */
    private static final Pattern URI =
            Pattern.compile("[A-Za-z][A-Za-z0-9+.-]*:\\S+");

    /** Not made: static methods only. */
    private BalpForm()
    {
    }

    /**
     * A row's AuditEvents: one for each person it names, or one with no
     * patient if it is unresolved.
     *
     * @param row the row, as {@link AccessLogView} gives it
     * @return the events' JSON objects
     */
    public static List<Map<String, Object>> events(Map<String, Object> row)
    {
        List<Map<String, Object>> events = new ArrayList<>();
        List<Map<String, Object>> people = people(row.get("subject"));
        if (people.isEmpty())
        {
            events.add(event(row, null, 0));
        }
        for (int i = 0; i < people.size(); i++)
        {
            events.add(event(row, people.get(i), i));
        }
        return events;
    }

    /**
     * The people of a row's subject.
     *
     * @param subject the row's subject: its people, or unresolved
     * @return the people; empty if unresolved
     */
    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> people(Object subject)
    {
        if (subject instanceof Map<?, ?> map
                && map.get("people") instanceof List<?> people)
        {
            return (List<Map<String, Object>>) people;
        }
        return List.of();
    }

    /**
     * One AuditEvent.
     *
     * @param row    the row
     * @param person the patient; null if the row is unresolved
     * @param index  the person's place in the row
     * @return the event
     */
    private static Map<String, Object> event(Map<String, Object> row,
            Map<String, Object> person, int index)
    {
        String kind = (String) row.get("kind");
        String name = AccessLogView.bare((String) row.get("event"));
        String lifecycle = lifecycle(kind, name, (String) row.get("stage"));
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("resourceType", "AuditEvent");
        event.put("id", UUID.nameUUIDFromBytes((row.get("chain") + ":"
                + row.get("eventSeq") + ":" + index)
                .getBytes(StandardCharsets.UTF_8)).toString());
        event.put("type", "disclosed".equals(kind)
                ? coding(DCM, "110106", "Export")
                : coding(DCM, "110110", "Patient Record"));
        event.put("subtype", List.of(coding(LIFECYCLE, lifecycle, null)));
        event.put("action", action(kind, lifecycle));
        event.put("recorded", row.get("at"));
        event.put("outcome", name != null && name.endsWith("failed")
                ? "4" : "0");
        if (row.get("purpose") instanceof String purpose)
        {
            event.put("purposeOfEvent", List.of(CODE.matcher(purpose)
                    .matches() ? concept(coding(ACT_REASON, purpose, null))
                            : Map.of("text", purpose)));
        }
        event.put("agent", agents(row, kind));
        event.put("source", source((String) row.get("stage"),
                workload(row)));
        List<Object> entities = new ArrayList<>();
        if (person != null)
        {
            entities.add(patient(person));
        }
        entities.addAll(records(row));
        Map<String, Object> described = described(row);
        if (described != null)
        {
            entities.add(described);
        }
        entities.add(journal(row));
        event.put("entity", entities);
        return event;
    }

    /**
     * The record lifecycle event a row is (ISO 21089).
     *
     * @param kind  the row's kind
     * @param name  the audit event
     * @param stage the stage that recorded it
     * @return {@code access} for a view, {@code disclose}, {@code destroy}
     *         for a purge or erasure, {@code amend} for another change, and
     *         for a stage's handling {@code receive} at landing,
     *         {@code extract} at split, {@code transform} at convert and
     *         transform, {@code transmit} elsewhere
     */
    static String lifecycle(String kind, String name, String stage)
    {
        switch (kind)
        {
            case "viewed":
                return "access";
            case "disclosed":
                return "disclose";
            case "modified":
                return name.equals("data.purged") || name.contains("erase")
                        ? "destroy" : "amend";
            default:
                break;
        }
        if (stage == null)
        {
            return "transmit";
        }
        return switch (stage)
        {
            case "landing" -> "receive";
            case "split" -> "extract";
            case "convert", "transform" -> "transform";
            default -> "transmit";
        };
    }

    /**
     * The event's action.
     *
     * @param kind      the row's kind
     * @param lifecycle its lifecycle event
     * @return R for a view or disclosure, D for a destruction, U for
     *         another change, E for a stage's handling
     */
    private static String action(String kind, String lifecycle)
    {
        return switch (kind)
        {
            case "viewed", "disclosed" -> "R";
            case "modified" -> "destroy".equals(lifecycle) ? "D" : "U";
            default -> "E";
        };
    }

    /**
     * The agents: each person or system the row names, with its part and
     * whether it asked. A requester asked; an operator asked unless a
     * requester is named; a reader asked for what was disclosed to it.
     *
     * @param row  the row
     * @param kind its kind
     * @return the agents
     */
    @SuppressWarnings("unchecked")
    private static List<Object> agents(Map<String, Object> row, String kind)
    {
        List<Map<String, Object>> persons = row.get("persons")
                instanceof List<?> list ? (List<Map<String, Object>>) list
                        : List.of();
        boolean requester = persons.stream()
                .anyMatch(each -> "requester".equals(each.get("type")));
        boolean looked = "viewed".equals(kind) || "disclosed".equals(kind);
        List<Object> agents = new ArrayList<>();
        for (Map<String, Object> person : persons)
        {
            String type = (String) person.get("type");
            String id = (String) person.get("id");
            Map<String, Object> agent = new LinkedHashMap<>();
            switch (type)
            {
                case "stage":
                    agent.put("type", concept("disclosed".equals(kind)
                            ? coding(DCM, "110153", "Source Role ID")
                            : coding(DCM, "110150", "Application")));
                    agent.put("who", reference("workload", id));
                    agent.put("requestor", false);
                    break;
                case "reader":
                    agent.put("type", concept(coding(DCM, "110152",
                            "Destination Role ID")));
                    agent.put("who", reference("reader", id));
                    agent.put("requestor", true);
                    break;
                case "approver":
                    agent.put("type", concept(coding(PROVENANCE, "verifier",
                            "Verifier")));
                    agent.put("who", reference("person", id));
                    agent.put("requestor", false);
                    break;
                case "accountable":
                    agent.put("type", concept(coding(PROVENANCE,
                            "custodian", "Custodian")));
                    agent.put("who", Map.of("display", id));
                    agent.put("requestor", false);
                    break;
                default:
                    agent.put("type", concept(looked
                            ? coding(PARTICIPATION, "IRCP",
                                    "information recipient")
                            : coding(ROLE_CLASS, "AGNT", "agent")));
                    agent.put("who", reference("person", id));
                    agent.put("requestor", "requester".equals(type)
                            || !requester);
                    break;
            }
            agents.add(agent);
        }
        return agents;
    }

    /**
     * The workload of the stage that recorded a row's event: the stage
     * person the row names.
     *
     * @param row the row
     * @return its ID; null if the row names none
     */
    @SuppressWarnings("unchecked")
    private static String workload(Map<String, Object> row)
    {
        if (row.get("persons") instanceof List<?> persons)
        {
            for (Map<String, Object> person
                    : (List<Map<String, Object>>) persons)
            {
                if ("stage".equals(person.get("type")))
                {
                    return (String) person.get("id");
                }
            }
        }
        return null;
    }

    /**
     * The event's source: the stage that recorded it, its workload the
     * observer, the same reference as its agent's (BALP's
     * {@code val-audit-source}).
     *
     * @param stage    the stage
     * @param workload its workload; null to name the stage
     * @return the source
     */
    private static Map<String, Object> source(String stage, String workload)
    {
        Map<String, Object> source = new LinkedHashMap<>();
        source.put("site", stage);
        source.put("observer", reference("workload",
                workload != null ? workload : stage));
        source.put("type", List.of(coding(SOURCE_TYPE, "4",
                "Application Server")));
        return source;
    }

    /**
     * The patient's entity: their first identifier as the reference's,
     * with its system only if that is a URI; their name as its display;
     * every other identifier, the first as {@code system|value} if its
     * system isn't a URI, and their birth date as details.
     *
     * @param person the person, as the row gives them
     * @return the entity
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> patient(Map<String, Object> person)
    {
        List<Map<String, Object>> identifiers = person.get("identifiers")
                instanceof List<?> list ? (List<Map<String, Object>>) list
                        : List.of();
        Map<String, Object> what = new LinkedHashMap<>();
        List<Object> details = new ArrayList<>();
        for (Map<String, Object> identifier : identifiers)
        {
            String system = (String) identifier.get("system");
            String value = (String) identifier.get("value");
            boolean uri = system != null && URI.matcher(system).matches();
            boolean bare = system == null || system.isEmpty();
            if (!what.containsKey("identifier"))
            {
                Map<String, Object> first = new LinkedHashMap<>();
                if (uri)
                {
                    first.put("system", system);
                }
                first.put("value", value);
                what.put("identifier", first);
                if (uri || bare)
                {
                    continue;
                }
            }
            details.add(detail("identifier", bare ? value
                    : system + "|" + value));
        }
        if (person.get("name") instanceof String name)
        {
            what.put("display", name);
        }
        if (person.get("birthDate") instanceof String born)
        {
            details.add(detail("birthDate", born));
        }
        Map<String, Object> entity = new LinkedHashMap<>();
        entity.put("what", what);
        entity.put("type", coding(ENTITY_TYPE, "1", "Person"));
        entity.put("role", coding(OBJECT_ROLE, "1", "Patient"));
        if (!details.isEmpty())
        {
            entity.put("detail", details);
        }
        return entity;
    }

    /**
     * An entity for each record the event covers: its ID, or its item and
     * number where it has none, with the stage, item, number and
     * generation as details.
     *
     * @param row the row
     * @return the entities
     */
    @SuppressWarnings("unchecked")
    private static List<Object> records(Map<String, Object> row)
    {
        List<Object> entities = new ArrayList<>();
        if (!(row.get("records") instanceof List<?> records))
        {
            return entities;
        }
        for (Map<String, Object> record : (List<Map<String, Object>>) records)
        {
            Object id = record.get("record");
            Map<String, Object> entity = new LinkedHashMap<>();
            entity.put("what", reference("record", id != null
                    ? id.toString()
                    : record.get("item") + "/" + record.get("seq")));
            entity.put("type", coding(ENTITY_TYPE, "2", "System Object"));
            entity.put("role", coding(OBJECT_ROLE, "4", "Domain Resource"));
            List<Object> details = new ArrayList<>();
            for (String field : List.of("stage", "item", "seq", "generation"))
            {
                if (record.get(field) != null)
                {
                    details.add(detail(field, record.get(field).toString()));
                }
            }
            entity.put("detail", details);
            entities.add(entity);
        }
        return entities;
    }

    /**
     * An entity describing the covered records together, of type Other so
     * as not to be taken for a record: their origin
     * (intake, format, when landed), types of information and categories
     * of data. Null if the row has none, as an unresolved row.
     *
     * @param row the row
     * @return the entity; null if nothing describes the records
     */
    private static Map<String, Object> described(Map<String, Object> row)
    {
        List<Object> details = new ArrayList<>();
        if (row.get("origin") instanceof Map<?, ?> origin)
        {
            for (String field : List.of("intake", "format", "landedAt"))
            {
                if (origin.get(field) != null)
                {
                    details.add(detail(field, origin.get(field).toString()));
                }
            }
        }
        for (String field : List.of("types", "categories"))
        {
            if (row.get(field) instanceof List<?> values)
            {
                for (Object value : values)
                {
                    details.add(detail(field.equals("types") ? "type"
                            : "category", value.toString()));
                }
            }
        }
        if (details.isEmpty())
        {
            return null;
        }
        Map<String, Object> entity = new LinkedHashMap<>();
        entity.put("type", coding(ENTITY_TYPE, "4", "Other"));
        entity.put("description", "The covered records: their origin, types"
                + " of information and categories of data");
        entity.put("detail", details);
        return entity;
    }

    /**
     * The journal's event the row is, of type Other: its chain and number,
     * as the
     * reference, which {@code audit-verify} checks; its name, hash, and
     * the item, number and record it names.
     *
     * @param row the row
     * @return the entity
     */
    private static Map<String, Object> journal(Map<String, Object> row)
    {
        Map<String, Object> entity = new LinkedHashMap<>();
        entity.put("what", reference("audit-event", row.get("chain") + "/"
                + row.get("eventSeq")));
        entity.put("type", coding(ENTITY_TYPE, "4", "Other"));
        entity.put("description", "The journal's event");
        List<Object> details = new ArrayList<>();
        for (String field : List.of("event", "hash", "item", "seq", "record"))
        {
            if (row.get(field) != null)
            {
                details.add(detail(field, row.get(field).toString()));
            }
        }
        entity.put("detail", details);
        return entity;
    }

    /**
     * A reference by identifier, in one of the product's systems.
     *
     * @param kind  the system's last part
     * @param value the identifier
     * @return the reference, with the identifier as its display
     */
    private static Map<String, Object> reference(String kind, String value)
    {
        Map<String, Object> identifier = new LinkedHashMap<>();
        identifier.put("system", SID + kind);
        identifier.put("value", value);
        Map<String, Object> reference = new LinkedHashMap<>();
        reference.put("identifier", identifier);
        reference.put("display", value);
        return reference;
    }

    /**
     * An entity's detail.
     *
     * @param type  its name
     * @param value its value
     * @return the detail
     */
    private static Map<String, Object> detail(String type, String value)
    {
        Map<String, Object> detail = new LinkedHashMap<>();
        detail.put("type", type);
        detail.put("valueString", value);
        return detail;
    }

    /**
     * A coding.
     *
     * @param system  its system
     * @param code    its code
     * @param display its display; null for none
     * @return the coding
     */
    private static Map<String, Object> coding(String system, String code,
            String display)
    {
        Map<String, Object> coding = new LinkedHashMap<>();
        coding.put("system", system);
        coding.put("code", code);
        if (display != null)
        {
            coding.put("display", display);
        }
        return coding;
    }

    /**
     * A concept of one coding.
     *
     * @param coding the coding
     * @return the concept
     */
    private static Map<String, Object> concept(Map<String, Object> coding)
    {
        return Map.of("coding", List.of(coding));
    }
}
