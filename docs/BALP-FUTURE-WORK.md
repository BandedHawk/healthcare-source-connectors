# Strict IHE BALP conformance for the access log: the work, for a future project

> **Future work, not part of this project.** The access log gives FHIR R4 AuditEvents after IHE Basic Audit Log
> Patterns (BALP), `--form balp` ([ACCESS-LOG.md](ACCESS-LOG.md) §6.2, DESIGN.md (jt)), checked by the HL7
> validator against BALP 1.1.4. They follow BALP's patterns but **claim none of its profiles**, because the pipeline
> can't meet them truthfully today. This document hands the rest to the team that will take it on: what a buyer may
> ask for, what exists, every stream of effort, and what is already known. It follows the shape of
> [HL7V2-FUTURE-WORK.md](HL7V2-FUTURE-WORK.md).

## 1. The goal

Buyers in the EU whose systems fall under the European Health Data Space (Regulation (EU) 2025/327) must keep the
log of Annex II point 3.2 in an EHR system's European logging component. It applies from 2029 or 2031, by the
category of data (Art. 105). Xt-EHR D8.2 (2026-05-19, §5.1.8–§5.1.13) proposes how that component is tested:

- IHE ATNA audit events;
- an Audit Record Repository with Retrieve ATNA Audit Event, for review;
- IHE BALP as the log's format, a SHOULD.

A buyer, its health data access service or a conformity assessment may therefore ask for more than this project
gives: AuditEvents that **claim and meet** BALP's profiles, sent as a standing feed to an Audit Record Repository
rather than given as a sealed file on request.

Whether any of it is owed turns first on whether the pipeline is an EHR system under EHDS for the buyer in question,
which is a question for counsel (ACCESS-LOG.md §9, question 4). If it is not, the present form is good practice and
nothing here is owed.

## 2. What exists, and what this project leaves

| Exists | Doesn't |
|---|---|
| The access log of a patient, or of a span with four eyes, as FHIR R4 AuditEvents, one a person an event, with stable IDs (`BalpForm`) | A claim to any BALP profile (`meta.profile`) |
| BALP's patterns: the patient a Person in the role Patient, each record a Domain Resource, each person or system an agent saying whether it asked, a disclosure an Export with ISO 21089's `disclose`, the stage's workload both agent and source observer | The `rest` event type, a RESTful interaction as subtype, and the client and server agents that BALP's Patient profiles require |
| The HL7 validator, offline, against R4 and BALP 1.1.4 (`BalpFormConformanceTest`, opt-in): no error as given; on copies claiming the nearest profile, errors only of the kinds in this table | Each agent's network address: the audit journal records none, for the control API's callers, gold's readers or the stages |
| Several records one event covers, each an entity | BALP's single `data` entity an event |
| The log sealed to a named person's key and given on request (CLI or control API), the run itself audited (`access_log.produced`) | A standing feed: the log is a view made when asked for, not a stream of events sent as they happen |
| The journal's own events exported over OTLP to the buyer's SIEM (ACCESS-LOG.md §6.4) | An ATNA transport (Record Audit Event, ITI-20) or a FHIR AuditEvent feed to an Audit Record Repository, and Retrieve ATNA Audit Event (ITI-81) |
| The PHIPA form (JSON lines), which s. 10.1 asks for in substance, not in format | Testing against the EHDS harmonised components' common specifications, which the Commission is to adopt by implementing acts (not yet seen) |

## 3. The streams of work

Each stream says what it needs first and its rough size (S: weeks, M: one to three months, L: more, for one team).

### 3.1 Record where each request came from (M)

BALP gives every agent a `network` address. The control API would record the caller's address in its audit event,
through the gateway's forwarded headers only from a trusted gateway (security/CONTROL-API-DEPLOYMENT.md §2). Gold's readers
would record theirs in `reader.*` events, and each stage its pod's or service's address.

- **Needs first:** a decision on what the address is (client, gateway or both), and whether it is personal data
  with a retention of its own; AUDIT-EVENTS.md and RETENTION.md updated.
- **Watch:** the journal holds no PHI by design (AUDIT-EVENTS.md §1). An address is not PHI, but it may identify a
  person, so the privacy review should look at it.

### 3.2 Claim the profiles where they are true (S to M)

BALP's Patient profiles (`PatientRead`, `PatientQuery`, `PatientCreate`, `PatientUpdate`, `PatientDelete`) describe
FHIR RESTful interactions. The pipeline has none today: the control API is HTTPS but not a FHIR API, and a stage's
handling is not a request at all. Three ways on, not exclusive:

- **Claim a Patient profile only for a real FHIR interaction,** such as a FHIR façade over gold if one is ever built,
  or a reader's FHIR read.
- **Publish the product's own profile,** derived from AuditEvent with BALP's patterns as constraints, in the
  product's FHIR package (`com.smiledigitalhealth.sdh`, TRANSFORM-PROVENANCE.md), so each event can claim a profile
  that it meets and a validator can check.
- **Ask IHE (the ITI committee) or Xt-EHR** which pattern fits an integration pipeline's processing, and follow
  their answer.

Either way: an event covering several records split into one event a record, if the profile keeps BALP's single
`data` entity; and `PrivacyDisclosure.Source` claimed for gold's readers once 3.1 gives them addresses.

### 3.3 Send the log as a logging component would (M to L)

A standing feed of AuditEvents to the buyer's Audit Record Repository, by ATNA (ITI-20, syslog over TLS) or as
FHIR, with the repository answering Retrieve ATNA Audit Event (ITI-81) for review.

- **The hard part:** these events name patients. Today the log is never at rest outside the pipeline except sealed
  to one person. A feed would put PHI in the buyer's repository continuously, which needs its own transport keys,
  delivery guarantees (no lost or repeated event), back-pressure, and a decision on what a failed delivery does to
  the stage.
- **Needs first:** 3.2, and the buyer's repository to test against; the Audit Record Repository is the buyer's, not
  the product's.

### 3.4 Follow the specifications as they settle (ongoing)

The Commission's implementing acts for the harmonised components, the logging component among them, and Xt-EHR's
final test specifications may name a format, a BALP release or a transport, and may change what is owed. BALP itself
moves: 1.1.4 requires a RESTful subtype on Read and Update, which 1.1.0 did not.

### 3.5 Check conformance in every release (S)

`BalpFormConformanceTest` is opt-in today, run with the WSTL set kit's validator and the BALP package from the FHIR
cache. A release would run it with the package pinned and keep its report in the release evidence
(`scripts/release-evidence.py`).

## 4. Decisions for whoever takes it on

1. **Owed or good practice?** Counsel, per buyer and member state (ACCESS-LOG.md §9, question 4).
2. **Which consumers:** a health data access service (EHDS Art. 9), a member state's Audit Record Repository, a
   conformity assessment, or the buyer's own review tools. Each may want a different transport.
3. **The product's own profile, or BALP's only** (3.2).
4. **Whether a feed of PHI-bearing events is acceptable** at all, against the design that keeps the journal free of
   PHI and gives the log only sealed, on request (3.3).

## 5. Where the pieces are

- `connector-core/src/main/java/com/sdh/healthcare/connector/core/audit/BalpForm.java`: the mapping.
- `connector-core/src/test/java/com/sdh/healthcare/connector/core/audit/BalpFormConformanceTest.java`: the
  validator check, its list of allowed gaps (`GAPS`), and how to run it.
- [ACCESS-LOG.md](ACCESS-LOG.md) §6.2 (the mapping and the gaps), §9 (limits and counsel's questions).
- [security/AUDIT-EVENTS.md](security/AUDIT-EVENTS.md): the journal's events and attributes, where 3.1 adds
  addresses.
- [security/KNOWN-GAPS.md](security/KNOWN-GAPS.md) §5: this work, as a future project.
