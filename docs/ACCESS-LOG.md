# The access log: PHIPA s. 10.1 and EHDS Annex II from the audit journal

Status: **Proposed 2026-12-16; §3 items 1 to 3 decided by the user the same day ("Confirm all three")**
(DESIGN.md (jf)). **AL1 to AL6 built 2026-12-21** (DESIGN.md (jp), (jq), (jr), (js), (jt), (ju)); the sandbox run
passed 2026-12-21 (§10); on AWS the lookup was too slow at size (2026-12-27), and a faster one is
built in part, not yet run there ([ACCESS-LOG-SPEED.md](ACCESS-LOG-SPEED.md)). Written after the user's "Design the view". It follows
from the comparison of the Smile CDR pipeline with this one (outside the repository,
`~/Projects/smile-cdr-pipeline-comparison.md`, §5a and §5b).

**This is an engineering design, not legal advice:** counsel decides the readings in
§2 and §9.

## Contents

1. [Why](#1-why)
2. [What the rules ask](#2-what-the-rules-ask)
3. [Decisions proposed](#3-decisions-proposed)
4. [What counts as an instance](#4-what-counts-as-an-instance)
5. [The subject register](#5-the-subject-register)
6. [Producing the log](#6-producing-the-log)
7. [Retention, purge and erasure](#7-retention-purge-and-erasure)
8. [Turning it on: the jurisdiction setting](#8-turning-it-on-the-jurisdiction-setting)
9. [Limits and open questions](#9-limits-and-open-questions)
10. [Order of building and tests](#10-order-of-building-and-tests)

## 1. Why

Two rules ask for an access log that names the patient each access was about.

- **Ontario, PHIPA s. 10.1:** enacted in 2020 and **not yet proclaimed** (e-Laws, current to 2026-11-27). Its
  regulations haven't been made. It waits only on a proclamation, which can fix a date at short notice, so the
  access log is to be built ahead of it (user, 2026-12-16). e-Laws is checked at each release and quarterly, for the
  proclamation and for regulations under s. 10.1(4)(e), which could add to what the log must hold (HIPAA.md §8.6).
- **The EU, EHDS Annex II point 3.2:** the log an EHR system's European logging component keeps. It applies from
  2029 or 2031, by the category of data (Art. 105). Whether this pipeline is an EHR system turns on its intended
  use (the comparison's §5b).

What the pipeline has today, and where it stops:

- **The audit journal** (DESIGN.md §12.3) is hash-chained, sealed, archived to locked storage (jc) and checked by
  `audit-verify`. It holds **no PHI**, so no event names a patient, by design (AUDIT-EVENTS.md §1).
- **`patients`** finds a patient's records through the transform stage's patient index (ha). **`audit-find`** gives
  every journal event naming those items and records, sealed (jc). Together they are already an audit report for one
  individual (ONC § 170.315(d)(3)).
- **They stop in five places:**
  - **The patient is known only through gold.** Once retention removes gold's records and their index rows, the
    events about them can no longer be tied to anyone. The journal and its archive are kept longer: six years in
    the reference.
  - **Records that fail at split or convert never reach gold,** so nothing says whose they were.
  - **Events carry no category of data:** only an item's format, on some events.
  - **There is no log over a span,** the form the IPC asks for under s. 10.1(2). There is no review tool that
    meets Annex II point 3.3. The output isn't in a standard format (IHE BALP, which is FHIR AuditEvent).
  - **The stages' own handling is attributed to a workload identity, not a person.** Whether that is enough is a
    reading for counsel (§9).

## 2. What the rules ask

| | PHIPA s. 10.1(4) (custodian's log) | EHDS Annex II 3.2 (logging component) | Where the view gets it |
|---|---|---|---|
| When | every instance a record of PHI accessible by electronic means is "viewed, handled, modified or otherwise dealt with" | every access event or group of events | journal events naming an item or record (§4) |
| What | (a) the type of information | (c) the categories of data accessed | the subject register's categories (§5.3) |
| When it happened | (b) date and time | (d) time and date | the event's `at` |
| Who | (c) the identity of all persons | (a) the provider or other individuals; (b) the specific natural person | the event's principal; for a stage's own handling, the stage and the accountable role (§5.4) |
| Whose | (d) the individual the PHI relates to | (implied: the person whose data was accessed; Art. 9 gives it to them) | the subject register (§5) |
| Origin | | (e) the origin of the data | the item's intake, source reference hash and format (§5.3) |
| More | (e) anything prescribed | 3.3 review tools, or support for external ones; 3.4 retention and access rights by origin and category | §6.4, §7, §8 |
| Given to | the IPC, on request, even with PHI in it (s. 10.1(2)–(3)) | the health data access service, so a person can see it for at least 3 years (Art. 9) | the sealed view (§6) |

Xt-EHR D8.2 (2026-05-19, §5.1.8–§5.1.13) proposes the tests:

- IHE ATNA audit events;
- an Audit Record Repository with Retrieve Audit Message, for review;
- IHE BALP as the log's format, a SHOULD;
- retention as a checklist item.

## 3. Decisions proposed

Items 1 to 3 were decided by the user on 2026-12-16 ("Confirm all three"). Items 4 to 6 are Claude's choices, for
review.

1. **A subject register**, not resolution on demand alone (§5). For each record, the patient's identifiers are
   kept encrypted under a key-encryption key (KEK) of their own, for as long as the audit journal is kept. That is
   new PHI. But the log then stays complete after gold's retention, which a log meant for an IPC request years
   later needs.
2. **Read at each stage that can** (§5.2). The split stage reads the patient from the source form, so a record that
   fails at convert or transform still has its subject. The transform stage adds what the FHIR output names, from
   the pass the patient index already makes. A format with no reader gives `unresolved`.
3. **A jurisdiction setting**, `sdh.compliance.jurisdictions: [ontario-phipa, eu-ehds]`, beside the `hipaa`
   profile (§8). It turns the register on and adds compliance checks. Neither is on by default.
4. **The journal stays free of PHI.** The log is a view joined from the journal and the register when asked for,
   sealed to the caller and itself audited. Counsel must say whether a view made on demand meets s. 10.1(1)(a),
   which asks the custodian to "maintain" the log (§9).
5. **Two output forms** from one join: JSON lines in this document's schema (§6.2), and FHIR R4 AuditEvents after
   IHE BALP's patterns, one a line (as built in AL5, NDJSON rather than a Bundle, so that it is sealed in parts as
   the rows are, §6.2).
6. **Who may ask:**
   - **One patient:** `phi.export`, as `patients` and `audit-find` already need.
   - **A span** (the IPC's copy): `phi.export`, a ticket and **four eyes**, since it names every patient in the
     span.

## 4. What counts as an instance

Every journal event that names an item or a record is an instance about whoever that item or record concerns. An
item-level event, such as `stage.item_completed`, is a "group of events" (Annex II) that covers each of the item's
records, so it expands to their subjects. Events by kind:

| Kind | Events (AUDIT-EVENTS.md) | Who |
|---|---|---|
| **Handled** by the pipeline | `item.landed`, `item.split`, `batch.committed`, `stage.item_completed`, `record.failed`, `record.duplicate`, `stage.reprocessed`, `stage.records_recovered`, `failure.*` changes | the stage (§5.4); the operator for a `failure.*` change made by hand |
| **Viewed** by a person | `reader.record_read`, `admin.patients`, `admin.restore`, `control.*` sealed exports (`failures export`, `lineage`, `replay`, `shape`, `coverage`, `find-items`, `audit-find`, this view) | the principal or reader named, with `purpose` where the event has one |
| **Modified or removed** | `data.purged`, `stage.reprocess_queued`, an erasure (`control.erase`) | the requester and approver |
| **Disclosed** | `reader.record_read`, with the reader's purpose of use | the reader |

Events that name no item or record (leases, keys, settings, compliance) concern no individual and stay out of the
view. A sealed export that names many patients, such as `patients` with no identifiers or this view over a span, is
one instance for each subject it returned. Its event doesn't list them, so the view expands it from the run's own
register lookup (§6.3).

## 5. The subject register

### 5.1 What it holds

A table at each stage that reads subjects: split and transform (§5.2). The table is `<stage>_access_subjects`,
beside the stage's tables. Each row covers one record of one generation:

| Column | Holds |
|---|---|
| `item_id`, `seq`, `record_id`, `generation` | the record, as the journal names it |
| `stage` | `split` or `transform` |
| `subject_key` | an HMAC of each identifier (system and value; value alone), with the pipeline's ID key under the label `access-subject`, as the patient index's keys are (DESIGN.md §7.3). One row per identifier, so a lookup by patient is a key match |
| `subject` | the identifiers in full, with the patient's name and birth date where the form has them, **sealed under the register's own KEK** (`access-subjects-kek`), as stored records are (DESIGN.md §7.2) |
| `bdk_wrapped`, `kek_ref`, `subject_length` | the batch's data key, wrapped by `access-subjects-kek`, and the sealed subject's length |
| `types` | the type of information, not PHI: for C-CDA, the document's LOINC type and its sections' codes; for FHIR, the resource types; for CSV, the configured category; for X12, the transaction set |
| `categories` | `types` mapped to EHDS priority categories by a settings table (§5.3); `other` if none maps |
| `intake`, `format`, `landed_at` | the origin: the stage's namespace, the record's format, when its item landed; no PHI. `item_id` joins the landing ledger, which holds the source reference, so the register doesn't copy it |
| `written_at` | when the row was written |

It is written with the batch it describes, committed before the batch's records, as the patient index is (ha). A
committed record therefore always has its row. A batch that fails after leaves rows for records that don't exist;
the view keeps them, because the record was handled even though it wasn't stored.

The rows are partitioned by day, sorted by `subject_key`, with a bloom filter on it
in files of 10,000 rows or more.

### 5.2 Who reads the subject

| Stage | Reads | From |
|---|---|---|
| split | C-CDA `recordTarget/patientRole/id` (root and extension), `patient/name`, `patient/birthTime`; FHIR `Patient.identifier`, name and birth date in a Bundle (`PatientIdentifiers`); CSV the columns named by `sdh.stage.subject-columns`; X12 837 the subscriber's and patient's `NM1*IL` / `NM1*QC` `NM109` | the source form, with a streaming reader that stops after the header (C-CDA) or the subject's loops (X12), so the record isn't read twice whole |
| transform | every `Patient` in each FHIR output it stores, with `SubjectReader` (a second parse beside the patient index's, made only while the register is on); a failed record gets no row here, split's covering it | gold's form |

As `DocumentIdentity` (is) does, reading never fails a record. A subject that can't be read gives a row with no
`subject_key`, marked `unresolved`. Convert writes no rows: its records are split's records, same item and seq.
Where split and transform disagree (a mapping that adds an identifier), the view shows both.

### 5.3 Categories and origin

- **Type of information** (s. 10.1(4)(a); Annex II (c)). A table in settings maps the type each form gives to the
  EHDS priority categories of Art. 14(1). Defaults, for review:

  | Form's type | Category |
  |---|---|
  | LOINC 60591-5 (patient summary), 34133-9 (summary of episode note) | `patient-summary` |
  | 18842-5 (discharge summary) | `discharge-report` |
  | 11502-2 (laboratory report) | `medical-test-results` |
  | 18748-4 (diagnostic imaging study) | `medical-imaging` |
  | FHIR `MedicationRequest`, `MedicationDispense` | `e-prescription`, `e-dispensation` |
  | anything else | `other`, with the type itself |

  The unmapped type is kept as well, since PHIPA asks for the type, not the EHDS category.
- **Origin** (Annex II (e)): the intake's name, the item's source reference hash, its format and when it landed.
  The same values are in the landing ledger, so an origin always resolves to an arrival.

### 5.4 Persons, for the stages' own handling

A stage's handling is recorded under its workload identity (`split/<id>`, as the journal's chain names it). The
view adds the role the buyer names as accountable for the pipeline: `sdh.stage.access-log.accountable` at the
transform stage (a stage setting, since AL3 (jr), so its admin commands read it too), such as an organisation and role, never a person's name in settings. Whether PHIPA's "all persons" needs a named individual
for automated handling is for counsel (§9).

## 6. Producing the log

### 6.1 The operations

| | CLI (`sdh-admin`) | Control API | Permission |
|---|---|---|---|
| One patient | `access-log --patient [--from T --to T] [--archive] [--form phipa\|balp]`, with the key and identifiers on standard input, as `patients` takes them | `POST /access-log/patient` | `phi.export` |
| A span | `access-log --from T --to T --ticket <ref> [--archive] [--form …]`, at most 31 days, with the key alone on standard input | `POST /access-log/span`, with a ticket; **four eyes**: once approved, sealed to the requester's own key and held for them at `GET /operations/{id}/result` (DESIGN.md (js)) | `phi.export` |

The **transform stage's control API** answers for the whole pipeline (the command refuses at any other stage). As
built in AL3 (DESIGN.md (jr)):

- **The journals:** `sdh.stage.access-log.journals` maps each other stage to the schema its journal is in
  (`transform-application.yml` names landing's, split's and convert's); the stage's own is added. The reads go
  through a role of their own, `access_log_<p>`, which `deploy/reference/postgres-layout.sql` makes, marks
  `sdh:audit-reader` (a role comment), gives `USAGE` on those three schemas, and grants to the transform stage's
  role alone. Each stage, making its journal at start, grants `SELECT` on `sdh_audit_event` and `sdh_audit_chain`,
  never the seals, to each role given its schema that bears the mark (`AuditTables`). Nothing else of those schemas
  is reachable through it, and no other stage reads another's journal (`StageRolesIT`; IDENTITY.md §2.3). The
  journal holds no PHI.
- **The registers:** split's, `split_access_subjects`, is read in the transform source's namespace with
  `split_records`' ID key and the records KEK, as the stage already reads its source; its own in gold's namespace
  with gold's ID key. The Iceberg catalog was already readable by every stage.
- **The archive** (`--archive`): each stage's archive, read as `audit-find` reads it; the transform stage's role
  needs read access to the other stages' archive prefixes, which the reference IAM doesn't yet give (owed with the
  next AWS session).

Stages already read across schemas: each reads the next stage's registry, to resend lost item ends. This keeps one sealed answer and one audit event for one request,
where `audit-find` today is run stage by stage (HIPAA-OPERATIONS.md §4.1).

### 6.2 The join

1. **Subjects:**
   - For a patient: the identifiers' keys are matched in both registers, giving the patient's items and records.
   - For a span: every event in the span that names an item or record. Then that item's or record's register rows.
     As built (AL4): a first pass over the journals (and archives) gathers the items and records named, refused
     past 100,000 (give a shorter span); each register is then read from the day the oldest item named landed
     (DESIGN.md (li)), every day since, as it is sorted by key, not item, and the rows matched; a second pass gives each event its row, with everyone its records name, `unresolved` (no
     records, no origin) where no register holds them. The archive's chains still in the journal are skipped.
2. **Events:** `AuditTrail.find` for those items and records in each stage's journal (the existing `audit-find`),
   and with `--archive`, the archive's copies of events the journal no longer holds, 31 days a pass, as today.
3. **Rows:** one per instance per subject, in the JSON lines form:

   ```
   {"at":"…","stage":"convert","event":"sdh.audit.stage.item_completed","kind":"handled",
    "persons":[{"type":"stage","id":"convert/<id>"},{"type":"accountable","id":"<setting>"}],
    "purpose":"…",
    "subject":{"people":[{"identifiers":[{"system":"…","value":"…"}],"name":"…","birthDate":"…"}]} | "unresolved",
    "types":["ccda:…"],"categories":[…],"origin":{"intake":"…","format":"ccda","landedAt":"…"},
    "item":"…","seq":"3","record":"…",
    "records":[{"stage":"split","item":"…","seq":3,"record":"…","generation":1}, …],
    "chain":"…","eventSeq":42,"hash":"…"}
   ```

   As built (AL3): an event naming a record (`sdh.record_id`) covers that record, of the item it names (another
   item sent with the same content has the same record ID, and stands in only if no register holds the item's own;
   DESIGN.md (li)); one naming an item covers the
   patient's records in it, or the one numbered `sdh.seq` if it gives one. `records` lists them, each stage's row
   apart (split's and transform's IDs differ). `subject` names only the people looked for, never another person a
   shared item's records name. `event` is the name as the journal stores it, `sdh.audit.` before the catalogue's
   (security/AUDIT-EVENTS.md); `kind` is told from the catalogue's name: `disclosed` for `reader.*`, `modified` for
   purges, reprocessing and erasure, `viewed` for `admin.*`, `control.*` and `access_log.*`, and `handled`
   otherwise; `persons` adds the event's operator,
   requester, approver and reader. Without `--from`, the span starts a day before the patient's earliest record
   landed.

   Each row carries the event's chain, number and hash, so it can be checked against the journal or its archive
   with `audit-verify`.

   The BALP form (`--form balp`, AL5, DESIGN.md (jt)) gives FHIR R4 AuditEvents, one a line, after IHE BALP 1.1's
   patterns (`BalpForm`). A row naming several people gives one event each, so each event names one patient, as
   BALP's patient slice is one; an unresolved row gives one naming none. Each event's `id` is stable: a name-based
   UUID of its chain, number and person.

   | Element | From the row |
   |---|---|
   | `type` | DICOM `110106` Export for `disclosed`, else `110110` Patient Record |
   | `subtype` | ISO 21089 lifecycle: `access` (viewed), `disclose`, `destroy` (purge, erasure), `amend` (other changes); for handling `receive` (landing), `extract` (split), `transform` (convert, transform), `transmit` (elsewhere) |
   | `action` | `R` viewed or disclosed, `D` destroyed, `U` amended, `E` handled |
   | `outcome` | `4` for an event whose name ends in `failed`, else `0` |
   | `purposeOfEvent` | the purpose, a `v3-ActReason` coding when it is a code such as `TREAT`, else text |
   | `agent` | each person: requester and operator `IRCP` when looking, else `AGNT` (asked: the requester, or the operator if no requester); approver `verifier`; reader DICOM `110152` (asked); the stage's workload DICOM `110150` Application, or `110153` on a disclosure; the accountable role `custodian` |
   | `source` | the stage as `site`, its workload as `observer` (the same reference as its agent, as BALP's `val-audit-source` asks), type `4` Application Server |
   | `entity` | the patient (type `1` Person, role `1` Patient; `what` their first identifier, with its system if a URI, and name; other identifiers and birth date as details); each record (type `2`, role `4` Domain Resource, its stage, item, number and generation as details); the records' origin, types and categories (type `4` Other); the journal's event (type `4`, chain and number, name, hash) |

   The product's own identifiers use systems under `https://www.smiledigitalhealth.com/fhir/sdh/sid/` (`workload`,
   `person`, `reader`, `record`, `audit-event`).

   **What BALP's profiles would need that the pipeline lacks.** The events claim no BALP profile: its Patient
   profiles are for RESTful interactions and its PrivacyDisclosure ones for disclosures across a network. The HL7
   validator (`BalpFormConformanceTest`, offline, BALP 1.1.4 and 1.1.0 from the FHIR package cache) finds no error in the
   events as given. A copy claiming the profile nearest its kind (a view `PatientRead`, a change `PatientUpdate`, a
   destruction `PatientDelete`, a disclosure `PrivacyDisclosure.Source`) fails only on:
   - `type` fixed to `rest`, and a RESTful interaction as `subtype` (`delete` for `PatientDelete`; in 1.1.4 `read`
     and `update` too);
   - the `client` and `server` agents of a RESTful interaction;
   - each agent's `network` address, which the journal never records.

   An event covering more than one record also gives more than BALP's one `data` entity. A stage's handling has no
   nearest profile.
4. **Sealing:** parts of up to 4 MiB, sealed to the caller's key, as `patients` does (`ExportSealer`), with
   `sdh_part` and `sdh_last`.

### 6.3 Its own audit

Each run emits `access_log.produced`, with:

- `mode` (`patient` or `span`) and `outcome`;
- `count` (rows) and `rows` (distinct subjects);
- `recipient_key`, plus `ticket`, `requested_by` and `approved_by` for a span.

It names no patient, as every event. The subjects a run returned are written to the register under the run's
`operation_id`, so a later view shows "the privacy official viewed this patient's access log", which is itself an
instance about them.

As built (AL4, DESIGN.md (js)): the mode is the event's `kind`. Each run has an ID of its own (`run_id` in the
command's audit, `item_id` in `access_log.produced`), not the control API's operation ID, since the CLI has none;
the event repeats the operation ID, requester, approver, ticket and reason when given. The people shown are written
to the **transform stage's** register under the run's ID, a row a person, typed and formatted `access-log`, so a
later patient's log covers the event through the item, as any other, and shows it as `viewed`. A run at a stage
whose register isn't kept writes nothing, and the event still names the run. The rows are written after the parts
are sealed: a run that fails to write them fails, audited, its parts already given.

### 6.4 Review (s. 10.1(1)(b); Annex II 3.3)

The regulation will set how often. Until then, HIPAA-OPERATIONS.md §3 gains a quarterly review, the cadence a
vendor guide on s. 10.1 suggests. `access-log --review --from T --to T` (at most 92 days; `POST
/access-log/review`) runs it: one sealed summary of what a reviewer looks for, counts only, no patient. It needs
no second person, since it shows no one, and records no one as shown. A view is a row of kind `viewed` or
`disclosed`; its principals are the operator, requester and reader the event names.

- principals who viewed more than `--threshold` (default 50) distinct people in a UTC day;
- views with no purpose, ticket or debug case; with `--purposes TREAT,…`, views with another purpose; every
  purpose counted;
- views under a debug case naming no grant (a grant out of its window is refused by the debug access itself);
- break-glass declarations (`admin.break_glass`) and plaintext restores.

Each finding gives its count and up to 1,000 of its events, as `stage:chain:seq`, so the reviewer can follow one
with `audit-find` or `access-log --patient`. So that the review can see them, a log's rows carry the event's
`ticket`, debug `case` and `grant`, and `outcome` where it has them. Anything wider goes to
the buyer's SIEM: Annex II allows "external software for the same purposes", and the journal's OTLP export already
feeds one.

## 7. Retention, purge and erasure

- **Retention.**
  - The register is kept as long as the audit journal and its archive: unset, until removed by hand; or
    `sdh.access-log.retention`. Under the jurisdiction setting a set retention must be at least the archive's
    lock period, as its store gives it when the archive opens (check `access-log-retention`).
  - Rows are deleted by day, in the stage's table maintenance, only once the archive's retention has passed for
    that day.
  - Annex II 3.4 asks for retention by origin and category. The setting may give a period per category, the
    longest of which must still cover the journal.
- **Item purge** (RETENTION.md §2.4). A purge removes an item's data. By default it **keeps** the item's register
  rows under `ontario-phipa`, since the log must still say whose data was handled, purge included. Under
  `eu-ehds` alone it follows the buyer's erasure policy (`sdh.access-log.purge: keep | remove`, `keep` by
  default; `remove` is refused under `ontario-phipa`). Either way it is audited: `data.purged` names the
  register in `kept` when it was kept.
- **Erasure at the end of a contract** (RETENTION.md §6). `erase` at split and transform drops the register with
  the stage's tables. `access-subjects-kek` is destroyed with the rest, after the buyer has taken its last copy of
  the log. The erasure certificate names it in `keks`.
- **Re-key and rotation:** as every KEK (KEYS.md §5).

## 8. Turning it on: the jurisdiction setting

`sdh.compliance.jurisdictions` lists the rules a pipeline answers to beside its profile. It is empty by default.
`ontario-phipa` and `eu-ehds` each add the checks below (CONFIGURATION.md §1), at the two stages that keep a register:
split (with `sdh.split.format`) and transform (with a WSTL set). Landing and convert are asked nothing. A check that
fails stops the stage at start, as the profile's checks do; each can be waived with a reason, and none runs under
`none`. Built in AL6 (DESIGN.md (ju)).

| Check | Fails when |
|---|---|
| `access-log-register` | split or transform has no `sdh.crypto.keys.access-subjects-kek` (the stage can't start without it in any case, and `KeyMaterial` checks the key can be reached) |
| `access-log-retention` | a set `sdh.access-log.retention` shorter than the audit archive's lock, or the archive's store won't say how long it locks; checked as the archive opens |
| `access-log-accountable` | `sdh.stage.access-log.accountable` isn't set at the transform stage |
| `access-log-journals` | the transform stage reads no other stage's journal (`sdh.stage.access-log.journals`) |
| `audit-archive` | as under `hipaa` (jc): no archive; the profile's own check, already in force |
| `access-log-subject-columns` | a CSV split with no `sdh.stage.subject-columns` (waive with a reason when the rows hold no patient) |

The list can grow to GDPR (a record of processing, Art. 30) and others without another profile.

## 9. Limits and open questions

**For counsel:**

1. Does a view made on demand meet "maintain" in s. 10.1(1)(a), or must the standing log name the patient? If the
   latter, the journal would hold PHI, needing its own key, and the archive would too.
2. Is a stage's automated handling an instance that needs "all persons", and is the accountable role enough?
3. Does PHIPA's "handled" reach a pipeline that never shows the data to anyone (landing, split), or only access by
   people? The view includes it. Leaving it out is a filter.
4. Is the pipeline an EHR system under EHDS at all, for the buyers it is sold to (the comparison's §5b)? If not,
   `eu-ehds` is still useful as good practice, but isn't owed.

**Limits:**

- **An item that fails as a whole before split cuts records** (`item.failed` at split, or one given up at landing)
  has no record. Its events show `unresolved`, and a privacy official resolves it through `restore` (break-glass
  rules apply).
- **A record larger than a chunk (8 MiB) at split** is streamed in two passes, not held whole, so split gives it
  an `unresolved` row; transform's row names its patient if its FHIR output does.
- **No patient matching.** The same person under two identifiers (a different MRN at two sources) shows as two
  subjects. Matching is an MPI's job, not the pipeline's.
- **Formats with no subject reader** (EDIFACT, delimited, XML, Parquet, HL7 v2 when it comes) give `unresolved`
  until a reader is added.
- **The IPC's copy contains PHI.** s. 10.1(3) allows that, but it is sealed to a person, who then holds it.
  HIPAA-OPERATIONS.md gains the handling step.
- **Patients' own view** (EHDS Art. 9) is the health data access service's, not the pipeline's. The BALP output is
  what such a service would take.
- **The BALP form claims no BALP profile** (§6.2): the pipeline's events aren't RESTful interactions and carry no
  network address. A consumer that insists on BALP's Patient or PrivacyDisclosure profiles would need the control
  API's caller address recorded (a journal change, with its own retention question) and a `rest` type the events
  don't have. That, and a feed to an Audit Record Repository, is future work beyond this project:
  [BALP-FUTURE-WORK.md](BALP-FUTURE-WORK.md); buyers are told in HIPAA.md §8.7.

## 10. Order of building and tests

| Step | Builds | Tests |
|---|---|---|
| AL1 | `SubjectReader` in connector-core (C-CDA, FHIR, CSV, X12), as `DocumentIdentity`. **Built 2026-12-21** (DESIGN.md (jp)); the stage settings `sdh.stage.subject-columns` and `sdh.stage.subject-category` are read in AL2, where split and transform first call it | each form; damaged or absent subject gives `unresolved`, never a failure (`SubjectReaderTest`) |
| AL2 | the register table, written by split and transform with each batch; `access-subjects-kek`; categories map. **Built 2026-12-21** (DESIGN.md (jq)); purge and erasure of its rows come with AL6's `sdh.access-log.purge` | written before records; batch failure leaves rows; sealed, keyed; retention by day (`AccessSubjectsTest`, `IngestPipelineTest`, `RecordStageProcessorTest`, `AccessLogSettingsTest`) |
| AL3 | `access-log --patient` and `POST /access-log/patient`, JSON lines; grants. **Built 2026-12-21** (DESIGN.md (jr)) | the join, kinds, persons, origin, keeping patients apart, the span (`AccessLogViewTest`); the journal grant (`AccessLogViewTest`, `StageRolesIT`); the command's refusals, sealing and audit (`AccessLogCommandTest`). **Owed:** the harness's `audit` scenario extended (a patient's rows match `audit-find`'s events one for one, plus subjects; after gold's retention the rows still name the patient) needs a transform stage, which the Testcontainers pipeline lacks: it runs at the sandbox and AWS levels with the next runs there (security/KNOWN-GAPS.md §6, and its next-AWS-session row, item 7). **Also owed before AWS:** the Terraform's access-subjects KMS key and the transform role's read of the other stages' archive prefixes (KNOWN-GAPS.md §5) |
| AL4 | `--from/--to` span with four eyes; `access_log.produced`; the run's subjects recorded. **Built 2026-12-21** (DESIGN.md (js)) | span covers every event naming an item, unresolved ones too; a view of a view appears (`AccessLogViewTest`); the span's ticket, 31 days, key alone, four eyes and the run's event (`AccessLogCommandTest`); the control API's span route: ticket, own key, four eyes, run with the key sealed to (`ControlApprovalTest`). **Owed:** a span's held result fetched end to end and opened (the harness's break-glass scenario does it for a plaintext result, at split), and the register's whole read timed at size (security/KNOWN-GAPS.md §6, next-AWS-session item 7) |
| AL5 | BALP form. **Built 2026-12-21** (DESIGN.md (jt)): `--form balp` on both modes and both control API routes | each kind's type, subtype, action, agents and entities; one event a person; identifiers whose system isn't a URI (`BalpFormTest`); a span's rows from the registers as events (`AccessLogViewTest`); the form audited and checked (`AccessLogCommandTest`); the HL7 validator on R4 and BALP 1.1.4 (the current release; 1.1.0 passes too), offline: no error as given, only the listed gaps claiming the nearest profiles (`BalpFormConformanceTest`, run with `-Dsdh.validate.balp=<validator_cli.jar>`). |
| AL6 | jurisdiction setting and its checks; purge keeping the register, and erasure dropping it; review summary; HIPAA-OPERATIONS.md, CONFIGURATION.md, AUDIT-EVENTS.md, RETENTION.md and KEYS.md updated. **Built 2026-12-21** (DESIGN.md (ju)) | the checks, at the stages that keep a register (`ComplianceRulesTest`); the register's retention against the archive's lock (`RegisterRetentionGuardTest`); the purge setting (`AccessLogSettingsTest`); a kept table, and the register's KEK on the erasure certificate (`DataLifecycleTest`); the review's findings and that it names no patient (`AccessReviewTest`); the command's review (`AccessLogCommandTest`). the sandbox run with `ontario-phipa` on (`scripts/sandbox.sh access-log-check`) **passed 2026-12-21**: a patient's log against each stage's `audit-find` one for one, a view of a view, a span's held result fetched once and opened, a review, no event naming the patient. It found and fixed two faults (DESIGN.md (ju)): the span's second connection on a pool of one, and kinds read from the stored event names. **Owed:** AWS (security/KNOWN-GAPS.md §6) |

The sandbox measures what split's extra header read costs per item. Size on AWS comes with the next AWS session.
