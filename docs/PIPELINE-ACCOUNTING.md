# Pipeline accounting: proving nothing was lost and nothing was made without evidence

Design, written 2026-12-14 after the user's question: how a buyer reconciles what went into the pipeline against
what was processed or stopped at a failure, in time, so that nothing is lost and nothing appears without supporting
evidence. **Not built.** It builds on what is: the landing ledger, each stage's registry and fail store, gold's
provenance and lineage (DEBUG-ACCESS.md DA6, TRANSFORM-PROVENANCE.md), the producer's failure report and resend
handling (STAGES.md §15.9, UPSTREAM-CORRECTIONS.md), and the load test's "exactly once" verdict, which already
balances a run this way for testing (`deploy/aws/k8s/pipeline/load-test.sh`).

## 1. What a buyer needs

- **Nothing lost:** every document a producer sent is either delivered to gold, or stopped at a named stage in a
  state someone is accountable for, or still in progress and named, with its age.
- **Nothing made without evidence:** every gold resource traces back, link by link, to a record that passed, an
  item that landed and an arrival in the ledger. A second resource for the same document exists only through a
  declared link: a reprocess run's line, or a producer's resend naming what it replaces.
- **In time:** a period's books close within a set time, or are reported open with what holds them, so a loss is
  seen within hours, not at an audit.
- **Evidence that lasts:** registries are pruned after their retention (DEPLOYMENT.md, "Registry retention") and
  the data after its own, so a period can't be counted again years later. What was counted when it closed must be
  kept, signed, where it can't be changed.

The pipeline can't see what a producer meant to send, or what the buyer's FHIR server did with what it was given.
Those two ends are reconciled with figures each side gives the other (§5, §6).

## 2. The rule

A **period** is a span of landing time (a day by default, in UTC). Everything that arrived in it is counted at each
point below, and at each point the counts must balance:

| Point | Balance | Counted from |
|---|---|---|
| A. Producer → intake | declared by the producer = arrived (§5) | the producer's control totals; the landing ledger |
| B. Intake → landing | arrived = landed + refused + exact resends | the landing ledger (every arrival, keyed hash, size, SHA-256, time); the push receipts and refusals; `item.duplicate_content` |
| C. Landing → split | items landed = split + failed at split + in progress | `landed_items`; split's registry; its fail store |
| D. Each record stage (convert, transform) | records in = passed + failed + in progress | the stage's registry (`stage_item` expected counts, `stage_record`); its fail store |
| E. Transform → gold | records passed at transform = gold resources made, line for line | gold's provenance (item, record, line, digests, set version); the registry's output digest |
| F. Gold → the buyer's store | gold resources = accepted by the buyer's FHIR server | the buyer's receipts (§6) |

Each term is a count, broken down where it has parts:

- **Failed** is split by the fail store's state: open (`FAILED`, `REVISION_PENDING`), `DECLINED` (with its
  category: producer, set, pipeline, other) and `SUPERSEDED` (by `REVISION`, `GENERATION`, `ARRIVAL`, `RESEND` or
  `AGREEMENT`). Superseded failures are accounted for by what superseded them: a resend's document is counted in
  its own item's period, and the report names the link both ways.
- **In progress** is split by age: under the stage's grace (normal), past it (late), and past `stuck`'s idle time
  (stuck, already alerted).
- **Refused** at landing is split by reason (a push refused with a 4xx never landed; an object the intake couldn't
  read), and an exact resend is counted as linked to the item it repeats.

And a line every point has: **unexplained**, which must be zero. Anything there is listed by the product's own
identifiers (`<item>:<seq>`, line) with the point and what it lacks.

### 2.1 The reverse check

Counting forward finds losses; counting backward finds what was made without evidence. For the period:

- every gold resource names a record that passed transform, at that line, with the same output digest;
- every record a stage holds names an item the stage before passed on, and its place in it;
- every landed item has its ledger row, and every split item a landed item;
- a place with more than one line has each extra line explained: a reprocess run, an operator's revision, a resend
  or a newer generation;
- no gold resource's provenance names a set version that wasn't deployed and signed at the time.

Any break is unexplained, listed as above.

## 3. The period report

One report a period, per pipeline: JSON, with a readable rendering. **No PHI:** counts, states, codes, the
product's own identifiers, keyed hashes and digests only, as the failure report and debug access tier 0 already
keep to (DEBUG-ACCESS.md §3).

- **Header:** pipeline, period, when counted, the release and set versions in force, and the report's state:
  `OPEN`, `CLOSED`, or `CLOSED WITH EXCEPTIONS`.
- **Each point's balance** (§2), with the breakdowns.
- **Exceptions:** every unexplained entry, and every entry still open, with its age.
- **Resend links** made or resolved in the period, both ways (failure → the document that superseded it).
- **Digests:** for each stage, a hash over its records' identifiers and output digests for the period (sorted, then
  hashed as a Merkle tree), so a later count can be compared with this one, and one record's presence proved
  without the rest.
- **Signature:** by the pipeline's accounting key (§4.2).

Read from the control API, `GET /accounting/periods`, `GET /accounting/periods/{period}` (`pipeline.view`), and
counted by the pipeline's duties, not on request, so a report is the same whoever asks.

## 4. Closing a period in time

### 4.1 When

A period is counted again every 15 minutes until it closes. It **closes** when nothing arrived in it is in
progress: every arrival is delivered, refused, linked, or in a failure state. A failure that is still open doesn't
keep the period open; it is an exception the report carries, and its later resolution is recorded against the
period (§4.3).

A period not closed within its **deadline** (24 hours after its end by default, a setting) is audited
(`accounting.period_late`) and alerted, naming what holds it, by point and count. This sits beside `stuck`'s alert,
which names the items.

### 4.2 Signed and kept

On closing, the report is signed with a KMS key of its own (`accounting`, sign only, not the stages' message
signing keys), written to an append-only store (S3 with Object Lock in compliance mode, or the buyer's equivalent),
and audited (`accounting.period_closed`, with its counts and the report's digest). It is kept for six years, the
HIPAA documentation period (45 CFR 164.316(b)(2)), or the buyer's longer rule, whatever the data's retention.

The registries mustn't be pruned for a period that hasn't closed: retention waits for the period's close, and the
stage refuses a retention shorter than the closing deadline plus a day.

### 4.3 After closing

A failure resolved after its period closed (a retry, a resend that passed, a decline) is recorded as an
**amendment**: a signed addendum to the period, naming the failure and what resolved it, never a rewrite of the
closed report. A period's current standing is its report plus its amendments.

### 4.4 Who signs off

The daily review is the operations lead's (SUPPORT-AND-DEBUG-ROLES.md); a period closed with exceptions is
acknowledged in the control API (`POST /accounting/periods/{period}/acknowledge`, a new permission,
`accounting.acknowledge`, with a ticket). The privacy official is named where an exception could be a loss of PHI
(an unexplained line at B to E), since that may be a breach to assess (HIPAA.md §6).

## 5. The producer's side: control totals

Without the producer's count, point A rests on the producer's word. The pattern everywhere in healthcare exchange
is a declared count with the batch: X12's SE, GE and IEA counts; HL7 v2's batch and file trailers (BTS, FTS); a
CSV trailer row; a manifest with a file. The pipeline would take one at each intake:

- **Files and objects:** a manifest beside a batch, `<batch>.sdh-manifest`: the producer's batch ID, the files, and
  each file's size, SHA-256 and document count. Landing records it, and the report checks each file arrived with
  its declared size and digest, and split found the declared number of documents.
- **Push:** a header per request, `SDH-Batch` and `SDH-Batch-Count`, and a closing request that names the batch's
  total; or the manifest pushed as its own request.
- **Formats with their own counts** (X12, HL7 v2 batches, a CSV with a trailer): split checks the format's count,
  and a mismatch fails the item with a code of its own, as a truncated batch does today.

A batch declared but not wholly arrived by the period's deadline is an exception at A, naming the batch and what
is missing (a file, or a count short). Optional per intake: a producer that sends no manifest is reported as
"undeclared", not as balanced.

## 6. The buyer's side: delivery

Gold is the pipeline's last store; loading it into the buyer's FHIR server is the buyer's (UPSTREAM-CORRECTIONS.md,
downstream replacements). The report gives, per period, the gold resources made with each one's ID and digest, as
a file the buyer's loader compares with its server's receipts. A buyer that reports back the IDs its server
accepted (`POST /accounting/periods/{period}/delivered`, a count and a digest over the IDs) closes point F in the
same report; one that doesn't sees F as "not reported".

## 7. What it costs

The counts are the queries `status`, `failures` and the load test's verdict already make, by landing time, on
indexed columns; the reverse check reads gold's provenance columns, not its content. On a day of 15 million
documents (the initial load's sizing, PERFORMANCE.md) that is a scan of gold's provenance per period, which is why
counting runs on the duties pod every 15 minutes rather than on request, and why a closed period is never counted
again. To be measured on AWS when built.

## 8. Building it

| Part | What | Depends on |
|---|---|---|
| AC1 | The rule as code: points B to E and the reverse check, for a period, from the registries, fail stores, ledger and gold's provenance; tested against the load test's verdict, which it replaces | nothing |
| AC2 | The period report, its digests, the control API's reads; counted by the duties every 15 minutes | AC1 |
| AC3 | Closing: the deadline, `accounting.period_late` and its alert, signing, the Object Lock store, `accounting.period_closed`, retention waiting for the close | AC2 |
| AC4 | Amendments after closing, and acknowledgement with its permission | AC3 |
| AC5 | Producer control totals: the manifest at each intake, the push headers, the formats' own counts; point A | AC1 |
| AC6 | Delivery: gold's IDs and digests for the buyer's loader, and the receipt endpoint; point F | AC2 |
| AC7 | A buyer runbook: the daily review, what each exception means and who acts, sign-off, and a drill that hides a record to see the report catch it | AC3 |

## 9. Open questions

- **The period:** a day in UTC, or the buyer's day in their time zone; and smaller periods for a large feed.
- **The deadline:** 24 hours after the period ends, or shorter for a buyer whose producers expect results sooner.
- **Control totals:** which intakes each buyer's producers can send a manifest to, and whether an undeclared batch
  is allowed at all under a buyer's agreement.
- **The accounting key:** one per pipeline, or one per buyer across pipelines.
- **Delivery receipts:** whether buyers' loaders can report back, or point F stays the buyer's own reconciliation.
