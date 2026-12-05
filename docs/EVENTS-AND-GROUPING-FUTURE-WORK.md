# Records that depend on others: events, joins and grouping, a sketch for a future project

> **Future work, not part of this project. A sketch for review, nothing decided or built.** Raised by the user on
> 2026-12-04: HL7 v2 and X12 records often resolve only together with other records (a v2 update, merge or
> cancellation; an 837 and the 835 that pays it; 834 enrollment over time), and a CSV feed may need its rows
> grouped by a field, for meaning or for efficient writes to a FHIR repository. Is that the pipeline's problem,
> or one for downstream? This document answers: the pipeline owns a share of it (the facts on every row), a new
> stateful stage after gold owns the resolving, and a sink owns batched writes. It is the first design for
> [HL7V2-FUTURE-WORK.md](HL7V2-FUTURE-WORK.md) §4 and [PAYER-X12-FUTURE-WORK.md](PAYER-X12-FUTURE-WORK.md) §4,
> whose "what the design will need to decide" lists it answers in part.

## 1. Why the per-record stages must not resolve it

Split, convert and transform take each item or record on its own, in parallel, with no ordering between records
(STAGES.md §1). That is what lets them scale on KEDA, retry, and reprocess with the same result (§15.8). If one
record's mapping waited for another's, every stage would need ordering, state and partitioning by patient or
claim, and a replay would no longer give the same result. And §15.8.1 rule 8 already says the pipeline doesn't
decide the final record.

It follows that **gold isn't in landing order** (STAGES.md §1): records reach it in any order across pods, and a
retry, correction, reprocess, replay or repair reaches it whenever an operator acts, possibly days after records
landed later. So nothing after gold may take arrival as order. Even landing order isn't the source's order of
events, which is why §3 puts the source's own order on every row.

But leaving it all to the buyer has its own cost: each buyer would rebuild ordering, merges and joins, and the
product's guarantees (nothing lost or replaced, retention and erasure, Part 2 labels, audit) would stop at gold.

## 2. Three kinds of dependency, three places

| Why records go together | Examples | Where it belongs |
|---|---|---|
| **Meaning, within one item** | X12's hierarchy (a claim needs its billing provider, subscriber, patient); a v2 message's segments; a CSV patient's rows, a lab panel, a claim header and its lines | **the split stage:** the group becomes one record (§3.2, §5.1) |
| **Meaning, across items or time** | v2 updates, merges, cancellations, corrected results; 837 ↔ 835; 834 over time; `patients.csv` and `labs.csv`; today's file updating yesterday's | **a state stage after gold** (§4) |
| **Write efficiency only** | 500 resources a transaction instead of one | **a FHIR sink after gold** (§5.2); records and gold unchanged |

The test between them: if one bad row should fail the whole group, the grouping has meaning; if it shouldn't, it
is for efficiency.

## 3. The pipeline's share: the facts on every gold row

The record stages stay stateless. What they owe is that every row carries what a later step needs to order it and
relate it to others, without opening the source message again.

### 3.1 The source event's identity, apart from processing revisions

§15.8's generation and line number the product's own processing of an object (a reprocess, a correction, a
retry). A v2 A08, or a replacement 837, is a different thing: an event at the source. It needs an identity of its
own:
- **v2:** the sender (`MSH-3`, `MSH-4`) and the control id (`MSH-10`).
- **X12:** the sender and the interchange, group and transaction set control numbers (`ISA13`, `GS06`, `ST02`),
  with the claim's place in the transaction set.
- **CSV:** what the set names (a row id column, or the file and row), where the feed has one.

The landing node or the split stage records it. A **resend** (the same identity, different bytes, such as a new
`MSH-7`) is stored and flagged `resend_of`, never dropped: §15.5's exact copies catch only identical bytes.
Acknowledgements at the intake (v2's ACK; X12's 999 or TA1, where the product is the receiver) go once the item
is landed, and mean received, not resolved.

### 3.2 Splitting keeps what a record depends on

Part of the dependency problem is the split stage's:
- **X12 is hierarchical.** A claim (loop 2300) means something only with its billing provider, subscriber and
  patient loops (2000A, 2000B, 2000C), and an 835 claim (`CLP`) only with its payment header (`BPR`, `TRN`). The
  splitter copies that context into each record, as synthesised parts (DESIGN.md, "Byte ranges"), so convert and
  transform never look at another record.
- **A v2 message stays one record:** an `OBX` stays under its `OBR`.
- **CSV grouping** by a field: §5.1.

### 3.3 An event envelope beside the Bundle

The transform stage writes, from the WSTL set (so each format and IG decides it without a new build), an
**envelope** for each record: columns on the gold row, or a table beside it (`<pipeline>_fhir.events`):

| Field | v2 | X12 | CSV |
|---|---|---|---|
| `event_type` | A01, A08, A11, A40, ORU with `OBX-11` `C` | claim frequency 1, 7, 8; 835 claim status, 22 a reversal; 834 addition, change, termination | the set's, often "row" |
| `subject_keys` | `PID-3` with its assigning authority, `PV1-19`, placer and filler order numbers | payer with `CLM01`, `CLP01`, `CLP07`; the member ID | the columns the set names |
| `targets` | `MRG-1` (the patient merged away); the event cancelled | `REF*F8` (the claim replaced or voided); the payment reversed | the set's |
| `occurred_at`, `sequence` | `EVN-2`, `MSH-7`, the sender's sequence number | adjudication date; 834 effective dates | a column, if any |
| `source_identity` | §3.1 | §3.1 | §3.1 |

- **Subject keys are normalised** to `system|value`, by a setting per intake that maps a sender's assigning
  authorities and code systems to identifier systems. They are stored as keyed hashes, as the transform stage's
  patient index already holds patient identifiers (`patient_key`, DESIGN.md (ha)), so no identifier is in the
  clear outside the encrypted row. A record the set expects a key for and that has none fails to the fail store;
  nothing guesses.
- **Resource ids follow from the keys** (a keyed digest), so separate messages about one patient name the same
  `Patient/<id>`. With that alone a reader can load a FHIR server by `PUT`, in any order, to the same result.

Steps 3.1 to 3.3 are testable without anything after gold, and useful on their own: gold becomes self-describing.

## 4. A state stage after gold

A new kind of stage, with a library of its own as the record stages share `connector-record-stage`
(`connector-state-stage`, say). Each use is its own step in a pipeline, configured as the transform stage is by its
set.

### 4.1 How it works

- **Input:** the transform stage's per-record messages, naming gold rows, as gold readers already take them. It
  reads the envelopes; the content stays in gold's encrypted tables.
- **One writer per subject:** a Postgres row lock on the subject, so any worker may take any message. This needs no
  ordering or keyed partitions from the queue: of the seven brokers, not all offer them.
- **Its state, in Postgres:** each subject, with its current version and any `merged_into`; each subject's event
  log, as references to gold rows ordered by `occurred_at`, `sequence` and landing order; held halves, with their
  timers.
- **A fold:** an event that arrives in order is applied to the subject's state; a late event, a resend, or a
  newer processing line of an event already applied (the same source identity, a higher generation or line)
  makes the stage fold the subject's log again from the start. The fold is deterministic, so any arrival order
  and any replay give the same state: §15.8's arrival rule, applied to source events.
- **Output:** a current-state gold of its own (`<pipeline>_current.*`), append-only: each version of a subject
  links to the version it supersedes and to the events it came from. A `subject.changed` message for readers and
  sinks.

### 4.2 The folds

| Use | Subject | The fold |
|---|---|---|
| v2 ADT | patient; encounter | updates applied in order; a cancellation voids the event it targets; A40 sets `merged_into` and builds the survivor from both logs; an unlink (A37) parts them again. Nothing is deleted |
| v2 results | the order or result | a corrected result supersedes the one it corrects |
| X12 claim and payment | the claim key | each half, adjustment or reversal makes a new revision of the EOB; replacements and voids follow `REF*F8` |
| X12 834 | the member | coverage built over effective dates. A full file is a snapshot: it ends what it no longer holds, but only once the item's completion message says the whole file is in |
| CSV across files | the set's subject | as the set defines: rows from several feeds joined into one resource, or a snapshot as the 834's |

### 4.3 Held halves

A claim with no payment yet, a payment for a claim never seen, an update to a patient with no admit: each is held,
visible to operators and counted. A policy per pipeline says when a half is published alone and flagged (a claim
pending, a payment for an unknown claim), which CMS's 1 business day may force, and when it stays held. Nothing is
dropped.

### 4.4 The product's guarantees go on

- **Retention, purge and erasure** by subject reach the stage's state and its current-state rows.
- **Part 2 and confidentiality:** an output's labels are the strictest of its inputs'.
- **Audit:** each change of state, with the events that made it.
- **Telemetry:** held halves and their age, late events, refolds, merges.

## 5. Grouping, for CSV and others

### 5.1 For meaning, within a file: `group-by` on the CSV splitter

A record is already a list of source byte ranges with synthesised parts (a CSV record carries its header), so a
record can be the header and every row with one key:
- **Sorted by the key** (`csv.group-by`, `csv.group-sorted: true`): streamed, a record cut each time the key
  changes. A key seen again later fails the item (`SPLIT_CSV_NOT_SORTED`, say), rather than splitting one group
  into two records unseen.
- **Unsorted:** two passes, the first indexing each key's row offsets, the second cutting each group as one record
  of byte ranges; the resume point becomes "after group n". The index needs disk or Postgres at a 10 GiB CSV, so
  sorted is the cheap path, and unsorted waits until a feed needs it.
- `max-record-bytes` holds, with a limit on rows a group: a group too large fails, never cut.
- Convert and transform stay one record in, one Bundle out. The Bundle may use internal references, and one bad
  row fails its group, which is right when the rows mean one thing.

### 5.2 For write efficiency: a FHIR sink after gold

Batching inside the pipeline would make one bad row fail unrelated rows, give revisions, retention and erasure a
batch rather than a row, and fix a batch size that belongs to the receiving server. A sink reads gold, or a state
stage's current state, and writes to the FHIR server:
- **Groups** by the envelope's subject key, usually a patient's compartment, and sends a Bundle at a size (entries
  or bytes, set per server), at the end of a time window, or at the item's completion, so a file's last groups
  don't wait.
- **Order doesn't matter:** ids follow from keys, written by `PUT`. A key whose resources reach two workers makes
  two Bundles and the same result, so no keyed partitions are needed.
- **References between Bundles:** an Observation may arrive before its Patient. The sink keeps a subject's
  resources in one Bundle with the Patient first, or the server's reference checks are off for loading, or the
  first large load uses bulk `$import` and the sink takes the changes after.
- **Batch or transaction:** a transaction (all or nothing) suits a group that means one thing; a batch (a result
  per entry) suits grouping for efficiency. Entries that keep failing go to the sink's fail store with the
  server's `OperationOutcome`; nothing is dropped.
- **Paced per server:** concurrency, a rate, and backoff on 429 and 5xx. The server sets the throughput.
- **Optional:** a gold reader like any other; a buyer may keep their own loader. Owning it lets the product audit
  and count delivery end to end. Today the FHIR server and whatever loads it are the buyer's
  (COST-OF-OWNERSHIP.md).

## 6. What stays with the buyer

- **Matching patients across sources by likeness** (an EMPI). The product resolves on deterministic keys only, and
  may take a crosswalk from the buyer's EMPI as an input.
- **What current state is used for:** a FHIR server, staff's screens, alerts. A buyer may skip the state stage and
  read the events.
- **Business workflows:** working denials, chasing payments, following up orders.

## 7. Order of work

1. **Decide:** source events apart from processing revisions; the envelope's fields; whether the state stage and
   the sink are the product's; the policies for held halves. Ask payers early whether a claims-system extract,
   holding both halves, makes the X12 join unneeded (PAYER-X12-FUTURE-WORK.md §4).
2. **The pipeline's share (§3):** source identity and resends; X12 context in each record; the envelope from the
   set; ids from keys. Shipped on its own.
3. **The FHIR sink (§5.2)**, on raw gold first, current state later; it doesn't wait for the state stage.
4. **`connector-state-stage` (§4.1):** subject locks, the event log, a fold interface, refolding, held halves and
   timers, the current-state output, erasure, telemetry.
5. **The first fold, v2 ADT,** then v2 results; **the X12 claim and payment join,** then 834.
6. **CSV `group-by`, sorted (§5.1),** when a feed needs it; unsorted after.

**The test that matters,** for each fold: any order of a subject's events, with resends, exact copies and
reprocessed lines among them, gives the same current state; and it holds through a large merge and a long hold.

## 8. Open

- An update older than the current state, from a sender with no sequence number: applied in its place, or flagged.
- How long a half is held before it is published alone.
- Whether current state is FHIR, or a neutral form a second WSTL set maps.
- The state stage's size: a payer's pending halves held for weeks; a merge of patients with long histories.

## Sources

[HL7V2-FUTURE-WORK.md](HL7V2-FUTURE-WORK.md) §4; [PAYER-X12-FUTURE-WORK.md](PAYER-X12-FUTURE-WORK.md) §3.4, §4;
STAGES.md §1, §15.5, §15.8, §16; DESIGN.md, "Byte ranges", (ha); [security/KNOWN-GAPS.md](security/KNOWN-GAPS.md)
§5.
