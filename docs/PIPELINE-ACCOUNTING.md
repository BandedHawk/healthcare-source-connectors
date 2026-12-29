# Pipeline accounting: proving nothing was lost and nothing was made without evidence

Design, written 2026-12-14 after the user's question: how a buyer reconciles what went into the pipeline against
what was processed or stopped at a failure, in time, so that nothing is lost and nothing appears without supporting
evidence. **AC1 built (§10), its load-test verdict left for the next AWS run; AC2 to AC6 built (§11 to §15); AC7 being built (§16).** It builds on what is: the landing ledger, each stage's
registry and fail store, gold's provenance and lineage (DEBUG-ACCESS.md DA6, TRANSFORM-PROVENANCE.md), the
producer's failure report and resend handling (STAGES.md §15.9, UPSTREAM-CORRECTIONS.md), and the load test's
"exactly once" verdict, which already balances a run this way for testing (`deploy/aws/k8s/pipeline/load-test.sh`).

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
closed report. A period's current standing is its report plus its amendments. As built: §13.

### 4.4 Who signs off

The daily review is the operations lead's (SUPPORT-AND-DEBUG-ROLES.md); a period closed with exceptions is
acknowledged in the control API (`POST /accounting/periods/{period}/acknowledge`, a new permission,
`accounting.acknowledge`, with a ticket). The privacy official is named where an exception could be a loss of PHI
(an unexplained line at B to E), since that may be a breach to assess (HIPAA.md §6). As built, with a second
person for an unexplained line: §13.

## 5. The producer's side: control totals

Without the producer's count, point A rests on the producer's word. The pattern everywhere in healthcare exchange
is a declared count with the batch: X12's SE, GE and IEA counts; HL7 v2's batch and file trailers (BTS, FTS); a
CSV trailer row; a manifest with a file. The pipeline would take one at each intake:

- **Files and objects:** a manifest beside a batch, `<batch>.sdh-manifest`: the producer's batch ID, the files, and
  each file's size, SHA-256 and document count. Landing records it, and the report checks each file arrived with
  its declared size and digest, and split found the declared number of documents.
- **Push:** a header per request, `SDH-Batch` and `SDH-Batch-Count`, and a closing request that names the batch's
  total; or the manifest pushed as its own request.
- **Formats with their own counts** (X12 and EDIFACT; HL7 v2 batches when that format arrives): split checks the
  format's count, and a mismatch fails the item with a code of its own, as a truncated batch does today. CSV has
  no standard trailer, so it has none (§9).

As built (§14), the push header is `SDH-Document-Count` with the batch's total on its close, and a CSV declares its
rows only through a manifest or that header.

A batch declared but not wholly arrived by the period's deadline is an exception at A, naming the batch and what
is missing (a file, or a count short). Optional per intake: a producer that sends no manifest is reported as
"undeclared", not as balanced.

## 6. The buyer's side: delivery

Gold is the pipeline's last store; loading it into the buyer's FHIR server is the buyer's (UPSTREAM-CORRECTIONS.md,
downstream replacements). The report gives, per period, the gold resources made with each one's ID and digest, as
a file the buyer's loader compares with its server's receipts. A buyer that reports back the IDs its server
accepted (`POST /accounting/periods/{period}/delivered`, a count and a digest over the IDs) closes point F in the
same report; one that doesn't sees F as "not reported".

As built (§15), the loader reports each record's outcome by its ID, not a count and digest, and reads gold's list
from `GET /accounting/periods/{period}/gold`.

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

## 9. Decisions (were the open questions)

Answered by the user on 2026-12-14:

- **The period:** one UTC day by default; a setting allows the buyer's time zone, or smaller periods for a large
  feed.
- **The deadline:** 24 hours after the period ends by default, set by a setting.
- **Control totals:** a setting per intake, allowed (the default: point A shows "undeclared") or required (an
  undeclared batch is an exception at A). Producers' capabilities aren't known yet, so AC5 builds all three forms:
  the object manifest, the push batch headers, and the formats' own counts.
- **The accounting key:** one per pipeline.
- **Delivery receipts:** an optional endpoint (§6); a buyer whose loader doesn't report sees F as "not reported".
- **Documentation:** each part updates the guides it touches (install, upgrade, operations, DEPLOYMENT's settings,
  the kit READMEs), and says what the buyer and their producers must provide for each setting, what each choice
  means for the report, and how the accounting works. AC7's runbook ties them together.

Proposed by Claude on 2026-12-14, for the user's review:

- **Who counts:** each stage counts its own point, from its own schema and stores, with no new rights. It writes
  its counts and its ID-set digests, in 4,096 buckets by item ID, to a table in the pipeline's shared control
  schema. The balance between points compares those rows. A mismatch narrows to the buckets that differ, and only
  their identifiers are listed. This keeps CONTROL-API-DESIGN.md §1's rule that no one process holds every stage's
  rights.
- **The period key:** an item's period comes from the time in its UUIDv7 item ID, minted at landing, so every stage
  puts an item in the same period without reading another's `landed_at`.

Answered by the user on 2026-12-15, for §2.1's last check:

- **Proof of a signed set:** with set signing on, the transform stage's version carries its signer (§10.6), so the
  check reads gold's plain columns only.
- **A set deployed unsigned:** its records balance and are counted apart, as made by an unsigned set; the
  operations guide tells buyers to turn signing on.

Answered by the user on 2026-12-15, for AC2:

- **Which periods are counted:** the period under way and each that ended within the deadline (24 hours by
  default). After AC3, a closed period is never counted again.
- **On by default:** every 15 minutes wherever the shared control schema is set; a setting makes it less often or
  turns it off, and the AWS run measures its cost.
- **The report's digests:** a Merkle root over each count's 4,096 bucket digests. A proof of one record lists its
  bucket's identifiers and a 12-step path, and counting needs no more memory.

Answered by the user on 2026-12-15, for AC3:

- **Who closes:** the landing node, one active pod holding its intake's lease. It reads every stage's counts from
  the shared table, and its role alone may sign with the pipeline's accounting key.
- **Where the closed report is kept:** under `accounting/` in the audit archive's locked store, through the same
  settings; its lock period must be at least six years.
- **A late period:** audited once as `accounting.period_late`, a gauge for its alert, and counted every interval
  until it closes, however long that takes.
- **Exceptions:** a period whose documents have all settled closes, with open failures or an unexplained line, as
  `CLOSED WITH EXCEPTIONS`, signed as any close, for acknowledgement (§4.4, with AC4).

Answered by the user on 2026-12-15, for AC4:

- **Watched after closing:** only periods `CLOSED WITH EXCEPTIONS`, until none of their exceptions is left; `CLOSED`
  periods are never counted again.
- **An amendment names:** each stage's failures in the period that changed since the close (item ID, failure
  number, old and new state, when), up to 1,000 a stage, the rest counted, with the open failures before and after.
- **Acknowledgement:** one person with `accounting.acknowledge` and a ticket for open failures; with an unexplained
  line, a second person's approval (four eyes), and the request names the privacy official's breach assessment.
- **Unacknowledged:** a gauge of periods closed with exceptions and not acknowledged for longer than a setting (3
  days), and a warn rule on it; an amendment resolving every exception clears it.

Answered by the user on 2026-12-15, for AC5:

- **The manifest** for file and object intakes is JSON: the batch ID and each file's name, size, SHA-256 and document
  count, with a JSON Schema in the docs. Landing keeps it, and never lands it as an item.
- **Push:** each request names its batch (`SDH-Batch`, and `SDH-Document-Count` if known); a closing request,
  `POST /batches/{batch}/close`, declares the total requests (and documents, if known). A batch not closed by the
  deadline is an exception at A.
- **CSV:** no trailer row; a CSV producer declares each file's documents in the manifest or the push headers. X12 and
  EDIFACT already check their own counts at split.
- **Queue and table intakes:** queue messages carry `SDH-Batch` and `SDH-Batch-Count` as headers; an Iceberg table's
  committed snapshot's own record count is checked, with no producer action.
- **A count that doesn't match** (documents split found against those declared, a size or digest, a file missing)
  is an exception at A in the period's report, whichever arrived first; the item is landed and split as usual.

AC6, answered by the user on 2026-12-15:

- **Delivered unit:** the gold record, by its record ID (a keyed hash, no PHI), never the FHIR resources inside
  it, so accounting still reads only gold's plain columns.
- **Receipt:** each record ID with accepted or rejected and the server's HTTP status (never its message text), up
  to 10,000 a request.
- **Where:** the transform stage's control API serves gold's list for the loader
  (`GET /accounting/periods/{period}/gold`) and takes its receipts
  (`POST /accounting/periods/{period}/delivered`), kept in the shared schema for the landing node's close; a new
  permission, `accounting.deliver`, for the loader's service identity only.
- **Closing:** a setting, `sdh.accounting.receipts`: `optional` (the default) closes without receipts, F shown as
  not reported; `required` waits for them until the deadline. Either way a record rejected, or one not reported
  where receipts were sent, is an exception, and receipts after the close come in as amendments.

AC7, answered by the user on 2026-12-15:

- **The drill:** a drill count, safe on any pipeline. `accounting-drill` recounts a past period at one stage
  leaving out one item the operator names, keeps nothing, signs nothing, and balances the result against the other
  stages' kept counts, to show the report would catch that item lost. Nothing is deleted. Closing and the alerts
  are shown by the tests and the harness.
- **The review:** the operations lead reads the periods each working day and acts on exceptions; the privacy
  official reviews the week's closed periods and acknowledgements, and decides on any unexplained line as a
  possible breach.
- **How often to drill:** every quarter, and after any upgrade that changes the accounting, each under a ticket,
  its result kept as evidence.

Chosen by Claude the same day, within those answers: a stage's workers read the shared control schema from the
same setting as its control API (`sdh.control.shared-schema`), so a buyer sets one name on both; and the duty runs
only on the pod holding the stage's duties lease (the landing node's intake lease).

## 10. AC1, as designed (2026-12-14)

How §2's rule becomes code, under the choices of §9. **Built in part, 2026-12-14** (DESIGN.md (je)): the period,
the set digest, the shared table, the balance, the landing, split, convert, transform and gold counts, and the
commands to count and balance a period (§10.5), and the set-version check (§10.6). The load test's verdict: its
report balances each day of a run beside its own verdict, from 2026-12-20 (`load-test.sh`; DESIGN.md (jg)). It
waits for every stage's scheduled count of the day made after the run ended (`SDH_LOAD_ACCOUNTING_WAIT_MIN`,
20 minutes by default), then balances it with the landing node's `accounting` query, which runs under any profile:
counting on demand is an action, which the hipaa profile holds behind break-glass. The two are compared on the
next AWS run.

### 10.1 The period of an item

`AccountingPeriod` maps an item ID to its period from the UUIDv7's 48-bit time (`UuidV7`, minted at landing by
every intake: batch, push, listing and resubmit). Settings: `sdh.accounting.zone` (default `UTC`) and
`sdh.accounting.length` (`1d` by default; `60m` and other divisors of a day for a large feed; §11.1). Every stage
uses the same function, so an item is in one period everywhere. A grouped item's ID is minted when it is queued,
up to `max-wait` (1 s) before its commit, so an item queued just before midnight belongs to the day it was queued.
The ledger's `landed_at` may differ by that second, and that is harmless because no point reads it.

### 10.2 What each stage counts

Each stage counts its own point for a period, from its own schema and stores, on its duties pod. It writes one row
per (period, point) to `<control schema>.sdh_accounting_count`.

| Point | Stage | In | Out (passed on) | Failed | In progress |
|---|---|---|---|---|---|
| B | landing | every item ID it holds or gave up, plus refusals with no ID | items with a ledger row (bytes committed, then the row) | refused: items given up (`item.abandoned`) and pushes or table rewrites refused before an ID (`push.too_large`, `push.broken`, `push.unknown_replaces`, `intake.table_rewrite`, by when) | bytes committed but no ledger row yet, by age |
| C | split | items from `item.landed` (`split_landed`) | items ended, each with its record count | the fail store's split failures, by state | items not ended, by age |
| D | convert, transform | records the item's end says to expect (`stage_item.expected`) | records `SENT`, and `same_as` ones apart | the fail store, by state | `CLAIMED`, `STORED`, and records expected but not arrived, by age |

At landing, a ledger row whose bytes are no longer in `landed_items` must have a purge request that is done
(`sdh_control_purges`), or under way, when it is in progress; else the item is unbalanced: its data went without a
reason. Whether split heard of each landed
item is the link from landing to split: landing's out digest against split's in digest. Landing reads the two
Iceberg tables an hour of the period at a time, their item ID column only, so a 15-million-document day holds about
625,000 IDs at once.

Point E (gold) is counted by the transform stage, from its own registry and gold, record by record
(`OutputAccounting`, in `connector-stage`, which the transform stage takes as a dependency). A record's place is
its item, number, generation and line. Each place gold holds must be one the registry holds as stored (`STORED` or
`SENT`): one it holds as claimed is still being stored (in progress), and one it doesn't hold was made without
evidence. Each place the registry holds as stored must be in gold, or it was lost. Both are unbalanced, and are
checked whether or not the item's end has been sent, since the registry claims a record before gold holds it. Once
the transform stage has sent an item's end, the item comes into gold as `<item>:<n>`, n being the records of its
latest generation in gold, so the link from transform to gold compares what transform said it passed on with what
gold holds. Until then the item's total at gold is still to come, which keeps the period open, unless the transform stage
holds the item only because a record of it failed (the registry holds it as `FAILED`) and that failure is open: the
transform stage's own count names the failure, so gold doesn't wait for it, and the period closes with the failure
as an exception (fixed 2026-12-20, DESIGN.md (ji); before, such a period stayed open until every failure was settled).

The same holds for an open failure at split or convert (2026-12-27, DESIGN.md (la)). Their `item.progress` tells the
next stage that the item's total isn't final, and each stage after counts such an item as held: its records so far are
passed, failed or in progress like any other's, but its total isn't awaited, at gold either. It is awaited again if more
of its records have come than its total so far says, or if the stage before has passed on more items than this one has
taken in while it holds any, since the end of one just settled may be on its way. A real loss between those two stages
therefore keeps a period open for as long as the later one holds an item, and shows as `LATE`.

**Purged by request** (2026-12-28, DESIGN.md (lb)). A record the registry holds as stored and gold lacks isn't lost if a
purge of its item, asked for at the transform stage or taken up from landing's, took it out: once the purge is done it
is passed on, stays in n, and is counted in `purged` too, at landing likewise; while the purge is under way it is in
progress. `purged` balances and is no exception. A purge given up explains nothing until it is asked for again and done,
and neither does one done before the record was stored. At point F the receipts of purged records can't be matched by
ID, so that many unmatched ones aren't `mismatched`.

A reprocess's second line at a place is evidenced by its own registry row, and counts once in n. Gold is
read by its plain columns only (item, number, generation, line, chunk, error code), an hour at a time.

### 10.3 Comparing sets, not just counts

Equal counts can hide a lost item and an extra one. So each row also holds two **bucketed set digests**, one of what
came in and one of what went out. For each element, take the SHA-256 of its identifier. Its first 12 bits pick one
of 4,096 buckets, and each bucket keeps a count and the XOR of its elements' hashes. An element is an item ID at
landing and split. From split onwards it is an item ID with its record count (`<item>:<n>`), since that is how the
next stage learns what to expect.

The balance between two points compares one stage's out digest with the next stage's in digest, bucket by bucket.
Equal buckets need nothing more. For a bucket that differs, the balance asks both stages for that bucket's
identifiers and names the difference, which is the **unexplained** line. These are product identifiers only, with
no PHI. That one comparison is both the forward check (lost between stages) and most of §2.1's reverse check (a
record at a stage for an item the stage before never passed on).

### 10.4 The balance and the verdict

`AccountingBalance` reads a period's rows, checks each point's own sum (in = out + failed + in progress) and each
pair of adjacent digests, and gives the verdict: balanced, open (something in progress), or unexplained (listed).
The load test's "exactly once" verdict moves onto it.

### 10.5 The commands

Beside AC2's counting on a schedule (§11), an operator may count and balance a period by hand
(HIPAA-OPERATIONS.md §3.5 is the buyer's guide):

- `accounting-count` (`POST /accounting/counts`, `pipeline.operate`) at each stage counts its point, or points (the
  transform stage counts its own and gold's), from its own stores, and keeps the count in the shared table in place
  of its last.
- `accounting` (`GET /accounting`, `pipeline.view`) at any stage balances the period from the counts kept.
- Both take the period (`--period`, a day or an instant in it; by default the last whole period), and its zone and
  length, which every stage must give alike. Through the CLI they take the shared control schema as `--schema`;
  the control API fills it from `sdh.control.shared-schema`, never from the caller, and refuses them if it is
  unset.
- Each is audited with the stage and the period (`sdh.period`), a balance with its verdict (`sdh.state`).

### 10.6 The set-version check

§2.1's last check, built 2026-12-15 under §9's answers of that day:

- **Signed, in the version:** with `sdh.transform.wstl-signers` set, the transform stage's version ends
  `/signed-<signer>`, the first 12 hex digits of the SHA-256 of the key that signed its set (the key the gold
  provenance's Device names). A set deployed unsigned makes a version without it. The version is stamped on every
  gold row (`stage_version`), in the clear.
- **Deployed then:** at gold's count, each record's version must be one the transform stage had let in
  (`stage_release`) by the time the record was written (`ingested_at`), allowing 5 minutes between the database's
  clock and the pod's. A record made by any other version, or with no version, was made without evidence: its item
  is unbalanced, and the period unexplained.
- **Unsigned:** a record made by a version without the mark balances, and is counted apart as `unsigned_set`. The
  balance names how many, without changing its verdict.
- **What it can't see:** the check proves a record was made by a version the stage let in; that the set was signed
  rests on the stage refusing at start a set whose signature doesn't verify against `wstl-signers`.

## 11. AC2, as built (2026-12-15)

Built 2026-12-15 under §9's answers of that day (DESIGN.md (je)). Left: its cost at scale, measured on the next AWS
run.

### 11.1 Counting on a schedule

- **Settings** (`AccountingSettings`, `sdh.accounting.*`, on every stage's workers): `zone` (`UTC`), `length`
  (`1d`), `interval` (`15m`; `0s` off), `deadline` (`24h`), `grace` (`1h`), `stuck` (`6h`). Zone and length must be
  the same at every stage. The shared control schema is `sdh.control.shared-schema`, the control API's setting;
  without it on a stage's workers that stage counts nothing on its schedule and logs `accounting.no_shared_schema`.
- **The duty** (`AccountingDuty`): a thread of its own on every pod, which counts only while the pod holds the
  stage's duties (`StageDuties.holding()`; the landing node while it holds its intake's lease), so one pod of a
  stage counts and a long count never holds up the reconciler or the claim sweep. Its first run is a minute after
  start, then each interval. Each run counts the period under way and every period whose end is within the
  deadline, oldest first, each in place of its last count, through the same counters as `accounting-count`. A
  count a pod made as it lost the duties is still a true count, and the next holder's replaces it.
- **Its own tables:** the landing node and the transform stage count from tables loaded afresh for each count, never
  refreshing the ones their intake or worker commits through.
- **The table and its schema** are made where missing (`CREATE SCHEMA` and `CREATE TABLE IF NOT EXISTS`, looked
  for first, so a stage without the right finds the reference layout's and runs nothing): the sandbox lays out no
  shared schema for its demo pipelines.
- **Not audited:** a scheduled count reads no record and changes nothing but its count; it is logged
  (`accounting.counted` with the point, period, items, unbalanced, in progress and milliseconds, or
  `accounting.count_failed`).

### 11.2 The report and its reads

- `accounting-periods` (`GET /accounting/periods`, `pipeline.view`): the periods counted, latest first (`--limit`,
  31 by default, up to 366), each with its verdict, when last counted and the reasons.
- `accounting-report` (`GET /accounting/periods/{period}`, `pipeline.view`): one period's report (§3) from the counts
  kept: the verdict, each point's count and open items, each link, when last counted, and each point's Merkle roots
  over what it took in and passed on, as hex. Named by its start, as `accounting-periods` lists it.
- **The Merkle root** (`SetDigest.merkleRoot`): leaves are the SHA-256 of `0x00`, the bucket's number in two bytes,
  its count and its XOR; nodes the SHA-256 of `0x01` and their children; 12 levels over 4,096 buckets. A record's
  presence is shown by recounting its bucket from the bucket's identifiers and its path (`merklePath`, `verify`).
- **Not yet in the report** (§3): the release and set versions in force, and the resend links made or resolved in
  the period; the signature and the `CLOSED` states come with AC3.

## 12. AC3, as built (2026-12-15)

Closing, with the user's four answers of 2026-12-15 (§9): the landing node closes; reports go to the audit
archive's locked store; a late period is counted until it closes; a settled period with exceptions closes with
them.

### 12.1 When a period closes

- **Who:** the landing node, after each of its scheduled counts, while it holds its intake's lease
  (`AccountingCloser`, run by its `AccountingDuty`). It reads every stage's kept counts from the shared table, so it
  needs no rights beyond the table's; its role alone signs with the pipeline's accounting key.
- **Settled:** every point named in `sdh.accounting.stages` has counted the period at least a minute after it ended
  (a grouped item's wait for its commit), and no point has anything in progress, late, stuck or with its total to
  come. Open failures don't hold a period open (§4.1), at whichever stage they are (§10.2).
- **Unchanged across two runs:** the counts' fingerprint (every number and both digests of every point, not when
  they were made) must be the same at two runs an interval apart. A document one stage has passed on and the next
  hasn't yet taken in shows as a difference between them; two equal runs mean nothing was in flight.
- **How it closes:** `CLOSED` if the balance is `BALANCED` and no failure is open; otherwise `CLOSED WITH
  EXCEPTIONS`, for acknowledgement (§4.4, with AC4). An unexplained line closes with exceptions too: it is
  recorded, signed and alerted, rather than held open where it would block nothing.
- **The stages balanced:** `sdh.accounting.stages`, by default all five points. A pipeline with no transform stage
  names `landing`, `split` and `convert`, or its periods would never settle. The reads of §11.2 still show every
  point, so a missing transform shows there as a reason.

### 12.2 The report, signed and kept

- **The report:** §11.2's, plus the pipeline, the period's end and zone, the standing, when it closed, and the
  accounting key's ID and the SHA-256 of its public half. JSON, with no PHI: counts, digests, roots, and item IDs only
  where a stage's sum doesn't hold.
- **Signed** as a JWS (ES256, compact), with the key's ID in its header, by the pipeline's accounting key
  (`sdh.accounting.key`, at the landing node only): a KMS key of its own, apart from the landing node's message
  signing key, so either can be replaced alone. Held where the message signing key is (`sdh.crypto.sign-provider`):
  AWS KMS, GCP KMS, Azure Key Vault, Vault transit, or a local PEM with its pinned public half. Probed with a
  signature at start.
- **Kept** in the audit archive (`sdh.telemetry.journal.archive.*`, required where the key is set), under
  `<location>/<shared control schema>/accounting/<period>.json` (the report) and `.jws` (the signed report). The
  store's own lock keeps them: its retention must be at least six years, or the buyer's longer rule (§4.2). The
  closer only writes new objects; a period is closed once, so it never writes the same one twice.
- **Noted** in `sdh_accounting_period` in the shared schema (`AccountingCloses`): one row a period once late or
  closed, with the standing, when it was found late, when it closed, the signed report's SHA-256 and where it is.
  Written by the landing node only; read by every stage. Then audited, `accounting.period_closed`, with the
  standing, the items landed and the digest.
- **Checking a report:** fetch the `.jws`, check its SHA-256 against the audit event's `sdh.report_digest`, and its
  signature against the accounting key's public half (from the KMS, or pinned at the key ceremony). Someone who may not
  read the archive runs `accounting-verify --schema <s> --period <start> --public-key <base64>` at the landing node
  (2026-12-29, DESIGN.md (lk)): the node reads the report, its amendments and its acknowledgement, and checks each with
  that key. It isn't an independent check of the node itself; the first way is.

### 12.3 Late periods

- A period whose deadline (`sdh.accounting.deadline`, 24 hours after it ends by default) passes before it settles is
  noted `LATE` in the table and audited `accounting.period_late` once, with its verdict and the number of reasons
  its report gives. The landing node keeps a gauge, `sdh.accounting.late_periods`, and the reference rule
  `SdhAccountingPeriodLate` warns while it is above 0 for 15 minutes.
- A late period is counted at every stage on each run until it closes, however long that takes: each run counts
  the periods within the deadline that haven't closed, and before them every period counted and not closed. A
  closed period is never counted again.

### 12.4 Retention waits for the close

- A record stage's registry pruner keeps an item's rows until its period has closed: its rows are what the period
  is counted from. The hold is a bound on the item's UUIDv7 ID (the start of the oldest period counted and not
  closed), so it costs one more condition on the pruner's query. While the periods table can't be read, nothing is
  pruned that run.
- Where the pipeline is accounted and its registry pruned, a record stage refuses to start with
  `sdh.stage.retention.after` shorter than the deadline and a day.
- Stored data's own retentions (`landed_items`, `split_records`) are at least seven days already; a deadline
  raised past six days must stay a day under them, or a late period's landing count would change as its items
  expire. Not checked at start.

### 12.5 The reads

`accounting-periods` and `accounting-report` (§11.2) give each period's standing beside its verdict: `OPEN`, `LATE`,
`CLOSED` or `CLOSED WITH EXCEPTIONS`; the report adds when it was found late, when it closed, and the signed report's
SHA-256 and place.

### 12.6 Tests

`AccountingCloserTest` (Postgres, an in-memory store, a P-256 key): a settled period closes on the second unchanged
run, its JWS verifies with the key and names the standing, and it isn't counted again; a period counted too soon or
changing waits; an open failure closes with exceptions; a late period is noted once, stays counted, and closes
later keeping when it was late. `RegistryPrunerTest.holdsAnItemUntilItsPeriodCloses`: an item finished long ago is
kept while its period hasn't closed, and nothing goes while the table can't be read. The harness's `accounting`
scenario, where the target closes periods (Testcontainers and the sandbox: one-minute periods counted every 15
seconds), waits for the landing node to close the scenario's periods, `CLOSED` with a signed report.

## 13. AC4, as built (2026-12-15)

Amendments and acknowledgement, with the user's four answers of 2026-12-15 (§9): only periods closed with
exceptions are watched; an amendment names each failure that changed; an unexplained line needs a second person to
acknowledge; an unacknowledged period raises an alert after three days.

### 13.1 What is watched

- **Periods closed with exceptions** that still have failures open (`sdh_accounting_period.open_failures > 0`). A
  `CLOSED` period has nothing to resolve and is never looked at again; nor is one closed with exceptions only for an
  unexplained line, since no failure change can explain it (that needs an acknowledgement, §13.3).
- **Who watches:** the stages with a fail store (split, convert, transform), each from its own duties, after each
  scheduled count (`AccountingDuty`, its `Watcher`). Each reads its own failures' events
  (`stage_failure_event`) of the period's items after the period closed, and counts its failures in the period open
  now; it keeps both in the shared schema in one transaction: the changes in `sdh_accounting_change` (once each,
  by period, stage, item, failure number and event), its open failures in `sdh_accounting_open` (in place of the
  last). Item IDs, failure numbers and states only: no PHI, no reason text. Landing and gold hold no failures.
- **What counts as resolved:** any change of state after the close: a retry passed or a resend superseded the
  failure, it was declined, or it was reopened (which opens one again). The amendment gives each change as it is.

### 13.2 Amendments

- **Who:** the landing node's closer, after closing, on each run (`AccountingCloser.amend`). For each watched period
  with changes not yet in an amendment, it reads them and each stage's open failures in one snapshot, so the open
  failures are those after the changes.
- **What it says:** the pipeline, the period, its number (from 1), when, the accounting key's ID and fingerprint,
  the closed report's SHA-256, and the SHA-256 of the amendment before it (for the first, the report's again), so
  the report and its amendments form a chain that can't lose a link unseen; the failures open at the close and
  after; whether the period closed with an unexplained line; the standing after; and per stage, its open failures
  after and its changes (item ID, failure number, event, when, from and to), up to 1,000 a stage, with how many
  more were not listed. The stage's failure list (`GET /failures`) has every one.
- **Signed and kept** like the report (§12.2): a JWS with the accounting key, beside the report as
  `<shared control schema>/accounting/<period>/amendment-<n>.json` and `.jws`, in the audit archive's locked store.
  The report is never rewritten. Then the period's row takes the amendment's number, its open failures and its
  standing, and each change notes the amendment that took it; audited `accounting.period_amended`, with the
  standing after, the changes taken and the amendment's SHA-256.
- **Back to `CLOSED`:** once no failure is open at any stage and the period closed with no unexplained line, its
  standing becomes `CLOSED` and it is no longer watched. Until then each new change makes a new amendment.
- **Each stage's open failures:** as it last reported them, or, until it reports, as its count at the close gave
  them. At these stages each failed unit is one failure, so a count's failed units and a fail store's open failures
  agree.

### 13.3 Acknowledgement

- **The command:** `accounting-acknowledge --period <start> --ticket <ref>`, through the control API
  `POST /accounting/periods/{period}/acknowledge` with `ticket`, at the landing node only (only its role writes a
  period's standing). Permission `accounting.acknowledge`, a new one. Refused for a period not closed with
  exceptions, or already acknowledged: once a period. The ticket is a reference, as for a purge, never free text.
- **Four eyes for an unexplained line:** where the period closed with one, which may be a loss of PHI, the request
  waits for a second person with the same permission (`GET /operations`, approve), and the ticket should hold the
  privacy official's breach assessment (HIPAA.md §6). Open failures alone need one person.
- **Signed:** at its next run the landing node signs the acknowledgement (the period, the report's SHA-256, the
  amendments so far, open failures, whether unexplained, who, when, the ticket, and the approver if any) and keeps
  it beside the report as `<period>/acknowledgement.json` and `.jws`; its SHA-256 goes in the period's row. Audited
  as the control operation `accounting-acknowledge`, with the approver where there was one.
- **Not acknowledged in time:** the landing node keeps a gauge, `sdh.accounting.unacknowledged_periods`: periods
  closed with exceptions, not acknowledged, that closed longer ago than `sdh.accounting.acknowledge-within` (3 days
  by default). The reference rule `SdhAccountingPeriodUnacknowledged` warns while it is above 0 for 15 minutes. A
  period amended back to `CLOSED` no longer counts, acknowledged or not.

### 13.4 The reads

`accounting-report` (and `GET /accounting/periods/{period}`) adds the period's open failures, whether it had an
unexplained line, its amendments, and its acknowledgement: when, by whom, the ticket, the approver and the signed
acknowledgement's SHA-256.

### 13.5 Database

Two tables in the shared schema, `sdh_accounting_change` and `sdh_accounting_open`, and eight columns on
`sdh_accounting_period` (`open_failures`, `unexplained`, `amendments`, `acknowledged_at`, `acknowledged_by`,
`ticket`, `approved_by`, `acknowledgement_digest`), in the reference layout with their grants: split, convert and
transform insert changes and keep their open failures; the landing node reads both and marks changes amended. The
stages make them where they may (the sandbox); the landing node adds the columns to a table made before.

### 13.6 Tests

`AccountingChangesTest` (Postgres): a stage's events of a period after its close are read, not those before or of
another period or stage, with its open failures; kept once; pending until marked amended. `AccountingCloserTest`:
a period closed with two failures open is amended as each is resolved, each amendment's JWS verifies and chains to
the one before, the second leaves none open and the period becomes `CLOSED`; a run with nothing new amends
nothing; an acknowledgement is signed and kept once, and an unacknowledged period counts for the alert only after
the setting's time. `AccountingCommandsTest`: an acknowledgement is taken once, under a ticket, needs four eyes only
for an unexplained line, and is refused for a period closed clean or not closed. The harness's `accounting`
scenario, where the target closes periods: a document that can't be converted fails, its period closes with
exceptions, a viewer can't acknowledge it, a reviewer does once, the failure is declined, and the period is
amended back to `CLOSED` with its acknowledgement signed.


## 14. AC5, as built (2026-12-15)

The producer's control totals, point A (§5), with the user's answers of 2026-12-14 and 2026-12-15 (§9): every form
is built (manifests, push headers, queue attributes, a table's own counts); whether producers must declare is a
setting of each intake; a count that doesn't match is an exception at A, never a failed item.

### 14.1 What a producer declares, by intake

| Intake | How the producer declares | What is checked |
|---|---|---|
| Directory, SFTP, SMB, S3, Azure Blob, GCS | A manifest, `<anything>.sdh-manifest`, beside the files, in the same folder, matching the intake's `include` pattern and made ready as the files are (settled, or with its marker) | Each file named arrived, with the size and SHA-256 declared, if declared; split found the documents declared, if declared |
| HTTP push | `SDH-Batch: <batch>` on each request, and `SDH-Document-Count: <n>` if known; then `POST /intakes/<intake>/batches/<batch>/close` with `{"requests": n, "documents": m}` (`documents` optional) | The requests closed with all arrived; each request's documents, or the batch's total where only the close gave one |
| Queue | Message attributes (or headers) `sdh_batch` and `sdh_batch_count` (the batch's messages), named as `sdh_replaces` is so every broker carries them | The batch's messages all arrived |
| Iceberg table | Nothing: each append snapshot declares its own added data files, and each file its own record count | Every Parquet file the snapshot added arrived (a file skipped, encrypted or not Parquet, is missing); split found each file's records |

The manifest's form, `docs/schemas/sdh-manifest.schema.json`:

```json
{"batchId": "2026-12-15-run-7",
 "files": [{"name": "a.xml", "size": 1024, "sha256": "<64 hex digits>", "documents": 1},
           {"name": "sub/b.csv"}]}
```

Only `name` is needed: a file's name relative to the manifest's folder (no `..`, not absolute). A batch ID is 1 to
128 letters, digits, `.`, `_`, `:` or `-`, starting with a letter or digit; it is kept in the clear and shown in
reports, so **a producer must never make it from patient details**. File names are hashed with the ID key, as a
landed file's path is, and never kept or logged. A manifest is at most 16 MiB and 100,000 files. Formats with
their own counts (X12, EDIFACT) are checked at split as before, failing the item (`PARSE_X12_CONTROL_MISMATCH`,
`PARSE_EDIFACT_CONTROL_MISMATCH`); a CSV declares its rows only through a manifest or the push header (no trailer
row).

### 14.2 How landing keeps it

- **Manifests** are read by the landing node once ready, never landed as items, and then finished with at the
  source as a landed file is (moved, renamed or deleted, by the intake's `access`); audited
  `accounting.manifest_read` (the files named, the manifest's sighting). One that isn't valid is audited
  `accounting.manifest_refused` with why but none of its content, declares nothing, and is finished with too. The
  same manifest seen again declares nothing more; a second manifest naming a batch kept already adds only files not
  in it.
- **Files** landed before their manifest are found in the ledger by their reference's hash when the manifest is
  read; files landed after are matched as they land. Each declared file keeps the first item it landed as: a later
  version of the same file is a new item, undeclared.
- **Push:** a request's `SDH-Batch` is kept when it lands (or is replayed); a close is kept once
  (`accounting.batch_closed`), and a close repeated with other totals is answered `409` with what the batch was
  closed with. `SDH-Document-Count` without `SDH-Batch`, or either not valid, is refused `400` before landing.
- **Queue:** each landed batch item keeps the producer's batches its messages name, counting the messages; a
  message whose attributes aren't valid is landed all the same, in no batch, and audited
  `accounting.batch_header_refused`.
- **Where kept:** two tables in the shared control schema, `sdh_accounting_batch` and `sdh_accounting_declared`
  (`AccountingDeclared`), written by the landing node only and read by split; keyed hashes of references, batch IDs,
  item IDs, sizes, digests and counts only. Where `sdh.control.shared-schema` isn't set, nothing is kept and a
  manifest is landed as any other file (as before AC5).
- **Never holding up landing:** a declaration that can't be kept is logged and tried again with the next item's;
  only its count is late.

### 14.3 The producer's point in the count

The landing node counts point A beside its own, from the same items (`ProducerAccounting`), as stage `producer`;
`accounting-count` at landing answers both. For each period:

- **An item of the period** with declared units: each unit is in; passed on if it arrived as declared, else not as
  declared (`mismatched`). A queue's or table's item only shows it was declared: its units are counted with its
  batch.
- **An item with none:** `undeclared`, which balances, at an intake with `sdh.landing.declarations: allowed` (the
  default); at one with `required`, a unit still to come within `sdh.accounting.declaration-wait` (6 hours by
  default), then not as declared.
- **A batch first declared in the period:** its units still to come within the wait, then each not as declared; a
  push batch not closed in the wait counts as one unit not as declared; a queue's or table's units in and passed as
  they arrive, any beyond the count declared not as declared. A file's missing unit is counted in the period its
  manifest was read in; each file that arrived, in its own item's period.
- **Split's check:** split counts, as `mismatched`, each of the period's items whose documents differ from those
  declared for it, and each push batch closed in the period whose documents were declared only on the close and
  whose items, all split, hold another number. They still pass on.

The producer's point is shown first in the balance and the report, and checked like any point (its own sum holds,
its units open keep the period from closing), but never linked to landing: items no producer declared land too.
Anything not as declared, at A or at split, closes the period **with exceptions** (§12.1), to be acknowledged
(§13.3); unlike a failure, it is not watched for amendments, since a file arriving late is counted in its own
period.

### 14.4 Settings

| Setting | Default | Meaning |
|---|---|---|
| `sdh.landing.declarations` | `allowed` | `allowed`: an undeclared item is counted as such and balances. `required`: it is an exception once the wait passes, so its period closes with exceptions |
| `sdh.accounting.declaration-wait` | `6h`, or `deadline` if shorter | How long a declared unit (a file, a request, a close, a message) may be still to come before it is an exception; positive and no longer than `sdh.accounting.deadline`. The count command uses the default |

### 14.5 Database and upgrade

The two tables, and two columns on `sdh_accounting_count` (`undeclared`, `mismatched`), in the reference layout:
the landing role may write the tables, split may read them. The landing node makes the tables where it may (the
sandbox), and the counts' columns are added to a table made before.

### 14.6 Tests

`ManifestTest`: a manifest's fields, and what it may not hold, refused without quoting it. `ProducerAccountingTest`
(Postgres): a manifest's files matched, with another digest, and missing (open within the wait, an exception
after); undeclared items where declaring is required; a push batch closed short and a queue batch short, a close
repeated keeping its first totals; the balance showing the producer's point first, unlinked.
`StageAccountingTest`: split counts an item whose documents differ from its manifest's, and a push batch whose
documents differ from its close. `IntakeServiceTest`: a manifest is read and not landed, matches a file landed
before it and one after (with another digest), and one not valid is finished with. The harness's `accounting`
scenario pushes its items under a batch with their documents, closes it, and checks the producer's point at
landing and that split found the documents declared.

## 15. AC6, as built (2026-12-15)

Point F, gold to the buyer's FHIR server, after the user's "Committed. Let's start AC6." and the four answers of §9.
Loading gold into the buyer's server stays the buyer's (§6); the pipeline gives the loader gold's list and keeps what
the loader reports back.

### 15.1 What the buyer's loader does

The loader is a service identity holding `accounting.deliver` and nothing else (`sdh-fhir-loader` in the reference
role mappings). At the transform stage's control API, for each period:

1. **Lists gold's records:** `GET /api/v1/accounting/periods/{period}/gold`, a page at a time in item order, each
   record of an item's latest generation by its item, number and record ID. A page ends with an item and holds
   about `limit` records (1,000 by default, at most 10,000); `next` is the item to give as `after` for the next
   page, null on the last. Give `zone` and `length` when the pipeline's periods aren't UTC days.
2. **Loads them** as it already does, through `connector-queue-reader`, which names each record by the same ID.
3. **Reports what its FHIR server did:** `POST /api/v1/accounting/periods/{period}/delivered` with a `reason` and
   `receipts`, up to 10,000 a request, each `{"recordId": ..., "outcome": "accepted" | "rejected", "status": <HTTP
   status>}`. Never the server's message: it may quote the record. A receipt sent again is left alone, so a loader
   may retry; a later receipt of a record (a retry that was accepted) replaces its outcome.

Record IDs are keyed hashes of content: no PHI is listed or kept.

### 15.2 The count

The transform stage counts point F, named `delivered`, beside gold, in the same reading of gold's plain columns
(`OutputAccounting.count(span, Delivery)`). Each gold record of the period, in its item's latest generation, is one
unit, so `delivered` counts what gold counts. A record ID made more than once (the same document sent twice makes the
same records) is one resource for the loader and one receipt, which every gold record of that ID takes: a rejected
ID gold holds twice is two records failed. The count reads gold an hour's slice at a time; a receipt for a record
gold lacks is found by matching the receipts against every slice, the matched IDs kept as 64-bit fingerprints
(8 bytes each; at 15 million records a day a collision, near 1 in 10^5, would hide one such receipt). Found on the
sandbox on 2026-12-20, where the check's documents are ones it sent before: the count took the distinct IDs of each
slice, so an ID gold held in three slices was counted three times (7 IDs, 21 `in`). The loader stand-in reports
each ID once, and HIPAA-OPERATIONS §3.5 tells buyers to
(`OutputAccountingTest.countsEachGoldRecordOfARecordIdSentTwice`).

| A record | Counted as |
|---|---|
| Accepted | passed |
| Rejected | failed and open: an exception |
| Not reported, where the period is waited for | in progress, until the wait is over; then failed and open (not delivered) |
| Not reported, where it isn't | `undeclared`: "not reported", and balances |
| Reported, but not one of gold's records of the period | `mismatched`: an exception |

A period is waited for where `sdh.accounting.receipts: required`, or, where `optional` (the default), once any
receipt is reported for it. The wait is the deadline less an hour (half the deadline if that is two hours or
less), so the period closes, with exceptions, by its deadline (`AccountingSettings.receiptWait`). The balance shows
`delivered` last, after gold, never linked: the loader may load from several periods at once.

Receipts after a period closed: the transform stage's duty finds each closed period with receipts taken since its
close that it hasn't checked (`AccountingReceipts.closedWithNewReceipts`), counts the period's delivery again, and
keeps each record's change of outcome since the close and the records now rejected or not delivered, in one
transaction (`DeliveryWatch`, into `sdh_accounting_change`, whose new `record_id` names the record, and
`sdh_accounting_open`). The landing node signs them into the period's next amendment, now for any closed period
with changes pending (`AccountingCloses.amendable`), not only those closed with exceptions. A period that closed
"not reported" and then gets its receipts is amended, and stays `CLOSED`; one whose delivery exceptions are all
resolved goes back to `CLOSED`, unless it also had something not as declared (§14), which stays until acknowledged.

### 15.3 Settings and permission

| Setting | Default | Meaning |
|---|---|---|
| `sdh.accounting.receipts` | `optional` | At the transform stage: `optional` closes a period without receipts, F shown as not reported, and waits for every record once any is reported; `required` always waits, so a loader that doesn't report makes every period close with exceptions |

`accounting.deliver` (IDENTITY.md §4) covers both operations, at the transform stage only; elsewhere they are
refused.

### 15.4 Database and upgrade

`sdh_accounting_receipt` (period, record ID, change number, outcome, status, time), and the column `record_id` on
`sdh_accounting_change`, in the shared control schema (`AccountingReceipts.ddl`, `AccountingChanges.upgrades`,
deploy/reference/postgres-layout.sql): the transform role reads and writes receipts. UPGRADES.md §3.10 step 8.

### 15.5 Tests

`AccountingReceiptsTest`: a receipt sent again is left alone, a change is kept as the record's next, many records
are read back, and what isn't a receipt is refused. `OutputAccountingTest`: point F with no receipts (not reported),
required (in progress), with receipts (accepted, rejected, waited for, then not delivered, one not gold's), and the
balance's reasons; gold listed a page at a time; and receipts after a close turned into an amendment's changes, the
period then amendable. `DeliveryCommandsTest`: the receipts' lines. The harness's `accounting` scenario checks that
a viewer can't list gold and that the loader is refused at a stage without it; harness pipelines have no transform
stage, so the count itself runs on AWS, with the load test, and on the sandbox's demo pipeline: `sandbox.sh
accounting-check` (2026-12-20, SANDBOX.md), with `scripts/fhir-loader.py` standing in for the buyer's loader on the
transform stage's mtls control API.

## 16. AC7, as built (2026-12-15)

The buyer runbook and the drill, after the user's "Yes, start AC7" and the three answers of §9.

### 16.1 The runbook

[ACCOUNTING-RUNBOOK.md](ACCOUNTING-RUNBOOK.md): who does what; the operations lead's daily review; each line a
report can show, what it means, who acts and what to do; finding the document behind an unexplained line; signing
off a period; the privacy official's weekly review; the quarterly drill; what to keep. HIPAA-OPERATIONS.md §3.5
points to it.

### 16.2 Naming an unexplained item: `accounting-bucket`

The balance named only the buckets where two stages differ (§10.3 meant the stages to be asked for those buckets'
identifiers, and that wasn't built). `accounting-bucket` (`GET /accounting/periods/{period}/buckets/{bucket}`,
`pipeline.view`, any stage) counts the stage's points of the period afresh and lists, for one bucket, each
identifier coming in and passed on: item IDs, or `<item>:<n>` from split on. Asked at both stages of a link, what
one has and the other hasn't is the item. Nothing is kept.

### 16.3 The drill: `accounting-drill`

`accounting-drill` (`POST /accounting/periods/{period}/drill`, `pipeline.operate`, any stage, with `itemId` and a
`ticket`) recounts the period at the stage leaving the item out, as if lost there, and balances that against the
other stages' kept counts in place of the stage's own. `CAUGHT` where a link newly differs (against the balance of
the kept counts alone) in a bucket of one of the item's identifiers; `MISSED` otherwise. The balance is
`UNEXPLAINED` for a closed period, `OPEN` while something in it is open, since a link differing then may be a
document in flight (§10.4). Refused if the stage holds no such item in the period. It deletes nothing and keeps
and signs nothing, so it is safe on a pipeline holding PHI; it is audited (`accounting-drill`: stage, period, item,
ticket, `caught` or `missed`).

Both work through `CountProbe`, bound to the counting thread with a `ScopedValue` for one count: every
`PointTally` started under it reports each item it adds, and leaves out the drill's item. The counters themselves
are unchanged.

What the drill doesn't show, the tests and the harness do: that periods close, are signed and amended, and raise
their alerts (`AccountingCloserTest`, `AccountingDutyTest`, the harness's `accounting` scenario).

The stages balanced, fixed the same day at the user's "Fix it now": the read commands (`accounting`,
`accounting-periods`, `accounting-report`) and the drill balanced over every stage, while the closer balanced over
`sdh.accounting.stages`, so in a pipeline without a transform stage a closed period read `OPEN`. They now take
`--stages` (checked by `AccountingBalance.stages`, as the setting is), and the control API gives them the stage's
own `sdh.accounting.stages`, never the caller's, as it gives `--schema`. The CLI takes `--stages` by hand.

### 16.4 Tests

`AccountingCommandsTest.drillsALostItemAndNamesItsBucket`: a drill at split catches the item lost between landing
and split in its bucket and keeps nothing, landing's bucket names the item, and a drill of an item split doesn't
hold, or without a ticket, is refused. `OperationsTest`: both commands' permissions and kinds. The harness's
`accounting` scenario: a viewer can't drill; a drill at split of a closed period's item is `CAUGHT`; and its bucket,
listed at landing, names the item.
