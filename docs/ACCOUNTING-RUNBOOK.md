# Runbook: the daily accounting review, its exceptions and the drill

Status: **Written 2026-12-15**, for the product as built through DESIGN.md revision (je): pipeline accounting AC1
to AC7 ([PIPELINE-ACCOUNTING.md](PIPELINE-ACCOUNTING.md)) · For the buyer's people who run a pipeline: the
operations lead, the privacy official and their delegates, operators, the team that runs the FHIR loader, and
whoever deals with each producer · Companion to [HIPAA-OPERATIONS.md](HIPAA-OPERATIONS.md) §3.5 (the settings,
what producers and the loader send, the standings and how to check a signed report) and
[DATA-FAULT-RUNBOOK.md](DATA-FAULT-RUNBOOK.md) (diagnosing and fixing a document that fails or comes out wrong).

The pipeline accounts for every document it takes in, by period: what each producer declared, what landing took
in, what each stage passed on, what gold holds and, if your loader reports, what your FHIR server accepted. Each
period closes on its own once settled, and its report is signed and kept for six years where nobody can change it.
This runbook is what people do with that: read it every working day, act on each exception, sign it off, review it
each week, and prove every quarter that it would catch a lost document.

**The regulatory readings are the vendor's,** made to design the product ([HIPAA.md](HIPAA.md) §9). They are not
legal advice. Your privacy and security officials decide how the rules apply to your organization.

## Contents

1. [Who does what](#1-who-does-what)
2. [The daily review](#2-the-daily-review)
3. [Each exception: what it means and who acts](#3-each-exception-what-it-means-and-who-acts)
4. [Finding the document behind an unexplained line](#4-finding-the-document-behind-an-unexplained-line)
5. [Signing off a period](#5-signing-off-a-period)
6. [The weekly privacy review](#6-the-weekly-privacy-review)
7. [The drill](#7-the-drill)
8. [What to keep, and for how long](#8-what-to-keep-and-for-how-long)
9. [Quick reference](#9-quick-reference)

## 1. Who does what

| Who | Does | Holds |
|---|---|---|
| **Operations lead**, or a named delegate on their day off | The daily review (§2): reads the periods, works or hands on each exception, signs off periods closed with exceptions (§5) | `pipeline.view`, `accounting.acknowledge` (`sdh-accounting-reviewers`) |
| **Privacy official**, or a named delegate | The weekly review (§6). Assesses every unexplained line as a possible breach, and approves the sign-off of a period that had one (four eyes) | `pipeline.view`, `accounting.acknowledge` |
| **Operators** | Count a period by hand when asked, run `stuck`, retries and resends, look up an unexplained document (§4), run the drill (§7) | `pipeline.view`, `pipeline.operate` |
| **Producer contact**, the person who deals with each producer | Asks the producer what was sent when a batch is not as declared, and agrees the fix | none in the pipeline |
| **Loader team**, who run the job that loads gold into your FHIR server | Reports each record's outcome (HIPAA-OPERATIONS.md §3.5), and loads again what was rejected or not delivered | `accounting.deliver`, on the loader's service identity only: a client certificate on the transform stage's mTLS control API (CONTROL-API-DEPLOYMENT.md §2.3), since a token without a person's MFA is refused |
| **Platform administrator** | The settings, the accounting key, the alerts | the deployment |

Fill `sdh-accounting-reviewers` with at least two people, the operations lead and the privacy official or their
delegate, or a period with an unexplained line can never be signed off.

## 2. The daily review

Each working day, the operations lead, in about ten minutes when all is well:

1. **Check the alerts** from the night: `SdhAccountingPeriodLate` (a period past its deadline, 24 hours by default,
   and still not closed) and `SdhAccountingPeriodUnacknowledged` (a period closed with exceptions and not signed off
   within `acknowledge-within`, 3 days by default).
2. **List the periods**, at any stage's control API, with `pipeline.view`:

   ```
   GET /api/v1/accounting/periods?limit=7
   ```

   or, in a stage's pod, `accounting-periods --schema control_<pipeline> --limit 7`. Each period shows its standing
   and its verdict.
3. **For each period**, by its standing:

   | Standing | Do |
   |---|---|
   | `CLOSED` | Nothing. |
   | `OPEN`, the current period or yesterday's | Nothing yet: it closes on its own about half an hour after it ends, once settled. |
   | `LATE` | Read its report (`GET /api/v1/accounting/periods/<period>`) and act on what holds it (§3): usually documents in progress or a stage that hasn't counted. |
   | `CLOSED WITH EXCEPTIONS`, not yet signed off | Read its report and amendments, and work each exception (§3). Then sign it off (§5). |

4. **Write down** in the day's log (your ticket system, or the operations log you keep for HIPAA) the periods
   reviewed, each exception found and the ticket it went to. One line per period is enough for a clean day.

A period's report lists, per point, what came in, what was passed on, what failed and is still open, what is in
progress, late or stuck, and each stage set against the next. Its reasons say, in words, what stops it balancing.

## 3. Each exception: what it means and who acts

Each line a report can show, at the point it shows at. "An exception" means the period closes `CLOSED WITH
EXCEPTIONS` and must be signed off (§5).

| The report shows | Means | Who acts | What to do |
|---|---|---|---|
| A stage "hasn't counted the period" | Its counting isn't running: it isn't given the shared control schema, `interval` is `0s`, or its duties pod is down | Operator, then platform administrator | Count it by hand (HIPAA-OPERATIONS.md §3.5) and fix the setting or the pod. Not an exception; the period stays `OPEN`, then `LATE`. |
| In progress, late or stuck | Documents not yet through a stage | Operator | Run `stuck` at that stage, and act on what it says (a paused stage, a claim not released). Not an exception unless it outlasts the deadline, when the period is `LATE`. |
| Failed and open, at split, convert or transform | A document the stage couldn't take further | Operator | The failure workflow: `failures`, then retry, a resend from the producer, or decline under a ticket ([STAGES.md](STAGES.md) §15). For a fault in the mapping, DATA-FAULT-RUNBOOK.md. Each change is signed into the period's next amendment; once none is open, the period returns to `CLOSED`. |
| Purged by request, at `landing` or `gold` | An operator's approved purge took these documents or records out after they were passed on | Nobody | Not an exception. The purge's ticket and approval are in the audit journal (`data.purged`). |
| Undeclared, at `producer`, where the intake requires declarations | A batch arrived that no producer declared | Producer contact | Ask the producer to declare its batches (HIPAA-OPERATIONS.md §3.5 says how, by intake). Where declarations are only `allowed`, undeclared items balance and are only shown. |
| Not as declared (`mismatched`), at `producer` | A declared file, request or message never arrived, or arrived with another size, digest or document count, or a batch wasn't closed in time | Producer contact | Ask the producer what was sent. If something is missing, ask for it again: it lands in its own period. Record the answer in the sign-off ticket. The document that did arrive was processed as usual. |
| Rejected, at `delivered` | Your FHIR server refused a gold record | Loader team | Read the server's own log for why, fix the record's cause (the server, or the mapping: DATA-FAULT-RUNBOOK.md §11), load it again and report it. The new receipt amends the period. |
| Not delivered, at `delivered` | Your loader reported some of the period's records but not this one, by an hour before the deadline | Loader team | Load and report it. If the loader skipped it, that is a loader fault to fix. |
| Not reported, at `delivered` | Your loader sent no receipts for the period, and receipts are `optional` | Loader team, if you mean to report | Not an exception: delivery simply wasn't checked. Set `receipts: required` once the loader reports, so one that stops is caught. |
| Reported but not gold's, at `delivered` | A receipt named a record that isn't in the period's gold: the wrong period, or a mistyped ID | Loader team | Find why the loader sent it. Stays an exception until signed off. |
| Made by an unsigned set, at `gold` | Set signing is off | Platform administrator | Not an exception. Turn signing on before real PHI (HIPAA-OPERATIONS.md §3.5). |
| **Unexplained:** "passed on N, took in M; K buckets differ", a stage's own count not adding up, or a gold record made by a set version not deployed then | A document lost between two stages, one made without evidence, or a fault in the product's own bookkeeping | Operator finds it (§4); **privacy official** assesses | Find the document (§4). Open a ticket at once and tell the privacy official the same day: a lost document may be a breach to assess ([HIPAA.md](HIPAA.md) §6). Until found otherwise, treat it as a security incident (HIPAA-OPERATIONS.md §6). Report a fault in the product to the vendor. |

## 4. Finding the document behind an unexplained line

The report says which two stages differ, and in which **buckets**: the 4,096 slices each stage's set of documents
is kept in. Each bucket holds about 1 in 4,096 of the period's documents, by item ID, so listing one names the
difference without listing the rest. Item IDs are product identifiers, never PHI.

1. From the report, note the period, the two stages (`from` and `to` of the link that differs) and its
   `differingBuckets`.
2. For each bucket, list it at **both** stages, with `pipeline.view`:

   ```
   GET /api/v1/accounting/periods/<period>/buckets/<bucket>
   ```

   at the `from` stage's control API and at the `to` stage's, or `accounting-bucket --schema control_<pipeline>
   --period <period> --bucket <n>` in each stage's pod. Add `zone` and `length` if your periods aren't UTC days.
   Each answer lists what the stage counted in that bucket, coming in (`in`) and passed on (`out`): item IDs, or
   `<item>:<records>` from split on.
3. Compare the `from` stage's `out` with the `to` stage's `in`. An identifier only at `from` was **lost** on the
   way; one only at `to` was **made without evidence**. A different `:<records>` means the stages disagree on how
   many records the item has.
4. Look the item up: `status --item <id>` and `lineage` at each stage (DATA-FAULT-RUNBOOK.md §6), to see where it
   stopped. Open a debug case if the cause isn't clear.
5. Write the item, the stages and what you found in the ticket, for the privacy official's assessment (§6).

Where the stage's own count doesn't add up, the report names up to 100 items itself: start at step 4 with those.

## 5. Signing off a period

A period `CLOSED WITH EXCEPTIONS` is signed off once each exception is worked (fixed, or accepted with a reason),
under a ticket, at the **landing node's** control API, with `accounting.acknowledge`:

```
POST /api/v1/accounting/periods/<period>/acknowledge   {"reason": "...", "ticket": "OPS-1234"}
```

or `accounting-acknowledge --schema control_<pipeline> --period <period> --ticket OPS-1234`.

- **The ticket** holds the review: each exception, what was done, and for a producer or loader exception, what they
  said. A reference such as `OPS-1234`, never free text.
- **A period with an unexplained line** waits for a second person with the same permission, the privacy official or
  their delegate, to approve it (`GET /api/v1/operations`), and its ticket must hold their breach assessment. Under
  the `hipaa` profile the CLI can't take it.
- **Once a period.** The landing node signs the sign-off and keeps it beside the report. Later amendments still
  arrive and are signed as failures change.
- **A period that returns to `CLOSED` by itself**, its exceptions all resolved by amendments, needs no sign-off,
  unless it had a producer exception, which stays until signed off.

## 6. The weekly privacy review

Once a week, the privacy official or their delegate:

1. Lists the week's periods (`GET /api/v1/accounting/periods?limit=7`, more for shorter periods), and checks that
   each is `CLOSED`, or `CLOSED WITH EXCEPTIONS` and signed off, or being worked under a ticket.
2. Reads each sign-off's ticket: was each exception worked, and does any accepted exception leave a document
   unaccounted for?
3. **Decides on each unexplained line**: a breach to assess under § 164.402, or shown not to be one (the document
   found, and why the stages disagreed recorded). Records the decision in the ticket, and approves the sign-off
   (§5).
4. Checks that the daily reviews happened: a log line for each working day.
5. Spot-checks one closed period's signed report against its audit event (HIPAA-OPERATIONS.md §3.5, "Checking a
   closed period's report").

## 7. The drill

The drill proves, on your own pipeline and data, that the report would catch a lost document. It recounts a past
period at one stage leaving one document out, as if it were lost there, and balances that against the other
stages' counts. **It deletes nothing and keeps and signs nothing:** it is safe on a pipeline holding real PHI, and
the period's real report is untouched.

**When:** every quarter, and after any upgrade that changes the accounting (its release notes say so; [UPGRADES.md](security/UPGRADES.md)
§3.10 lists them). Each drill has its own ticket.

**Who:** an operator, with `pipeline.operate`, watched by the operations lead.

**Steps:**

1. **Choose a closed period**, `CLOSED` if you have one, a few days old. A period that is still open shows only
   `OPEN`, not `UNEXPLAINED`, while things are in flight.
2. **Choose a stage.** Rotate each quarter: landing, split, convert, transform. After an upgrade, drill every stage.
3. **Choose a document** the stage holds in that period. List any bucket at that stage
   (`GET /api/v1/accounting/periods/<period>/buckets/0`, or another number if it's empty) and take an item ID from
   an `in` line (the part before any `:`).
4. **Run the drill** at that stage:

   ```
   POST /api/v1/accounting/periods/<period>/drill   {"reason": "quarterly drill", "itemId": "<item>", "ticket": "DRILL-2027-Q1"}
   ```

   or `accounting-drill --schema control_<pipeline> --period <period> --item <item> --ticket DRILL-2027-Q1`.
5. **Read the outcome.**
   - **`CAUGHT`**, with the balance `UNEXPLAINED`: the drill passed. The answer names the buckets that differ,
     which include the document's. Optionally, list that bucket at the stage before (§4) and see the document named
     there and missing from the drill.
   - **`MISSED`**: the report would **not** have caught that document lost. Stop: tell the privacy official and the
     vendor the same day, under the ticket, and treat the accounting as unreliable until the vendor's fix is
     deployed and a drill passes. Keep the periods' other records (failures, the audit trail) as the evidence
     meanwhile.
   - **Refused** "holds no such item": the stage doesn't hold that document in that period. Choose another.
6. **Keep the evidence:** the drill's full answer (JSON) in the ticket, with the period, stage, item and outcome.
   The drill is audited `accounting-drill` with the stage, period, item, ticket and `caught` or `missed`.

The drill shows the counting, the set digests and the narrowing to a bucket on your pipeline. That periods close,
are signed and raise their alerts is shown by the product's own tests and its release harness (PIPELINE-ACCOUNTING.md
§16).

## 8. What to keep, and for how long

| What | Where | How long |
|---|---|---|
| Each period's signed report, its amendments and sign-off | The audit archive, under `accounting/`, locked by the store | Six years, by the store's lock (§ 164.316(b)(2)) |
| The audit events of each count, balance, sign-off and drill | The audit journal and its archive | As your audit retention, at least six years |
| The daily log, sign-off tickets, breach assessments and drill tickets | Your ticket system | Six years from the later of their making or last effect (§ 164.316(b)(2)) |

## 9. Quick reference

| To | Call, at | CLI, in the stage's pod | Permission |
|---|---|---|---|
| List the periods | `GET /api/v1/accounting/periods`, any stage | `accounting-periods` | `pipeline.view` |
| Read a period's report | `GET /api/v1/accounting/periods/<period>`, any stage | `accounting-report --period <period>` | `pipeline.view` |
| Check a closed period's signature | in the landing node's pod only | `accounting-verify --period <period> --public-key <base64>` | `pipeline.view` |
| Balance a period from the counts kept | `GET /api/v1/accounting?period=<period>`, any stage | `accounting --period <period>` | `pipeline.view` |
| Count a stage's point by hand | `POST /api/v1/accounting/counts`, each stage | `accounting-count --period <period>` | `pipeline.operate` |
| List one bucket | `GET /api/v1/accounting/periods/<period>/buckets/<n>`, each stage | `accounting-bucket --period <period> --bucket <n>` | `pipeline.view` |
| Sign off a period | `POST /api/v1/accounting/periods/<period>/acknowledge`, landing | `accounting-acknowledge --period <period> --ticket <ref>` | `accounting.acknowledge` |
| Run the drill | `POST /api/v1/accounting/periods/<period>/drill`, the stage drilled | `accounting-drill --period <period> --item <id> --ticket <ref>` | `pipeline.operate` |

Every CLI command also takes `--schema control_<pipeline>`, `--zone` and `--length` where your periods aren't UTC
days, and `--stages` (as `sdh.accounting.stages`) where your pipeline has no transform stage. The control API fills
in the schema and the stages from the stage's own settings. Every call through the API takes a `reason`.
