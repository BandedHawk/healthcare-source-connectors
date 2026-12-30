# Runbook: a data fault, from report to a verified fix

Status: **Written 2026-12-08**, for the product as built through DESIGN.md revision (ie): debug access DA1 to DA8,
with DA7a, and the tier 0x export form (DA4). The agreements it relies on are drafts for counsel
([agreements/](agreements/README.md)) · For the
buyer's people who run a pipeline (operators, debuggers, verifiers, the security official and their delegates, the
delivery team for the buyer's own WSTL sets) and, under a business associate agreement, the vendor's engineers ·
Companion to [HIPAA-OPERATIONS.md](HIPAA-OPERATIONS.md) §9 and §9.1 (the approver's duties and a debug case's
calls), [DEBUG-ACCESS.md](DEBUG-ACCESS.md) (why the tiers are as they are) and [HIPAA.md](HIPAA.md) (the rules, as
read).

This runbook takes a fault in the data passing through the pipeline (a document a stage fails, or one it passes
with the wrong result) from the first report to a fix that is deployed, applied to the data and verified by
someone other than whoever diagnosed it. It says, at each step, who acts, what they may see, which call or command
they use, and which rule shapes that step.

**The regulatory readings are the vendor's,** made to design the product (HIPAA.md §9 says what was read and
when). They are not legal advice. The buyer's privacy and security officials decide how the rules apply to their
organization, and state law may be stricter (§ 160.203(b)).

## Contents

1. [The rules behind every step](#1-the-rules-behind-every-step)
2. [Who does what](#2-who-does-what)
   1. [The agreements a step needs](#21-the-agreements-a-step-needs)
3. [The debug flow at a glance](#3-the-debug-flow-at-a-glance)
4. [The tiers of access](#4-the-tiers-of-access)
5. [Habits for every step](#5-habits-for-every-step)
6. [Triage: where is the fault, and what kind is it?](#6-triage-where-is-the-fault-and-what-kind-is-it)
7. [Landing](#7-landing)
8. [Split](#8-split)
9. [Convert](#9-convert)
10. [Transform, step by step](#10-transform-step-by-step)
    1. [Open the ticket](#101-open-the-ticket)
    2. [Read what is already kept](#102-read-what-is-already-kept)
    3. [Tier 0: the shape and the coverage](#103-tier-0-the-shape-and-the-coverage)
    4. [Decide what kind of fault it is](#104-decide-what-kind-of-fault-it-is)
    5. [Reproduce it with a synthetic copy](#105-reproduce-it-with-a-synthetic-copy)
    6. [Open a debug case](#106-open-a-debug-case)
    7. [Diagnose under a grant: lineage and the replay](#107-diagnose-under-a-grant-lineage-and-the-replay)
    8. [Write the fix](#108-write-the-fix)
    9. [Check the fix on the real records, before it is signed](#109-check-the-fix-on-the-real-records-before-it-is-signed)
    10. [Review, sign and deploy](#1010-review-sign-and-deploy)
    11. [Apply the fix to the data](#1011-apply-the-fix-to-the-data)
    12. [End each grant](#1012-end-each-grant)
    13. [Verify, by someone else](#1013-verify-by-someone-else)
    14. [Close the case](#1014-close-the-case)
11. [Downstream of gold](#11-downstream-of-gold)
12. [When a data fault is more than that](#12-when-a-data-fault-is-more-than-that)
    1. [A security incident, or a breach](#121-a-security-incident-or-a-breach)
    2. [Restricted records: DS4P labels and Part 2](#122-restricted-records-ds4p-labels-and-part-2)
    3. [The vendor's engineers](#123-the-vendors-engineers)
    4. [Plaintext: the break-glass](#124-plaintext-the-break-glass)
13. [What to keep, and for how long](#13-what-to-keep-and-for-how-long)
14. [Findings and fixes, tier by tier](#14-findings-and-fixes-tier-by-tier)
    1. [One fault, seen at each tier](#141-one-fault-seen-at-each-tier)
    2. [What each tier shows, what it usually means, and the fix](#142-what-each-tier-shows-what-it-usually-means-and-the-fix)
    3. [The limits we know of](#143-the-limits-we-know-of)
15. [Retesting a fix on the record silver holds](#15-retesting-a-fix-on-the-record-silver-holds)
16. [Quick reference](#16-quick-reference)

## 1. The rules behind every step

Every step below follows from one of these. The section numbers are 45 CFR unless named otherwise; "HITECH" is
Pub. L. 111-5, Title XIII, cited by its section and its place in 42 U.S.C.

| Rule | Citation | What it asks of this work | Where it shows here |
|---|---|---|---|
| Confidentiality, integrity and availability of ePHI | § 164.306(a) | Fixing data is handling it: every copy, read and change protected | All of it |
| Business associates held to the Security Rule | HITECH § 13401 (42 U.S.C. 17931); §§ 164.308, 164.310, 164.312, 164.316 | Whoever operates the pipeline for a covered entity, the buyer or a managed service, meets the same safeguards | §2 |
| Minimum necessary | § 164.502(b), § 164.514(d) | See the least that settles the question: masked before codes, codes before values; the fewest items, people and hours | §4, the order of §10 |
| Information access management; workforce security | § 164.308(a)(3), (a)(4)(ii)(B)–(C) | Access by policy, to those who need it, granted and removed through a process | §2, debug cases and grants |
| Access control; unique user identification | § 164.312(a)(1), (a)(2)(i) | Each person reads as themselves; nothing shared | Tokens from the buyer's identity provider; sealing keys per person |
| Emergency access | § 164.312(a)(2)(ii) | A way to plaintext when nothing else will do, controlled | Tier 3, the break-glass (§4, §12.4) |
| Encryption | § 164.312(a)(2)(iv), (e)(2)(ii) | Data read for a fault stays encrypted until it reaches the person allowed to read it | Every answer sealed to its reader's key |
| Audit controls; activity review | § 164.312(b); § 164.308(a)(1)(ii)(D) | Every read recorded, and the records reviewed | Each call audited; the case's summary; §13 |
| Integrity | § 164.312(c)(1)–(2) | No silent change to ePHI; a change authenticated | Fixes are new, linked revisions; sets pinned or signed (§10.8–§10.11) |
| Person or entity authentication | § 164.312(d) | Know who acted | MFA tokens for the control API |
| Security incidents | § 164.304; § 164.308(a)(6)(ii); § 164.314(a)(2)(i)(C) | Recognise when a data fault is also an incident, respond, and report it | §12.1 |
| Breach | § 164.402; §§ 164.404–164.414; HITECH § 13402 (42 U.S.C. 17932) | A misplaced disclosure is presumed a breach unless assessed otherwise; notice within limits | §12.1 |
| Business associate contract terms | § 164.504(e)(2)(ii)(A)–(J); § 164.314(a); § 164.308(b) | Use only as contracted; safeguards; report; bind subcontractors; make PHI available for amendment and accounting | §2 (the vendor), §2.1, §12.3, §13 |
| De-identification | § 164.514(a)–(b), the expert determination § 164.514(b)(1) | Information is PHI unless de-identified, by an expert's determination or the Safe Harbor method; the product claims neither for tier 0x, so it leaves the organization as PHI under the BAA unless the privacy official records an expert determination | Tier 0x and its sign-off (§2.1, §4, §10.3) |
| Amendment | § 164.526(c)(1), (e) | A change is appended or linked, the original kept | Corrections and reprocessing add revisions (§10.11) |
| Accounting of disclosures | § 164.528; HITECH § 13405(c) (42 U.S.C. 17935(c)) | Disclosures outside treatment, payment and operations accounted for on request | The case's summary names every grantee and read, attached to the ticket (§10.14) |
| Documentation | § 164.316(b)(1)–(2); § 164.530(j) | Written procedures, and records of what was done, kept 6 years from creation or last effect: the Security Rule's records, and the Privacy Rule's (the BAA, the debugging-support schedule, the tier 0x sign-off and any expert determination) | §13 |
| Substance use disorder records | 42 CFR Part 2, §§ 2.12, 2.16, 2.32 (as revised, 89 FR 12472) | Records from a Part 2 program keep their own limits on use and redisclosure | §12.2 |
| Recognized security practices | HITECH § 13412 (42 U.S.C. 17941) | Practices in place for 12 months weigh in enforcement | Following this runbook, with its records, is evidence of them |

## 2. Who does what

The groups are the buyer's, in its identity provider, mapped to the control API's permissions on every stage
([SUPPORT-AND-DEBUG-ROLES.md](security/SUPPORT-AND-DEBUG-ROLES.md) §2). One person may hold more than one; the
product keeps the duties of a case apart whatever they hold.

| Role | Permissions | In this runbook |
|---|---|---|
| Operator | `pipeline.view`, `pipeline.operate` | Sees failures and status; pauses and drains; retries, declines, reprocesses; deploys a change under change control |
| Exporter | `phi.export` | Exports a failed record sealed to their key, and corrects it (with `pipeline.operate`) |
| Debugger (buyer's, or the vendor's under a BAA) | `data.shape`; `debug.request`, `phi.debug` | Tier 0 at will; opens cases; reads under grants |
| Verifier | `debug.request`, `phi.debug` | The final test, never the person who diagnosed or checked the fix |
| Approver: the security official and a few delegates | `debug.approve` | Approves cases and grants, reviews, attests, closes |
| Key administrator | `keys.admin` | Registers each person's sealing key; never their own |
| Set author and reviewer | none on the API | Write and review a fix to a WSTL set; the reviewer signs it |
| Privacy official | as their policy gives | Decides breach questions, Part 2 handling and what leaves the organization |

**The vendor's engineers** take part only as the buyer decides: as debuggers in a case, under a BAA, in a group of
their own (`sdh-vendor-debuggers`), never as verifiers, with a sealing key of the case's length
([SUPPORT-AND-DEBUG-ROLES.md](security/SUPPORT-AND-DEBUG-ROLES.md) §4; § 164.504(e), § 164.308(b)). Under a managed
service the vendor is the business associate operating the pipeline, and its people's roles are the agreement's
(§6 there).

### 2.1 The agreements a step needs

Some steps rest on an agreement the buyer has signed. This runbook names the agreement by its kind and clause, never
its text, and holds no signed copy: the signed paperwork is filed in the buyer's own contract and privacy records,
and the privacy official's **agreements register** says which are in force, by the buyer's reference, and where each
is filed ([agreements/README.md](agreements/README.md); a template:
[AGREEMENTS-REGISTER.md](agreements/AGREEMENTS-REGISTER.md)). Before the step, look it up there; in the ticket, cite
the references and clauses ("Agreements: BAA 2026-114; DS 2026-114/S2 (DS-5, DS-7)").

| Step | Needs, in force | Kind and clause |
|---|---|---|
| A vendor engineer is given a role in a case (§12.3) | a BAA, and the debugging-support schedule naming the engineer | BAA; DS-4, DS-5 |
| A grant to a vendor engineer is approved (§10.7) | as above | DS-5.3, DS-5.4 |
| A vendor engineer's deletion is attested (§10.12) | as above | DS-7 |
| A tier 0 view goes to the vendor, in its export form (§10.3) | the privacy official's sign-off of the export form, set at the stage | 0X; and DS-9 unless the sign-off records an expert determination |
| An incident involving what the vendor received (§12.1) | the BAA and the schedule | BAA; DS-10 |

Without them, none of these steps is taken: the buyer's own debuggers diagnose the fault, and nothing leaves the
organization. The drafts in [agreements/](agreements/README.md) are examples for the vendor's counsel, not legal
advice.

## 3. The debug flow at a glance

Two pictures of the same process: what happens, in order, and who does each part. Each box names the section that
explains it; the colours say the most that step lets anyone see. They are drawn for the transform stage (§10), where
most faults and all WSTL set fixes are; a fault at landing, split or convert (§7–§9) takes the same path as far as
"what kind of fault?", and its fix is the producer's or the operator's, never a set's.

**What happens.** A fault starts with what the pipeline already keeps, and tier 0, which shows no value. Most stop
there: the data breaks the standard and goes back to its producer, or a limit is raised. A fault in the set is
reproduced with a synthetic copy written from tier 0; only if the copy can't be made faithful does anyone open a
debug case and read codes, then values, under short grants another person approves. The fix is written and tested
against the copy, checked on the real record without leaving the cluster, signed by someone who didn't write it,
seen working on the real record at tier 0 by the verifier before it is deployed, then applied and verified again.
The case closes only on the verifier's word.

![The debug flow: from the fault seen, through tier 0 and the kind of fault, to the set's fix, its signing,
deployment and verification, and the case closed](diagrams/debug-flow-overview.svg)

**Who does it.** One column for each role of §2; a step sits in the column of whoever does it. The red dashed lines
join steps the product keeps apart: whoever opens a case doesn't approve it, whoever writes a fix doesn't sign it,
and whoever diagnosed or checked the fix doesn't verify it. One person may hold several roles, but never both ends
of a red line in one case.

![Who does each step: the privacy official, operator, debugger, approver, key administrator, set author, set
reviewer, verifier and producer, each step in its role's column](diagrams/debug-flow-roles.svg)

**For a WSTL set's author** (the vendor's engineers for a standards set, the buyer's delivery team for a kit set):
the author's column holds no access at all. The author works from the synthetic copy and the tier 0 findings the
debugger gives them (§10.5, §10.8, §14); the debugger, not the author, runs the fix on the real record (§10.9); a
reviewer signs; and the verifier sees it work, at tier 0, before and after it is deployed (§15). An author who is
also a debugger in the case is bound by the same grants and red lines as anyone.

**For the buyer:** every box is a call to the control API or a step in your own process (the ticket, change control,
the privacy official's decisions), each audited; the case's summary (§10.14) lists every grant and read for your
records (§13).

The pictures are drawn from [diagrams/debug-flow-overview.dot](diagrams/debug-flow-overview.dot) (Graphviz) and
[diagrams/debug-flow-roles.py](diagrams/debug-flow-roles.py); `docs/diagrams/render.sh` draws them again after a
change, and the section numbers in them follow this runbook's.

## 4. The tiers of access

Climb only as far as the question needs (§ 164.502(b)). Most faults stop at tier 0.

| Tier | What it shows | How it is given | Gate | After |
|---|---|---|---|---|
| 0 | Structure and the forms of values, every value masked; read coverage; counts; for one item, or summed over a span with small counts left out | `shape`, `coverage`, `find-items` (convert and transform) | `data.shape`, audited; a debug case for an item with a restrictive security label | Handled as PHI, kept inside the organization |
| 0x | Tier 0 in its export form, for the vendor's support: the same view, carrying the reference of the privacy official's sign-off | `shape`, `coverage` with `exportForm` (convert and transform) | `data.shape`, audited; the sign-off set as `sdh.control.debug.export-sign-off` (§2.1, 0X), else refused | As the sign-off decides; read or put through DLP before it is sent |
| 1 | The record's structure with only codes, code systems and units shown | `lineage` at tier 1 (split, convert, transform) | An active tier 1 grant in an approved debug case | Attested deletion |
| 2 | Every value: each form as stored; the replay's full trace | `lineage` at tier 2; `replay` (transform) | An active tier 2 grant, approved by someone other than who asked | Attested deletion |
| 3 | Plaintext of a landed item | The break-glass restore | `phi.break-glass`, a ticket, four eyes (HIPAA-OPERATIONS.md §5) | Fetched once; attested deletion |

`export` (`phi.export`) gives one failed record as it came, sealed, outside any case: the older route, kept for the
people the buyer trusts with it (DEBUG-ACCESS.md §11.1). Where a debug case can do the job, prefer it: it ties the
read to a fault, a time and an approval.

## 5. Habits for every step

- **No values in tickets, chat, email or commit messages.** Write item IDs, record numbers, error codes, paths and
  counts. A ticket may need to say "a date with a two-digit year in the allergy onset"; it never quotes the date.
  (§ 164.502(b); the product's issues hold to the same rule.)
- **Everything comes sealed to your own key.** Open it on your own machine, keep it there, and delete it when the
  grant ends. Never forward it. The private key never goes to the cluster.
- **Never put PHI on standard output, in a shell history or in a log.** Reasons go on standard input, as the
  commands read them; `kubectl exec -i` where a command reads one.
- **Nothing is overwritten, and the pipeline edits no data.** A retry, a reprocess and a producer's resend each add
  a new revision or item linked to what it supersedes, which stays (§ 164.526(c)(1); STAGES.md §15.8). Gold is never edited by hand; a resource that has
  already reached the FHIR repository is corrected there (§11).
- **One fault, one ticket.** The ticket carries the case's ID, every approval and attestation, and in the end the
  case's summary (§13).
- **Synthetic data for development.** A reproduction is written by hand from what tier 0 showed, never copied from
  a record (§10.5).

## 6. Triage: where is the fault, and what kind is it?

**Where it shows:**

| You see | Start at |
|---|---|
| A failure listed at a stage (`GET /failures`, or `failures` in a pod) | That stage: §8, §9 or §10 |
| A producer's result naming a failure | The stage it names |
| An item stuck, neither complete nor failed | `GET /items/{itemId}/status` at each stage, `stuck`; usually an outage, not data (each kit's "After an outage") |
| A reader of gold or the FHIR server finds something missing, extra or misplaced | §10: it is almost always the mapping. Find the items first (below) |
| Nothing arrives at all | §7, landing |

**Finding the items behind a reader's report** (DEBUG-ACCESS.md §4):

- A resource in the FHIR server: its Provenance names the item and the set's version
  ([TRANSFORM-PROVENANCE.md](TRANSFORM-PROVENANCE.md)).
- A resource ID only: `POST /items/find` with `resource` (`data.shape`, at the transform stage, a span of at most
  31 days).
- A patient: `POST /items/find` with the patient's identifiers, through the patient index. Run it for a reported
  fault only: which items name a patient is PHI.

**What kind it is:**

- **The data breaks a stage:** a failure with a code. Usually the structure or the form of a value, not its
  content; tier 0 settles most of these.
- **A stage gives the wrong output:** no failure, but data dropped, duplicated or misplaced. Usually the transform
  stage's mapping; tier 0's coverage settles many, a case the rest.
- **Not the data at all:** `SOURCE_READ_FAILED`, `STORAGE_FAILED`, `PUBLISH_FAILED`, a message a stage can't open,
  an outage. The stage retries these itself; see each kit's troubleshooting, not this runbook.

**Is it also an incident?** Before going on, ask whether PHI went where it shouldn't: one patient's data in
another's record, output sent to the wrong recipient, a record readable by someone who shouldn't read it. If so,
§12.1 runs alongside everything below.

## 7. Landing

Landing's failures come before there is an item: a refused push (TLS, token), an intake the node can't read. They
are transport faults, outside debug access (DEBUG-ACCESS.md §3).

- **Diagnose** with `GET /health` and `GET /support-bundle` (`pipeline.view`; no PHI), and the intake's own logs.
- **An exact copy** of an item already landed is recognised by its keyed digest and processed in full on its own
  (STAGES.md §15.5a); it isn't a fault.
- **Remedy:** fix the transport or configuration; the producer sends again. `POST /items/{itemId}/resubmit`
  (`pipeline.operate`, landing node only) lands a landed item again, as a new item linked to the one it
  replaces, for an item the pipeline failed for a reason that wasn't the item's, such as an outage (STAGES.md
  §13.5, §15.8.9). It is refused for an item already landed again unless `again` is given.
- **Rules:** a refused push can be an attempted security incident (§ 164.304): ingress logs and the cloud's audit
  logs record those, not the pipeline (HIPAA.md §3.4).

## 8. Split

**What fails:** an item the splitter can't cut at all, or one piece of an item it could (`PARSE_*`, `LIMIT_*`,
`RESUME_NO_PROGRESS`). The wrong splitter for the pipeline shows as `PARSE_*` on every item: that is
configuration, not data.

**Diagnose:**

1. `GET /failures?itemId=<id>` (`pipeline.view`): the code and place, no content.
2. Split has no tier 0 view of its own. Where the code and place don't explain it, open a debug case naming
   `split` (§10.6) and read `lineage` at tier 1: the landed item and its pieces, codes only. Tier 2 shows them as
   landed.

**Remedy, by cause:**

| Cause | Remedy | Rule |
|---|---|---|
| The producer sent a broken item | Decline the failure with a reason and the category `producer` (`POST /failures/{itemId}/{seq}/decline`, `"category": "producer"`); the producer resends a corrected item with `Replaces: <itemId>` (or the piece alone with `<itemId>:<seq>`), a new item linked to the first, both kept, which supersedes the failure once it splits with none (UPSTREAM-CORRECTIONS.md) | § 164.526(c)(1): appended and linked, never replaced |
| One piece is broken, the rest passed | Decline it for the producer; they resend the piece alone with `Replaces: <itemId>:<seq>`, which supersedes it once it passes (UPSTREAM-CORRECTIONS.md). The pipeline edits no data: `correct` is withdrawn (STAGES.md §15.6c) | as above |
| A limit too low (`LIMIT_*`) | Raise it under change control, then `POST /failures/{itemId}/{seq}/retry`, or for many `POST /retry-runs` with the `code` (`dryRun` first) | § 164.312(c)(1): a retry is a new revision |
| The splitter's fault | A fixed release, deployed as §10.10 deploys a set; then `reprocess` from the landed items | as above |
| An item held across split versions (STAGES.md §14.3) | `POST /items/{itemId}/release` with `resume` (split on from its checkpoint under the version running now) or `close` (ends it, with a reason, for an item landed again with `resubmit`) | § 164.312(b): audited with the reason |

**Verify:** the item completes at split and convert (`GET /items/{itemId}/status`), the failure shows its new
state, and the producer's result is as expected.

## 9. Convert

**What fails:** a record that couldn't be converted (`CONVERT_*`): not well-formed, an unexpected structure, a
value the converter can't read.

**Diagnose:**

1. `GET /failures?itemId=<id>`: the code and place.
2. **Tier 0:** `POST /failures/{itemId}/{seq}/shape` (`data.shape`): the failed record's structure and the forms of
   its values, every value masked, sealed. An invisible character, a nested element, a date like `20241301` show
   here without a value.
3. **If tier 0 can't settle it:** a debug case naming `convert` (and `split`, to see the record as split), tier 1,
   then tier 2 if values matter (§10.6–§10.7). Or, for someone who holds it, `export` of the failed record, sealed.

**Remedy:**

| Cause | Remedy |
|---|---|
| The sender should fix it | Decline with the category `producer`; `producer-report` (`GET /failures/report`), run at each stage, gives the producer each such document's `<item>:<seq>`, own identity, places and every issue by rule ID and line, sealed to their key, and they resend with `Replaces`; `waiting` (`GET /failures/waiting`) lists those still unresolved after 14 days, with suggested resends to confirm with the producer, then `resolve --by` (STAGES.md §15.9; what the producer sends, UPSTREAM-CORRECTIONS.md) |
| The converter's fault | A fixed release (§10.10's steps), then `retry` the failures (`POST /retry-runs` by `code` and `failedBy` for many), or `reprocess` from `split_records` for what passed wrongly |

A record that is right at convert but wrong in gold is the transform stage's: §10.

**Verify:** as for split; the item completes at convert, and at transform.

## 10. Transform, step by step

The transform stage maps convert's record JSON to FHIR with a WSTL set: for C-CDA, the vendor's US Core 6.1 set;
for a buyer's own formats, a set made with the WSTL set kit. Its faults are the hardest, because many of them fail
nothing.

**Its failure codes:**

| Code | Meaning | Usually |
|---|---|---|
| `TRANSFORM_CHECK_FAILED` | The record broke one of the set's data checks; the place is the line and column in the landed file | The data, or a check too strict |
| `TRANSFORM_FAILED` | The mapping itself failed, not a check | The set or the runtime |
| `TRANSFORM_UNSUPPORTED` | Not JSON, or an input mapping the set doesn't read | Configuration: the wrong set for the intake |
| `TRANSFORM_TOO_LARGE` | Larger than `sdh.transform.max-bytes` | A limit |
| `TRANSFORM_SKIPPED` | Tried three times; a pod stopped each time | Memory or the platform |
| `TRANSFORM_LABELS_FAILED` | The intake's configured security labels couldn't be applied to what the set made (DS4P-TAGGING.md §5.3) | The set: an output that isn't FHIR, or labels not in FHIR's form |
| `TRANSFORM_PATIENT_UNIDENTIFIED` | The set says every record is about a patient a restriction can find, and this one has no Patient, or one with no identifier with both a system and a value (CSV-PRIVACY.md §8) | The data, an empty patient column; or a mapping that leaves out the identifier or its system |

**And the silent kind:** an item mapped with no failure, but a field dropped, a resource made twice, or a value in
the wrong place. Found by a reader downstream (§6).

The steps below are in order. Most cases end at §10.4.

### 10.1 Open the ticket

**Who:** whoever saw the fault. **What:** a ticket with the item IDs, the stage, the code or the reader's report in
words without values, and the answer to "is it also an incident?" (§6).

### 10.2 Read what is already kept

**Who:** an operator (`pipeline.view`). **Nothing here is PHI-bearing beyond IDs and codes.**

- `GET /failures?itemId=<id>&all=true`: each failure, its state, its changes and who made them.
- `GET /items/{itemId}/status` and `GET /version`: the item's progress and the version (set name, version and
  digest) that made each record.
- The stage's metrics: is this one item, or a rate (`sdh.items.failed` by code)?

A sudden rise of one code across many items, just after a release, points at the release (§10.10's rollback).

### 10.3 Tier 0: the shape and the coverage

**Who:** a debugger (`data.shape`). **Rule:** minimum necessary (§ 164.502(b)): masked first. Each call is audited;
each answer is sealed and is PHI, kept inside the organization.

- **A failure:** `POST /failures/{itemId}/{seq}/shape`, or in a pod
  `shape --item-id <id> --seq <n> --operator <you> < your-public.pem`. The structure, and each value's form:
  `99/99/9999`, `⟨NBSP⟩`, a decimal comma, mixed scripts, markup in text.
- **The silent kind:** `POST /items/{itemId}/coverage`, or `coverage --item-id <id>`. The item mapped again by the
  set in force, nothing stored or sent: each input path and what the mapping did with its values (`read`; only
  `tested`, in a condition or a comparison; only `keyed`; the rest untouched), where read values went (input and
  output paths holding the same value), resources by type, identifiers repeated. A dropped field shows as a path
  never read; a misplaced one as a pair to the wrong output path; a duplicate as an identifier repeated. A path
  only tested went nowhere as itself, but a condition on it may have translated it (`if code == "M" then "male"`):
  read the set's conditions on it before calling it dropped.
- **A pattern:** the same calls over a span (`from`, `to`, at most 31 days), summed, with anything seen in fewer
  than 11 records left out: a field dropped from many documents, a form only some sources send.

An item with a restrictive security label (confidentiality `R` or `V`, a DS4P privacy template) is refused at tier
0 and needs a debug case even to see its shape (§12.2).

**For the vendor's support: tier 0x.** Tier 0 is PHI and stays inside the organization. Where the vendor is to
look at a fault in a standards set, ask for the same view in its export form: `"exportForm": true` in the body
(`--export-form --sign-off <reference>` in a pod). It holds what tier 0 holds, with no item ID, marked `"tier":
"0x"` and carrying the reference of the privacy official's sign-off, which the stage gives
(`sdh.control.debug.export-sign-off`); without one set it is refused (`403 export-form-not-signed-off`), and tier
0 doesn't leave. Where the pipeline has a data boundary, say where the vendor's engineer is (`recipientLocation`, a
country or region) and, if that is outside it, the reference of what allows it (`locationBasis`). Before sending it: open it, read it or put it through the buyer's DLP check, and send it only as
the sign-off says (the support channel, attached to the ticket, never pasted in), citing the sign-off's reference
(§2.1). `find-items` has no export form: which items name a patient stays inside.

### 10.4 Decide what kind of fault it is

| Finding | Kind | Owner of the fix |
|---|---|---|
| The record breaks a rule the standard sets (US Core 6.1, C-CDA) | The data | The sender: decline, and they resend (§9's table) |
| The record is valid, the set doesn't handle it | The set | The vendor for a standards set; the buyer's delivery team for a kit set ([WSTL-SET-KIT.md](WSTL-SET-KIT.md)) |
| A limit or the platform (`TOO_LARGE`, `SKIPPED`) | Configuration | The operator: raise the limit or the memory, then retry |
| The set reaches for something it may not (`refused=clock`, `refused=uuid`) | The set | As for the set |

Every finding at every tier, with its usual meaning and its fix, is in §14.2.

**If tier 0 explains it, stop climbing.** Write down what was found, in forms and paths, in the ticket, and go to
§10.5 to reproduce it, or to the remedy for a data or configuration fault.

### 10.5 Reproduce it with a synthetic copy

**Who:** the debugger, or the set's author. **Rule:** no PHI outside the cluster: development is on synthetic data
(DEBUG-ACCESS.md §8.3).

1. From the shape and coverage, write a stand-in record by hand: the same paths and templates, values of the same
   forms (`99/99/9999`), the same oddities (a no-break space, markup in a text field).
2. Run it through the same set, at the same runtime version, with quickrun (ccda-quickrun for C-CDA) or the kit's
   `check`. **Match the stage's run:** the set the stage ran, by digest (`GET /version`, or the item's coverage
   report), given with `-m`, not quickrun's built-in set; the runtime the stage reports; and fail-fast as well as
   report mode, since the stage is fail-fast.
3. **Show that the copy is faithful,** with no value seen: unseal the item's coverage report (§10.3) to a file, and
   run the copy through the transform image's `set-coverage` with it:

   ```bash
   java -jar transform-stage.jar set-coverage <set folder or .tar.gz> <copy.json> --against <item-coverage.json>
   ```

   The copy is the record as the transform stage reads it, as JSON; for a C-CDA document, ccda-quickrun's `-o`
   writes it (`ccda-json/<name>.json`). The first line is the set's digest line, as `set-digest` prints it. Then
   `matches the stage's coverage` (exit 0), or each difference by path (exit 3): a set the stage didn't run,
   records that end differently, an input path whose values were read, tested or unread at the stage but not alike
   in the copy, or an output path, pair, resource type or repeated identifier system only one has. **Write the copy
   at the item's size** (as many values at each path as the shape counts): then counts are compared too, and the
   answer is `matches the stage's coverage, counts too`. A fault that loses one value of several at a path (one
   date of ten that can't be read) changes only a count, such as one `onsetDateTime` fewer than allergies; a
   smaller copy is compared without counts, says so, and can't show it (DEBUG-ACCESS.md §13.17). Neither report
   holds a value, so neither does the comparison; keep the matching output in the ticket.

   **A record the stage refused as unsupported** (`TRANSFORM_UNSUPPORTED`) wasn't mapped because it isn't JSON in a
   mapping the set reads. The item's coverage report names each record's content type and mapping, so tier 0 says
   which: compare it with the set's `reads` (the set's manifest, `wstl-set.json`). `set-coverage` takes each
   record as the item's report says it was stored, so a copy of such a record ends as it did; `--mapping <name>`
   tries another mapping, to show the set would read the record stored so. The fix is the intake's or the set's:
   the convert stage's mapping for the format, or the set's `reads`.
4. If the copy reproduces the fault and matches, it becomes the fix's regression case, and nobody needs a grant. If
   it can't be made to match, the mapping depends on the values themselves: go to §10.6.

### 10.6 Open a debug case

**Who:** the debugger opens it (`debug.request`); an approver approves it (`debug.approve`, not the opener).
**Rules:** access by policy, granted through a process, for a purpose (§ 164.308(a)(4)(ii)(B)–(C)); minimum
necessary in scope (§ 164.514(d)).

1. A key administrator registers the debugger's sealing key, if it isn't already (`POST /operator-keys`), with an
   expiry no longer than the case needs.
2. `POST /debug-cases` with the ticket, the reason, the stages (for a transform fault: `transform`, and `convert`
   to see its input) and the items (at most 100; only those needed).
3. An approver reads the case, checks the ticket, and approves it: `POST /debug-cases/{id}/approve`.

A case gives no access by itself. It is reviewed at least every 30 days while open (`POST /debug-cases/{id}/review`);
an overdue review stops every grant in it.

### 10.7 Diagnose under a grant: lineage and the replay

**Who:** the debugger, under a grant an approver approves. **Rules:** minimum necessary (codes before values;
short grants), audit (each read recorded under the grant before it is made), encryption (sealed to the grantee).

1. **Tier 1 first:** `POST /debug-cases/{id}/grants` with `tier` 1, `phase` `diagnose` and the fewest `hours`
   that will do (8 by default, 24 at most); an approver approves it. Where the pipeline has a data boundary, add
   `granteeLocation`, where you will read from, and `locationBasis` if that is outside it.
2. **`lineage`** at each stage the case names: `POST /items/{itemId}/lineage` with `caseId`, `tier` and `sealTo`.
   The item's forms at that stage, every generation: at transform, its failed input or its gold output; at convert,
   the record JSON transform read. At tier 1 only codes, code systems and units are shown; a form that can't be
   read as its format is withheld and says so.
3. **Tier 2 only if values decide the mapping:** a code that picks a resource type or a ConceptMap entry, units,
   date precision, a lookup, free text read as a finding. End the tier 1 grant (§10.12's steps) and ask for a tier 2
   grant; an approver other than who asked approves it.
4. **The replay** (tier 2, transform only): `POST /items/{itemId}/replay` with `caseId` and `sealTo`. In the
   control API's pod, the item's records mapped again by the stage's own set, nothing stored or sent. For each
   record:
   - `stage`: the outcome as the stage runs it, fail-fast, with a data check's line and column;
   - `report`: the record in report mode, with every issue's text and place, so errors after the first show too;
   - `calls`: each function the set declares or calls natively, in order, with its file and line;
   - `read`, `unread`: each input value's path, read or not, and for one not read its `use` (`tested`, `keyed`,
     `unread`);
   - `output`: what the set made.
   The index names the set by name, version and digest. One replay runs at a time in a pod (`409` while another
   does), each record at most 60 seconds a mode.
5. **Write down the finding** in the ticket, in rules, paths and forms, never values.

If the replay can't do the job, an `export` of the record and quickrun on a workstation is the exception, under a
tier 2 grant or `phi.export`, with the copy's deletion attested (DEBUG-ACCESS.md §8.3).

### 10.8 Write the fix

**Who:** for a standards set, the vendor's engineers; for a kit set, the buyer's delivery team. **Neither needs
access:** the work is against the synthetic copy.

- **A kit set** ([WSTL-SET-KIT.md](WSTL-SET-KIT.md) §4.3): `add-case` the synthetic copy as a case; fix the set;
  `check` (the load in the stage's sandbox, the code tables, every case, determinism, coverage with every dropped
  field named and its reason, validation against the chosen profile, the reproducible pack); `accept` only after
  someone has read the differences `check` listed.
- **A standards set:** the fix in the mapping repository, with the copy as a test, through its build (US Core 6.1
  validation, and errors are failures) and the provenance conformance tests.
- **Either way:** the set's version changes, and its digest with it, so the stage will see a new release (§10.10).

### 10.9 Check the fix on the real records, before it is signed

The steps to find the record and compare the outcomes are in §15.

**Who:** the debugger, under a fix check's grant. **Rules:** integrity (an unsigned set never runs in the
pipeline); minimum necessary (the real records never leave the cluster to try a fix).

1. End the diagnosis grant first (§10.12's steps): a person holds one grant in a case at a time.
2. Ask for a tier 2 grant with `phase` `fix-check`; an approver approves it.
3. `POST /items/{itemId}/replay` with `set`: the fixed set's `.tar.gz`, base64, at most 8 MiB. It runs in the same
   sandbox as a signed set, for this call only, and its digest is audited (`sdh.set_digest`). A set that won't
   load is refused `422 set-not-loaded` with what is wrong with it.
4. **Pass:** the `stage` outcome is `mapped` in fail-fast, and the output is what the reader expected. Write the
   set's digest in the ticket: it is what must be signed and deployed.
5. End the grant (§10.12).

### 10.10 Review, sign and deploy

**Who:** a reviewer who didn't write the fix signs it; an operator deploys it under the buyer's change control.
**Rules:** integrity (§ 164.312(c)(1)–(2): only a reviewed set runs); documentation (§ 164.316(b): the change, its
review and its approval recorded).

1. **Sign.** A kit set: `sign --key <reviewer's key>` and `bundle`, giving `<name>-<version>.wstlset` with the set,
   its digest line, the signature and the check's report. A standards set: signed in the vendor's release with the
   set-signing key (`sign-release.sh`), never the release key, its public key given as `set-signers.pem`.
2. **Verify the handover.** The deployer runs `verify <bundle> --signers <pem>`: the archive matches its digest,
   the signature is a signer's, and the report says PASSED for this digest. The digest must be the one checked in
   §10.9. Before it is deployed, the verifier maps the real records with the signed set at tier 0 (§15, step 3).
3. **Drain.** `POST /drain` at the transform stage (`pipeline.operate`, with a reason): it pauses the stage and
   waits until no pod holds a live claim; `GET /drain` (`drain-check`) shows whether it is drained.
4. **Deploy.** Create the new set's ConfigMap; change its name and the pin (`SDH_TRANSFORM_WSTLDIGEST`), or the
   signature with the signers, in both Deployments, the workers' and the control API's, together (`render.sh` with
   `WSTL_BUNDLE` does this for a bundle). The stage loads only a pinned or signed set under the `hipaa` profile.
5. **Watch it in.** Each new pod logs `transform.set_loaded` with the set's name, version, digest and signer; the
   release is audited `stage.version_changed`. `POST /resume` at the stage.
6. **Roll back** if it goes wrong: `kubectl rollout undo` of each Deployment goes back to the set before as well.

### 10.11 Apply the fix to the data

**Who:** an operator (`pipeline.operate`). **Rules:** amendment by appending and linking, never replacing (§ 164.526);
integrity (every change a new revision, audited).

- **Records that failed:** `POST /failures/{itemId}/{seq}/retry` maps each again under the new set. It becomes the
  next revision (`g1 r1.2`); if it passes, it is stored, sent on and completes the item, the failure `SUPERSEDED`.
  For the many one fault left, `POST /retry-runs` chooses the stage's `FAILED` failures by `code`, `failedBy` (the
  old version) and `failedFrom`/`failedTo`, at most `limit` (1,000) a run, never a declined one; `dryRun` first.
  Each is retried as above, naming the run; `GET /retry-runs/{runId}` counts what they came to.
- **Records that passed wrongly:** `POST /reprocess-runs` with the items, or with `madeBy` the old version to take
  everything it made; `dryRun` first to see what would be chosen. Each is mapped again as its next revision, stored
  with `cause` `reprocess` and the run's ID, and sent on; the old row stays.
- **A record the sender must fix:** decline it, with the reason; the corrected item comes as a new, linked item.
- **Follow it:** `GET /reprocess-runs/{runId}` lists each object: queued, refused and why, stored or failed, and
  whether the output changed.

Gold's resources keep their IDs across revisions, so the FHIR server downstream updates them rather than adding
copies; each carries a Provenance naming the set's version.

### 10.12 End each grant

**Who:** an approver. **Rule:** a grant's end stops new reads but can't take back what was decrypted; the copies
are dealt with as a break-glass result is (DEBUG-ACCESS.md §9).

1. Revoke it as soon as it has served (`POST /debug-cases/{id}/grants/{grantId}/revoke`), or let it lapse.
2. The grantee deletes every copy of what they read; a vendor engineer attests it to the security official within
   the time the debugging-support schedule sets (DS-7, §2.1).
3. The approver checks, and attests it (`.../attest`). A case can't close while a grant that read anything is
   unattested (`409 attestation-owed`).

### 10.13 Verify, by someone else

The steps, from finding the record to checking it downstream, are in §15.

**Who:** the verifier, a person who held no diagnose or fix-check grant in the case. **Rule:** separation of
duties; the buyer, not who fixed it, says it works.

1. **Tier 0 first:** `coverage` of the items: the path now read, the pair to the right output path, no duplicate,
   the counts as expected. `GET /failures?itemId=<id>&all=true`: nothing open.
2. **The version:** `GET /items/{itemId}/status` and the gold record's Provenance name the new set's version.
3. **Downstream:** the reader who reported it sees the resource right in the FHIR server.
4. **Only if values must be seen:** a `verify` grant, tier 1 unless tier 2 is needed, and `lineage`; end it as in
   §10.12.
5. Where the buyer has no second qualified person, the security official waives `debug-separate-verifier` for this
   case, with the reason, before the verifier's grant is asked for; the waiver is in the case's summary.

### 10.14 Close the case

**Who:** an approver (`debug.approve`), on the verifier's word; never whoever diagnosed or checked the fix.

1. `POST /debug-cases/{id}/close`. It revokes any grant still active, and is refused while a read is unattested.
2. Attach the summary (`GET /debug-cases/{id}`) to the ticket: every grant, every read under each, each
   attestation and waiver. It serves the accounting of disclosures where the vendor was a grantee (§ 164.528) and
   the activity review (§ 164.308(a)(1)(ii)(D)).
3. Keep the synthetic copy as the set's regression case, and note in the ticket what would have found the fault
   sooner.

## 11. Downstream of gold

- **Gold is what the sender sent, mapped.** Never write a corrected Bundle back into it; a fix comes through the
  set and a reprocess (§10.11).
- **A resource already in the FHIR repository** is corrected there by its own process (STAGES.md §15.1 rule 5);
  the reprocessed revision updates it when it arrives, by its stable ID.
- **Replacements downstream are the buyer's to handle.** The pipeline records that one item or document replaces
  another (a producer's `Replaces`, an operator's link) and delivers both, in full. It never withdraws, merges,
  voids or overwrites anything it has delivered, and never decides that two documents are the same patient or the
  same event. Acting on a replacement in the buyer's own systems is the buyer's process: marking a superseded
  resource `entered-in-error` in the FHIR server, merging or unlinking patients in its master patient index,
  voiding a claim, telling the readers who used the earlier version. The links and the producer's results are
  what it acts on (DESIGN.md §5.3.8).
- **Terminology findings** (a code with no system, a code not in its value set) come from the buyer's terminology
  server downstream, kept beside gold, keyed by Bundle and resource ID, never written into it.
- **Readers** take only what they need, and name their purpose of use, so their reads are audited
  (`reader.record_read`; § 164.528).

## 12. When a data fault is more than that

### 12.1 A security incident, or a breach

A data fault becomes an incident (§ 164.304) when PHI was, or may have been, used or disclosed in a way the
Privacy Rule doesn't permit: one patient's data mapped into another's record and read; output sent to the wrong
recipient; a sealed answer opened by someone else; a copy not deleted at a grant's end.

1. **Report it** under the buyer's incident procedure (§ 164.308(a)(6)(ii)), and, where the operator is a
   business associate, to the covered entity as the contract says (§ 164.314(a)(2)(i)(C);
   § 164.504(e)(2)(ii)(C)).
2. **Contain it** with the pipeline's own controls: pause the stage or the reader; revoke grants; decline what
   shouldn't go on.
3. **Assess it** (§ 164.402): an impermissible use or disclosure is presumed a breach unless a risk assessment of
   at least the four factors shows a low probability that the PHI was compromised: what PHI and how much, who got
   it, whether it was actually acquired or viewed, and how far the risk was mitigated.
4. **Evidence the pipeline gives:** audit events naming each item, read and reader, by ID, with no values;
   `reader.record_read` for every gold read; the case's summary; `audit-verify` to show the trail wasn't changed;
   `patients` (`phi.export`, sealed to the privacy official) to name the individuals affected (HIPAA.md §5).
5. **Notice,** if it is a breach of unsecured PHI (HITECH § 13402): a business associate tells the covered entity
   without unreasonable delay and within 60 days of discovery (§ 164.410(b)); the covered entity tells individuals,
   HHS and, over 500 residents of a state, the media (§§ 164.404–164.408). The burden of proof is theirs
   (§ 164.414(b)): keep the evidence. **In Canada** the buyer tells the people affected, and the regulator where
   the law asks (HIPAA-OPERATIONS.md §6.2).

Data that stays encrypted to keys an attacker didn't have isn't "unsecured" (§ 164.402; 74 FR 42742): a sealed
answer intercepted unopened is not a breach of what it holds.

### 12.2 Restricted records: DS4P labels and Part 2

- **An item with a restrictive security label** (confidentiality `R` or `V`, a DS4P privacy template) is refused at
  tier 0 and read only under a debug case, since its structure alone can disclose (a substance use section). Name
  it in the ticket only by ID.
- **Records from a 42 CFR Part 2 program** keep Part 2's rules: their own consent and limits on use (§ 2.12), formal
  security policies (§ 2.16(a)), and the notice that goes with a disclosure made with consent (§ 2.32). Such an
  intake should be its own pipeline, with its own keys and readers, so access to it can be granted and audited
  apart ([CLEARINGHOUSE-PART2.md](security/CLEARINGHOUSE-PART2.md); HIPAA.md §4.5). Ask the privacy official
  before a vendor engineer is given a grant over such an item.

### 12.3 The vendor's engineers

Grants to a vendor engineer are disclosures to a business associate or its subcontractor: allowed by the BAA's
terms (§ 164.504(e)(2)(ii)(A), (D); § 164.308(b)), on the vendor's own safeguards (HITECH § 13401). The engineer
works under the same case, grants, sealing and attestation as anyone, in their own group, for the case's length.
They never verify.

Before the engineer is added, check the agreements register (§2.1): the BAA and the debugging-support schedule in
force, and the engineer named in the schedule's Annex A. Cite both in the case's ticket. If either is missing, the
engineer gets no role.

### 12.4 Plaintext: the break-glass

Where only the landed item in plaintext will do (an emergency, a restore), use the break-glass
(HIPAA-OPERATIONS.md §5; § 164.312(a)(2)(ii)): `phi.break-glass`, a ticket, four eyes, the result fetched once by
its requester, its deletion attested. It is not a debugging tool: a debug case's tier 2 gives what diagnosis needs,
sealed.

## 13. What to keep, and for how long

§ 164.316(b)(2)(i): records of actions and assessments the Security Rule requires are kept 6 years from when they
were made or last in effect, whichever is later; § 164.530(j)(2) asks the same of the Privacy Rule's, such as the
agreements in §2.1 and the tier 0x sign-off. State law or the contract may say longer.

| Record | Where | Holds PHI? |
|---|---|---|
| The ticket: report, findings in words, approvals, the case's summary, the deploy record | The buyer's ticketing system | No: IDs, codes, paths and counts only |
| The audit journal: every call, read, grant and change | Each stage's journal, and the buyer's SIEM through `audit-export` | No values; IDs |
| The case and its grants | The pipeline's shared control schema; `GET /debug-cases/{id}` | No |
| The fixed set, its bundle, its check report and signature | The buyer's change records; the vendor's release for a standards set | No: the report quotes no values |
| The synthetic regression case | The set's workspace or the mapping repository | No: synthetic by construction |
| The failures, revisions and reprocess runs | The stages' tables, under their retention | Yes, encrypted |
| Attestations of deletion | The case's grants; the ticket | No |
| Signed agreements: the BAA, the debugging-support schedule, the tier 0x sign-off | The buyer's contract and privacy records, never the runbook or the ticket; their references in the agreements register (§2.1) | No |

## 14. Findings and fixes, tier by tier

Each tier answers questions the one below can't, and each answer points to a fix and to who owns it. The table is
the whole map: a finding not in it is the last row's. Climb only as far as the question needs (§4).

### 14.1 One fault, seen at each tier

A worked example on the public Myra Jones C-CDA sample, with one allergy's onset written `2003⟨no-break space⟩-01`
(DEBUG-ACCESS.md §13.17). Each excerpt is what the product gave.

- **Tier 0, the shape** (`shape`): the path, and the forms of the values at it. One of ten has a no-break space:

  ```json
  {"path": ".../act/entryRelationship/observation/effectiveTime/low/@value", "count": 10, "values": [
    {"form": "99999999", "count": 7}, {"form": "9999", "count": 2},
    {"form": "9999⟨NBSP⟩-99", "features": ["NBSP", "non-ascii"], "count": 1}]}
  ```

- **Tier 0, the coverage** (`coverage`): three allergies made, but two onsets. A value was read and lost:

  ```json
  {"type": "AllergyIntolerance", "count": 3}
  {"path": "<Bundle>.entry[*].resource<AllergyIntolerance>.onsetDateTime", "values": 2}
  ```

- **Tier 0x:** the same two views in their export form, for the vendor: no item ID, `"tier": "0x"`, the privacy
  official's sign-off reference (§10.3).
- **Tier 1** (`lineage` at tier 1): the record itself, with codes, code systems and units shown and everything
  else masked. It says which allergy: the food allergy (SNOMED CT 414285001) to peanut (762952008), the one whose
  onset has the odd form; dates, text and identifiers stay forms:

  ```xml
  <effectiveTime>
      <low value="9999⟨NBSP⟩-99"/>
      <high value="9999"/>
  </effectiveTime>
  <value xsi:type="CD" code="414285001" displayName="A A A" codeSystem="2.16.840.1.113883.6.96" .../>
  ...
  <code code="762952008" displayName="A" codeSystem="2.16.840.1.113883.6.96" .../>
  ```

- **Tier 2** (`replay`): every value, and what the set did. The value read, the set's warning with its line and
  column in the landed file, the outcome in fail-fast, and the allergy made with no onset:

  ```json
  {"path": "...entryRelationship[0].observation.effectiveTime.low.value", "value": "2003 -01"}
  {"severity": "warning", "where": "effectiveTime/low", "line": 955, "column": 41,
   "message": "not a date in a form of HL7 TS the mapping reads (...); left out"}
  "stage": {"mode": "fail-fast", "outcome": "mapped"}
  ```

  And the rules that led to the warning, from the replay's calls around each issue (file and line in the set):

  ```text
  common::CheckTimes   common/date-checks.wstl:55
  common::CheckTs      common/date-checks.wstl:69
  common::ToDateTime   common/datetime.wstl:25
  common::ToDate       common/datetime.wstl:11
  common::Where, At    common/checks.wstl:23, 37
  check::warning       (issue)
  ```

Tier 0 alone settled this one: the form named the cause, the count showed the loss. Tiers 1 and 2 only confirm it.
The fix: the set warns at the element (DESIGN.md (ig)); the sender fixes the date, since the pipeline edits no data.

### 14.2 What each tier shows, what it usually means, and the fix

| Tier | What it shows | What it usually means | Fix, and who owns it |
|---|---|---|---|
| — | A failure at landing or split: `SOURCE_*`, `SPLIT_*`, `PARSE_*`, `LIMIT_*` (§7, §8) | The item as sent: unreadable, empty, not its format, too large; or the source or an outage | Configuration (a limit, the intake's format) by the operator; otherwise the sender resends |
| — | A failure at convert: `CONVERT_*` with its line and column (§9) | The record's syntax: not well-formed, an encoding, a character the format forbids | The sender, guided by the line and column; the convert mapping, if the record is valid |
| — | `TRANSFORM_TOO_LARGE`, `TRANSFORM_SKIPPED`, `TRANSFORM_UNSUPPORTED` (§10) | A limit, memory, or the wrong set for the intake | The operator: raise the limit or memory, or give the intake the right set, then retry |
| — | `TRANSFORM_CHECK_FAILED` with its line and column | The record breaks a rule of the standard (a US Core 1..1 element missing) | The sender, told the place; the set, if its check is stricter than the standard |
| 0 | A value of an unusual form at a path: `⟨NBSP⟩`, `99/99/9999`, a decimal comma, markup, mixed scripts | The sender's formatting, or a form the standard allows that the set doesn't read | Not allowed by the standard: the sender. Allowed: the set reads it. Either way the set warns, never guesses |
| 0 | An input path with values, `read: 0` | A template or element the set doesn't handle | The set maps it, or names it as left out on purpose with the reason |
| 0 | A path only `tested` | Used in a condition; may have been translated, not dropped | Read the set's conditions on it first; if it should be in the output, the set maps it |
| 0 | Read, but an output path's count short of the resources that should carry it | A value lost inside the set: a form it can't read, a branch not taken | The set: a warning at the element (and the form handled, if the standard allows it) |
| 0 | An input→output pair to the wrong output path | The wrong mapping | The set |
| 0 | A resource count off, or an identifier repeated | Keying or branching: a resource made twice, or two merged | The set |
| 0 | A record's warnings by rule ID and place (its row's `issues`), and coverage's counts by rule; across records, `sdh.records.issues` by rule | Data the set left out, defaulted or substituted, with the rule saying why (its summary in the set's `rules.json`) | The sender, told the rule and place, if the data breaks the standard; the set, if the rule fires on data the standard allows. A copy for the fix must raise the same rules as often (§15) |
| 0 | Summed over a span: a form or path only some sources send | One sender's habit, or a template version | The sender, or the set for the variant |
| 0x | Tier 0 in its export form | Whatever tier 0 shows, for the vendor's support | As for tier 0; the vendor fixes a standards set |
| 1 | The record with codes, code systems and units shown | Which entry; a code that picks a resource type, a ConceptMap entry or a unit conversion | A code system or code the set doesn't map: the set's table or ConceptMap. A local code: the sender's table, or a kit set's table |
| 1 | A code, but not where the set looks: a `translation`, `originalText`, another system | A coding pattern the set doesn't read | The set reads the pattern, if the standard allows it |
| 2 | Every value, and the replay's trace: read and unread values, each issue with its text, the calls, the output | A mapping that turns on a value: date precision, free text read as a finding, a lookup, a computed value | The set's logic, checked on the record with the fixed set before signing (§15) |
| 2 | The replay's fail-fast outcome differs from its report mode | The first error hides others | All of them in one fix; the sender told of each |
| 3 | The landed item in plaintext (break-glass) | Only a fault in the item as a whole: where split cut it, bytes before any record | Split's options, or the sender's file; never for a mapping fault |
| any | Nothing at any tier explains it: the record maps the same in the replay and quickrun, yet the stage's output differs | The runtime, the platform, or a set changed on disk | The vendor, with the case's IDs, the set's digest and the runtime's version (`GET /version`); a security incident if output went where it shouldn't (§12.1) |

**Where each fix is tested:** a sender's fix comes back as a new item, linked to the one it replaces. A set's fix is
tested on the record silver holds before it is signed, and verified on it after (§15). A configuration fix is
tested by the retry it allows.

### 14.3 The limits we know of

None of these hides a fault from every tier, but each makes one tier say less than it might:

- **Pairs match by equal text.** A value the set changes (a date reformatted) has no pair, and two equal values
  may pair by chance (an onset of `2006` pairs with another entry's end date `2006`). Read pairs with the counts.
- **The shape gives a path, not a line.** Ten dates at one path, one of an odd form: the shape doesn't say which.
  The set's warning gives the line; tier 1 shows which entry.
- **A mapped record's warnings aren't kept at the stage** until the week of 2026-12-14 (KNOWN-GAPS.md §5): coverage,
  the replay and quickrun show them meanwhile.
- **CSV has no position inside a row** until the same week: the row's line is kept (`source_line`), the field's
  isn't (§15, step 1).
- **The replay keeps some of the calls.** The US Core set makes about 760,000 calls mapping the Myra Jones v7
  sample; the replay keeps the first 1,000 and the 100 before each issue (DEBUG-ACCESS.md §13.18), so the rules
  behind every issue are there, but not every rule that ran. Quickrun on the synthetic copy gives them all (§10.5).
- **Tier 0 tries only a signed set.** Coverage maps with the set in force, or with a set not yet deployed if one of
  the stage's signers signed it (§15, step 3). An unsigned fix is tried on the real record only by the replay, at
  tier 2: a set could write a value into an output path's name, which coverage shows.

## 15. Retesting a fix on the record silver holds

A fix to a set is tested on the record the transform stage reads: convert's JSON in silver (`<pipeline>.records`),
not the landed item in bronze. The replay and coverage read it from there, as the stage does, so nothing is
converted again and nothing leaves the cluster. Bronze is the place only when convert itself is in question (§9):
then the record is retried from convert, and silver holds the new one.

There are two tests, by different people: the **fix check** before the set is signed (§10.9), by the debugger or the
set's author; and the **verification** (§10.13), by someone who held no grant to diagnose or check the fix: on the
real record with the signed set before it is deployed, and again after.

**1. Find the record.** Each step needs only `pipeline.view` or `data.shape`, and holds no value.

1. **The item.** From the ticket. If the report named a resource in the FHIR server, its Provenance names the item
   and the set's version (TRANSFORM-PROVENANCE.md §2.5). Given only a resource ID, `POST /items/find` with
   `resource` at the transform stage gives the item, the record's `seq` and its record ID (a span of at most 31
   days).
2. **The record.** A failed record: `GET /failures?itemId=<id>&all=true` gives its `seq`, its code and its line and
   column in the landed file. A record that mapped wrongly: the item's coverage report (§10.3) lists each record by
   `seq`, with its outcome and its mapping (`ccda/2`). An item holds one record for a C-CDA document; one a row
   for a CSV file, where the record's `source_line` is the row's line in the file, with or without a header.
3. **Which set made it.** `GET /items/{itemId}/status` and the coverage report name the set and its digest: the
   fix must change that set and nothing else.
4. **In the case.** The record's item must be one the case names (§10.6). Another example of the same fault is a
   change of scope, approved again.

**2. Before signing: the fix check.** On the synthetic copy first, then the real record.

1. **On the copy, with no grant.** Run the fixed set over the synthetic copy against the item's coverage report:

   ```bash
   java -jar transform-stage.jar set-coverage <fixed set .tar.gz> <copy.json> --against <item-coverage.json>
   ```

   It reports the set's digest line first, as a set the stage didn't run, and then each difference. The
   differences must be exactly the fix: here, one `onsetDateTime` more, or a path now read, a pair moved, a
   resource no longer repeated. Anything else changed is a regression. Keep the output in the ticket.
2. **On the real record, under a fix check's grant** (tier 2, `phase` `fix-check`, approved by someone else; one
   grant at a time, so the diagnosis grant ends first). Replay it twice:
   - with the stage's own set: `POST /items/{itemId}/replay` with `caseId`, `seq` and `sealTo`;
   - with the fixed set: the same, and `set`, the fixed set's `.tar.gz` in base64 (at most 8 MiB).
3. **Compare the two,** on your own machine, sealed to your key:
   - `stage`: the fail-fast outcome is `mapped` with the fixed set, or the same failure with a clearer place;
   - `report.issues`: the fault's issue gone or as intended (a warning where data is left out), no new error;
   - `output`: the field the reader missed is there, at the right path; nothing else changed;
   - `unread`: the path now read, if that was the fault.
4. **Record the fixed set's digest** in the ticket (the replay's index gives it). It is the digest that must be
   signed and deployed (§10.10). End the grant and attest the deletion (§10.12).

**3. Between signing and deploying: the verifier, at tier 0.** No grant is needed. Once the fix is signed (§10.10,
step 1), the verifier maps the real record with it, before it runs in the pipeline:

1. `POST /items/{itemId}/coverage` with `seq`, `sealTo`, `set` (the signed set's `.tar.gz`, base64) and
   `signature` (its signature, base64). On the CLI: `coverage --item-id <id> --seq <n>`, with the key, then the
   signature on one line, then the set, on standard input. The stage takes only a set signed by one of its own
   signers (`sdh.transform.wstl-signers`): otherwise `422 set-not-signed`.
2. The report's version names the signed set. Compare it with the item's coverage under the stage's set: the
   differences must be exactly the fix, as on the copy (step 2.1), now on the real record.
3. If they aren't, the fix goes back to its author, and is signed again after it changes.

**4. After deploying: the verification, at tier 0.** No grant is needed for these steps.

1. **Apply the fix to the record:** `POST /failures/{itemId}/{seq}/retry` for a failed record, or
   `POST /reprocess-runs` with the item for one that mapped wrongly (`dryRun` first). Either maps the record silver
   holds with the deployed set, as a new revision (§10.11).
2. **Coverage of the item** (`POST /items/{itemId}/coverage`): it maps the record again with the set now in force.
   The same views as the diagnosis, now right: the path read, the count whole, the pair to the right output path.
3. **The failure and the version:** `GET /failures?itemId=<id>&all=true` shows the failure `SUPERSEDED`;
   `GET /items/{itemId}/status` and the gold record's Provenance name the new set's version.
4. **Downstream:** the reader who reported it sees the resource right in the FHIR server.
5. **Only if a value must be seen,** a verify grant (tier 1 unless tier 2 is needed), and `lineage` of the new
   revision; end it as in §10.12.

If the verification fails, the case stays open: roll the set back (§10.10, step 6), and the fault goes back to §10.4.

## 16. Quick reference

**The control API** (`/api/v1`, a token from the buyer's identity provider with MFA; every call audited; sealed
answers need a registered key and `sealTo`):

| Step | Call | Permission |
|---|---|---|
| List failures | `GET /failures?itemId=<id>[&all=true]` | `pipeline.view` |
| Item status, versions | `GET /items/{itemId}/status`, `GET /version` | `pipeline.view` |
| Shape (tier 0; `exportForm` for tier 0x) | `POST /failures/{itemId}/{seq}/shape`; `POST /failures/shape` for a span | `data.shape` |
| Coverage (tier 0; `exportForm` for tier 0x; `set` and `signature` for a signed set not yet deployed) | `POST /items/{itemId}/coverage`; `POST /items/coverage` for a span | `data.shape` |
| Find items | `POST /items/find` | `data.shape` |
| Register a key | `POST /operator-keys` | `keys.admin` |
| Open a case; ask for a grant | `POST /debug-cases`; `POST /debug-cases/{id}/grants` | `debug.request` |
| Approve, review, revoke, attest, waive, close | `POST /debug-cases/{id}/approve` and the rest | `debug.approve` |
| Lineage (tier 1 or 2) | `POST /items/{itemId}/lineage` | `phi.debug`, a grant |
| Replay (tier 2; `set` for a fix check) | `POST /items/{itemId}/replay` | `phi.debug`, a grant |
| Export a failure | `POST /failures/{itemId}/{seq}/export` | `phi.export` |
| Retry, decline, reopen | `POST /failures/{itemId}/{seq}/retry` (and `/decline`, `/reopen`); `correct` is withdrawn | `pipeline.operate` |
| Retry many in one run | `POST /retry-runs` (`code`, `failedBy`, `failedFrom`, `failedTo`, `limit`, `dryRun`); `GET /retry-runs/{runId}` | `pipeline.operate` (`pipeline.view` for a dry run); `pipeline.view` |
| The producer's failure report (sealed to the producer) | `GET /failures/report?from=&to=[&csv=true]`, at each stage | `pipeline.operate` |
| Waiting for the producer's resend; resolve by a resend; close by agreement | `GET /failures/waiting?days=`; `POST /failures/{itemId}/{seq}/resolve` (`by`), `/close` (`agreed`) | `pipeline.view`; `pipeline.operate` |
| Pause, resume, drain | `POST /pause`, `POST /resume`, `POST /drain`; `GET /drain` | `pipeline.operate`; `pipeline.view` to check |
| Reprocess | `POST /reprocess-runs`; `GET /reprocess-runs/{runId}` | `pipeline.operate`; `pipeline.view` |
| Audit | `GET /audit/events` | `audit.read` |

The CLI in each pod has the same commands (each kit's "Operator commands"); under the `hipaa` profile it runs only
those that view state unless given `--break-glass "<reason>"` (HIPAA-OPERATIONS.md §2.4), so the API is the
everyday route.

**Refusals in a debug case** (HIPAA-OPERATIONS.md §9.1): `403 no-active-grant` (no active grant naming you, of the
tier, in an open case naming the stage and covering the item; or, for an unsigned set, not a fix check's),
`403 not-for-yourself` (approving your own case or grant), `403 separation-of-duties` (an approver asking for a
grant, or someone who approved in the case), `403 separate-verifier` (the debugger asking to verify),
`409 grant-pending` (a grant of yours still waiting or active in the case), `409 attestation-owed` (a close before
every read is attested), `409 replay-refused` (another replay running in the pod, the stage's set changed on disk,
or a stage with no set to replay), `422 set-not-loaded` (an unsigned set that won't load).

**Where this has been tried:** the harness's `debug` scenario runs a case through split and convert on
Testcontainers and the sandbox, and `scripts/sandbox.sh debug-access-check` runs the transform stage's tier 0,
lineage and replay, the fix check included (DEBUG-ACCESS.md §13.10, §13.11).
