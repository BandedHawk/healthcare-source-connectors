# Scoped access for debugging the stages: intent

Status: **Intent, decided 2026-12-07 with the user (permissions, review, grant rules and `phi.export` the same
day, §2 items 8–11); DA1, tier 0 on a failed record, built 2026-12-07 (§13.1); DA2, an item's read coverage,
built 2026-12-07 (§13.2); the rest not yet designed or built** · Companion to
[CONTROL-API.md](CONTROL-API.md), whose permissions and four eyes it builds on, to
[HIPAA-OPERATIONS.md](HIPAA-OPERATIONS.md) §5, the break-glass whose attestation it reuses, and to
[HIPAA.md](HIPAA.md) §11.1 P15, which lists it as product work.

## 1. Why

When a stage processes data wrongly, someone has to find out why, and the answer is often in the live data. This
is a last resort: most faults are found from what the pipeline already keeps without values (a failure's class
and place, counts, versions). When that isn't enough, access to the data has to be scoped to the problem, to the
people working on it and to the time they need, and every read accounted for.

Faults are raised by people on the buyer's side: an operator who sees failures, or a reader of gold or of the
FHIR server it feeds who finds data missing, duplicated or in the wrong place. The product is operated by the
buyer ([HIPAA.md](HIPAA.md) §8); faults in the standard WSTL sets are the vendor's to fix, faults in a kit set
the buyer's delivery team's ([WSTL-SET-KIT.md](WSTL-SET-KIT.md)).

What exists today, and where it stops:

- Failures wait for a person, kept encrypted with their class and place and no values
  ([STAGES.md](STAGES.md) §15.3). `failures export`, `restore` and `patients` need `phi.export` and are sealed to
  the caller's key; a plaintext restore needs `phi.break-glass`, a ticket and four eyes.
- **The access is by role, not by case.** A holder of `phi.export` can export any failure of the pipeline at any
  time; nothing ties it to an incident, a set of items or a time.
- **It is one stage at a time.** A fault in convert or transform is usually found by comparing the item's forms
  across the stages (the landed document, the split record, convert's output, transform's), which today are three
  operations under no common reference.
- **Diagnosis is on a workstation.** Report mode is run on an exported record, so the plaintext sits wherever it
  is run for as long as the work takes.
- **There is no place for a trace with values.** Issue text never quotes a document's values, and values never
  go to logs or telemetry, so the trace that would explain a mapping is never made in the cluster.
- **Wrong output is not a failure.** Nothing is kept for a record that was processed without error but mapped
  wrongly, which is the harder kind of fault.

These were KNOWN-GAPS.md §5's row on access to a failure's content; with DA1 to DA8 built and tried on the
sandbox (§13), the row was removed on 2026-12-08.

## 2. What is decided

1. **Two kinds of problem are in scope** (§3): data whose shape breaks a stage, and a stage that gives unexpected
   output (too much, dropped, or in the wrong place). **Silent failures, found only in gold or the FHIR server,
   are in scope.**
2. **Access is tiered** (§5), from a view with every value masked to the existing plaintext break-glass.
3. **Tier 0, the masked view, can be PHI.** It is handled as PHI: gated by a standing permission and audited, with
   no debug case needed.
4. **A debug case lives until the buyer approves its completion** (§6): the signed fix is deployed, the buyer has
   done the final test, and approves.
5. **Nobody holds access for the case's life.** Access is by short grants, one person, one tier, one phase
   (§7).
6. **The buyer's final verifier is a different person from whoever diagnosed the fault** (§7.3).
7. **Decrypted copies are dealt with by attestation, as for the break-glass** (§9): one process, not two.
8. **The permissions are `data.shape`, `debug.request`, `debug.approve` and `phi.debug`** (§11). None is in use:
   the control API's are `pipeline.view`, `pipeline.operate`, `phi.export`, `phi.break-glass`, `audit.read`,
   `audit.admin`, `keys.admin` and `data.admin` (checked 2026-12-07).
9. **An open case is reviewed at least every 30 days** (§6). The buyer's service levels for fixing a pipeline
   fault are expected to be much shorter; 30 days is the longest a case goes unreviewed, not a target.
10. **Whoever approves a grant in a case can't hold a grant in it later** (§7.2).
11. **`phi.export` stays as it is** (§11.1): HIPAA doesn't require it to be narrowed to cases. It would be
    narrowed if the regulations came to require it.

## 3. The two kinds of problem

**The data's shape breaks a stage.** The splitter, the converter or the transformer fails on an item. A failure is
kept with its class and place. What broke it is usually the structure or the form of a value, not its content:
an element nested where it wasn't expected, an empty element, a date like `20241301`, a decimal comma, an
invisible character. Tier 0 (§5.1) is meant to settle these without a case.

**A stage gives unexpected output.** The item is processed without error, but the output has too much in it (a
duplicate, an extra resource), has dropped something, or has put data in the wrong place. Most of these are
mapping faults in the transform stage, and many are found far downstream: a reader of the FHIR server doesn't see
an allergy they expect, or sees a value in the wrong field. Tier 0 finds most of them too, and can find patterns
across many items; a case is needed when the mapping depends on the values themselves (§5).

Landing is out of scope: its failures come before there is an item, and are transport faults that the health
check and the support bundle already cover.

## 4. Finding the items

Faults are reported in the reader's terms, so a case may start from any of these, each resolved to item IDs when
the case is opened:

| Reported as | Resolved through |
|---|---|
| a failure | its item ID and seq |
| a FHIR resource in gold or the FHIR server (wrong field, too much) | its Provenance, which carries the item's content digest and the set's version ([TRANSFORM-PROVENANCE.md](TRANSFORM-PROVENANCE.md), DESIGN.md (hs)) |
| a patient with data missing | the patient index (DESIGN.md (ha)), which lists the patient's items |
| an item | itself |

The resolved items, capped (a number to be set; §12), are what the case covers. The approver sees how many before
approving. Adding items later, such as another example of the same pattern, is a change of scope and is
approved again.

## 5. The tiers

| Tier | Shows | Gate |
|---|---|---|
| 0 | structure, text features, read coverage, counts (§5.1); one item, or summed over many | standing permission and audit, handled as PHI; a case for an item with a restrictive security label |
| 0x | tier 0 in its export form (§5.2), for use outside the buyer's organization | as tier 0, and the export form signed off by the buyer's privacy official |
| 1 | terminology: codes and code systems, with free text and identifiers removed | a grant in a debug case |
| 2 | every value, free text included: the lineage bundle (§8.1) and the replay trace (§8.2), sealed | a grant in a debug case, four eyes |
| 3 | plaintext | the existing break-glass (HIPAA-OPERATIONS.md §5), unchanged |

Values are needed only where the mapping depends on them: a code that decides the resource type or a ConceptMap
entry, units, date precision, a lookup, or the meaning of free text ("negative for …" mapped as a finding).

### 5.1 Tier 0

Every value is masked; what is kept is what a stage's code reacts to.

- **Structure:** element and attribute names, nesting, how many of each, template IDs. Each format has its own
  rule for what is structure. In C-CDA, element names are schema, and the OIDs of public code systems (LOINC,
  SNOMED CT, RxNorm) are kept; an identifier's `root`, which names the facility that issued it, is masked, as are
  narrative `ID` attributes. In CSV headers, JSON keys and custom XML, names may be data, and the format's rule
  says which are kept.
- **Text features,** for each text value:

  | Feature | Kept as | A fault it explains |
  |---|---|---|
  | markup | tag names and nesting (`<content>`, `<br/>`, CDATA), the text masked | narrative markup read as plain text |
  | delimiters | as written (`, ; \| ~ * ^ :`) | an X12 or CSV separator inside a value |
  | control and invisible characters | by name (`⟨ZWSP⟩`, `⟨BOM⟩`, `⟨NBSP⟩`, `⟨TAB⟩`) | trimming or a comparison that fails |
  | encoding | flags: invalid UTF-8, mojibake-shaped runs, mixed scripts | input read with the wrong codec |
  | embedded payloads | a base64 run and its length, a MIME type, escaped XML or JSON inside text | an attachment or a nested document in a string |
  | value-like tokens | the token's class: date, number with unit (`9 aa`), comparator (`<9`), code-like (`A99.9`), a narrative reference's `#id` | a unit or comparator left in a value; a reference resolved to the wrong text |
  | length | bucketed (1–10, 11–50, 51–200, …) | truncation; empty against missing |

- **Read coverage,** in the transform stage: which input values the mapping read, which it never read, and where
  what it read went in the output. The mechanism is `ReadTracking`, tried in DESIGN.md (go): over 17 synthetic
  documents it left the output byte for byte the same, at no measurable cost. Each value is read (its content
  taken, so it may be in the output), only tested (compared, or tested in a condition), only keyed (its hash
  taken), or untouched; only a read value counts as read (§13.13). Where a read value went is found by equal
  text, so a value the mapping changes (a date reformatted) has no pair; each output path is counted too, so a
  value read and lost shows as one fewer there (three allergies, two onsets: §13.17).
- **Counts:** resources by type, duplicates by identifier system, and the resubmission and reprocess links that
  explain a second copy (a resubmission is linked to the first, never a replacement).
- **Issues:** each record's row keeps the issues its stage's step raised (the transform stage's warnings, and a
  failure's with the error that failed it), each its severity, the rule ID of the check and its line and column
  in the item, never the check's message (`issues`, `issue_count`, DESIGN.md (in)); the rule's summary in the
  set's `rules.json` says what it means. Read coverage counts them by rule, and a copy must raise the same rules
  as often to match (`set-coverage --against`). Summed across records with no item, the stage's
  `sdh.records.issues` counter (by rule and severity) is telemetry, not tier 0: a rule ID names a check, never a
  value.

**Why tier 0 can be PHI.** About one item, linked to it, it is health information about a person anyone who can
follow the item ID can identify ("14 medications, a pregnancy observation, an implant"). The masks say things too:
`999-99-9999` in a comment says an SSN is there, and lengths with a rare structure can narrow who it is. So tier 0
is handled as PHI inside the buyer's organization: a permission, an audit event per read, never in logs or
telemetry, and minimum necessary. It needs no case because it is the minimum necessary for the job, not because it
isn't PHI. An item whose security labels restrict it (DS4P, DESIGN.md (ff); Part 2,
[CLEARINGHOUSE-PART2.md](security/CLEARINGHOUSE-PART2.md)) needs a case even for tier 0, since its structure alone
can disclose (a substance use section).

### 5.2 Tier 0x: the export form

For tier 0 to leave the buyer's organization, to the vendor for a fault in a standard set:

- no item ID or other link to the item;
- lengths bucketed, never exact;
- facility OIDs masked;
- items with a restrictive security label left out;
- summed views with small counts suppressed.

Whether that is de-identified (Safe Harbor, or Expert Determination) is for the buyer's privacy official to
decide; the product makes no such claim. It goes through the support channel as the support bundle does
(HIPAA-OPERATIONS.md §9): read or put through the buyer's DLP check first.

From it, the vendor builds a synthetic document of the same structure and value forms, with made-up values, that
reproduces the fault in its own lab. Nothing of the original values survives in it but their form and length
bucket. Faults that depend on values don't reproduce this way, and go to a case.

**As built (DA4, §13.15):** tier 0's masks already give the first four, and its sums the fifth, so the export form
is the same view, marked `"tier":"0x"` and carrying the reference of the privacy official's sign-off. The sign-off
is the buyer's: the official decides whether the form may leave, and on what terms, and signs; the signed form is
filed in the buyer's records, and only its reference is set at each stage, as
`sdh.control.debug.export-sign-off`. Unset, the export form is refused. Where the pipeline has a data boundary, the
request also says where who gets it is (`recipientLocation`), and what allows that if it is outside. A draft of the sign-off, and of the
debugging-support schedule its recipient works under, are in [agreements/](agreements/README.md), for counsel.

## 6. The debug case

A case is the container: what may be looked at, why, and until when.
How an operator works a case from a reported problem to a verified fix in service, stage by stage, is
[DATA-FAULT-RUNBOOK.md](DATA-FAULT-RUNBOOK.md); HIPAA-OPERATIONS.md §9.1 gives the calls in order.

- **Opened** through the control API with a ticket and a reason: the pipeline, the stages, and the items, given
  as in §4. Opening it needs approval by the security official or their delegate.
- **Its scope is fixed** when it is opened. The items' later forms are in it: an item reprocessed or resubmitted
  under the case is reached through its links, so the fix can be checked on the same data.
- **It gives no access by itself.** Access is by grants inside it (§7).
- **Reviewed** by the security official at least every 30 days it stays open, whether or not a grant is active,
  since a fix can wait on a release. The buyer may set a shorter period to match its service levels; 30 days is
  the longest, not a target.
- **Closed** when the buyer approves its completion: the signed fix is deployed, the item reprocessed, the final
  test done. Closing revokes every grant, deletes every held result, and attaches the case's summary to the
  ticket: every grant, every read under each, each attestation (§9), each waiver (§7.3). The summary serves the
  accounting of disclosures (§ 164.528) where the vendor was a grantee.

## 7. Grants

A grant is one person, one tier, one phase of the case, for a short time, approved by someone else.

### 7.1 By phase

| Phase | Who | Access |
|---|---|---|
| Diagnose | the debugger | tier 0 always (by permission); tier 1 or 2 by grant: default 8 hours, renewed with a reason and approved again |
| Reproduce | the debugger | none: from tier 0 they build the synthetic document, and the grant lapses |
| Develop the fix | a developer | none: the work is against the synthetic document |
| Check the fix on the real items, before signing | the debugger | a short tier 2 grant for a replay with the unsigned set (§8.2) |
| Sign, release, deploy, reprocess | engineering, then the buyer's operators | none |
| Final test | the buyer's verifier | tier 0 first: the coverage shows the path now read and where it went, the counts match; a short tier 2 grant only if values must be seen |
| Close | the buyer's approver | none: the approval closes the case |

Between grants, nobody in the case has any access beyond tier 0.

### 7.2 Approval

- Nobody approves their own grant.
- A tier 1 grant needs one approver; a tier 2 grant needs four eyes, as the other PHI actions of the control API
  do.
- Whoever approves a grant in a case can't hold a grant in it later.

### 7.3 Separation of duties

- **The buyer's final verifier is a different person from whoever diagnosed the fault.** The API refuses a final
  test grant to anyone who held a diagnose or fix-check grant in the case.
- The debugger can't approve the case's completion; the verifier may, as the final test and the approval are the
  buyer's together.
- A vendor engineer gets grants only to diagnose and to check a fix, never to verify: the final test is the
  buyer's.
- **A buyer too small to have two qualified people:** a compliance rule, `debug-separate-verifier`, which the
  security official may waive for one case, as `cli-four-eyes` is waived. The waiver and its reason are audited
  and listed in the case's summary.

### 7.4 Vendor engineers

The product lets a vendor engineer be a grantee as anyone else is: a principal from the buyer's identity provider,
with a sealing key registered by someone else. Whether to do so is the buyer's decision: access-based support,
under a BAA, while the buyer still operates the pipeline (VENDOR-COMMITMENTS.md §1.3, V1a). Under a managed service
the vendor operates the pipeline and its engineers are inside it already; their roles there are the agreement's
(SUPPORT-AND-DEBUG-ROLES.md §6). A support engineer is otherwise given no role
(HIPAA-OPERATIONS.md §9). How a buyer sets this up, and the groups for every role in a case:
[SUPPORT-AND-DEBUG-ROLES.md](security/SUPPORT-AND-DEBUG-ROLES.md).

## 8. What a grant gives

### 8.1 The lineage bundle

An item's form at every stage the case covers, from the landed document to the failure or the gold record, with
the links between them and the versions that made each. Sealed to the grantee. At tier 1, only codes and code
systems; at tier 2, everything.

As built (DA6, §13.6), each stage gives its own slice, one call a stage under the same grant, and the debugger
joins them by item, record number and record ID: one stage gathering the others' forms would mean a stage reading
another's PHI, a trust path the stages don't have today, for nothing the debugger can't do by calling each.

### 8.2 The replay

The stage's code run again on the item, in the cluster, with a full trace: each value read, each rule that fired,
each output field written, and every issue with its values. It runs in the stage's control API pod (decided
2026-12-08, over a Job of its own: no new cluster privilege, and no record passed to a Job through the cluster's
store), under limits there (§13.9).

- **No side effects:** nothing committed, nothing sent to a queue, nothing in logs or telemetry. The result is
  sealed to the grantee as it is made, as `lineage`'s is, and nothing is held.
- **An unsigned WSTL set may be given** to a fix-check grant's replay, and only there: it lets a fix be tried on
  the real item without the item leaving the cluster. The set's digest is audited. Signed sets are still the only
  ones the stages run.
- **Its engine is quickrun's report mode** (§8.3), so what the replay shows is what quickrun shows on a
  workstation, with every error and its place in one pass, and there is one runner to keep right, not two.

### 8.3 Quickrun

Quickrun (whistle-quickrun, and ccda-quickrun for a C-CDA document) is how a mapping fault is diagnosed today: the
record is exported and run in report mode on a workstation. It is fast to iterate with, and it lists every error at
once. Its weakness is where it runs, not what it does: on a real record, the plaintext is on a laptop for as long
as the work takes (§1). So it is kept, in three places, and only one of them uses a real record.

| Where | On what | Under |
|---|---|---|
| In the replay (§8.2) | the real item, in the cluster; the result sealed | a tier 2 grant |
| On a workstation | a synthetic copy built from tier 0 (below); no PHI | `data.shape` for the tier 0 it is built from; nothing for the copy |
| On a workstation | the real record, exported | a tier 2 grant or `phi.export`, and attestation (§9); the exception, used only when the replay can't do the job |

**The synthetic copy is the usual route.** The item's shape (§5.1) and read coverage give enough to write a stand-in
by hand: the same paths and templates, values of the same forms (`99/99/9999`), and the same oddities (a no-break
space, mixed scripts, markup in a text field). The debugger iterates on it with quickrun as freely as they like, and
the copy becomes the regression test that goes with the signed fix. Whether the copy reproduces the fault is checked
without seeing a value: its read coverage, run through quickrun, must match the real item's (the same paths read,
tested and unread, the same pairs, the same outcome). The transform image's `set-coverage` does that (DA7a, §13.12):
it gives the report DA2 gives for a copy, and with `--against` compares it with the item's. **Write the copy at the
item's size,** as many values at each path as the shape counts: then the counts are compared too, and a fault that
loses one value of several at a path, which changes only a count, is shown (§13.17). A smaller copy is compared
without its counts, and the command says so.

**Whatever the route, the run must match the stage's:**

- **The same set.** ccda-quickrun's built-in set is not the deployed one. A diagnosis runs the set whose version
  and digest the stage ran (both in the item's coverage report and in its Provenance), given with `-m`; quickrun is
  to print the digest of the set it ran, so the match can be shown in the case: `set-coverage` prints it first, as
  `set-digest` does (DA7a).
- **The same runtime.** A quickrun jar from an incremental build of healthcare-data-harmonization can carry old
  classes; it is built with `mvn clean install`, at the runtime version the stage reports.
- **The mode.** The stage is fail-fast; report mode goes on past the first error, and the errors after it may be its
  consequences. A finding says which mode it came from, and the fix is checked in fail-fast as well.
- **The same reader.** ccda-quickrun and the converter both choose Woodstox by name (DESIGN.md §6.4, (ao)), so
  lines and columns agree.

A buyer may run quickrun on their own records on their own systems; that is theirs to govern, not this design's.

## 9. After a grant: attestation, as for the break-glass

A grant's end stops new reads; it can't take back what was decrypted. So it is dealt with exactly as a
break-glass result is (HIPAA-OPERATIONS.md §5): at the end of each grant that returned values (tier 1 or 2), the
grantee deletes their copies and the security official checks that they did, recorded against the ticket with the
time of the grant's audit event. The case's summary lists one check per such grant.

This relies on trust, as the break-glass does; the risk is documented once, with the break-glass, not again here.
Tier 0 needs no attestation: it is handled as PHI under permission and audit.

## 10. Audit

Every step is an audit event in the journal, with the caller as principal and no values. Reads through an
operation are named as every operation is: `control.<operation>` through the API, `admin.<command>` through the
CLI ([AUDIT-EVENTS.md](security/AUDIT-EVENTS.md) §6). So tier 0 on a failed record is `control.shape` (DA1), and
the lineage bundle and the replay will be named by their operations. The case's own events are proposed, to be
settled in the design:

- `debug.case_opened`, `debug.case_scope_changed`, `debug.case_reviewed`, `debug.case_closed`;
- `debug.grant_requested`, `debug.grant_approved`, `debug.grant_expired`, `debug.grant_revoked`;
- `debug.attested`.

Settled in DA5 (§13.4): each step a person takes is its operation's event, `control.debug_case_open`,
`control.debug_grant_approve` and so on, as every control API call is, with the case, grant, grantee, tier and phase
as fields; what ends on its own is `debug.case_expired`, `debug.grant_lapsed`, `debug.grant_expired` and
`debug.case_review_overdue` ([AUDIT-EVENTS.md](security/AUDIT-EVENTS.md) §6.4). A case's scope doesn't change, so
there is no scope event.

## 11. Permissions

| Permission | Gives |
|---|---|
| `data.shape` | tier 0 and the tier 0x export form |
| `debug.request` | open a case, ask for a grant |
| `debug.approve` | approve a case or a grant |
| `phi.debug` | tier 1 and tier 2 reads, only inside an active grant naming the caller |

None of these was in use (§2 item 8). Each joins the control API's set (CONTROL-API.md, "The API, as decided")
and [IDENTITY.md](security/IDENTITY.md) when built, where `IdentityGuideTest` checks each is named. `data.shape`
is built (DA1); the other three with DA5, and `phi.debug` gives `lineage` since DA6 (§13.6), and `replay` since DA7 (§13.9).

### 11.1 `phi.export` is not narrowed

The question was whether standing `phi.export`, which reaches any failure's content at any time, should be
narrowed to debug cases under the hipaa profile. Decided 2026-12-07: only if HIPAA requires it, and it doesn't:

- **Minimum necessary for uses** (§ 164.514(d)(2)) is by role: the covered entity names the people or classes of
  its workforce who need access, the PHI they need and the conditions, and limits their access to it. A
  permission held by named operators, sealed to each and audited, is that model; who holds it is the buyer's
  policy ([HIPAA.md](HIPAA.md) §4.1).
- **Information access management** (§ 164.308(a)(4)(ii)(B)–(C)) and **access control** (§ 164.312(a)(1)) ask
  for access granted by policy to those who need it, which a role does. Neither asks for access per incident.
- **The 2026 Privacy Rule changes** (91 FR 74848, HIPAA.md §4.7) leave § 164.514(d) as it was, and **the
  proposed Security Rule** (HIPAA.md §7) adds MFA, which the control API already requires, not per-incident
  access.

So a debug case is an addition: the route for people who don't hold `phi.export`, and for what it doesn't reach
(other stages' forms, read coverage, the replay). If the regulations change, or a buyer's policy is stricter,
narrowing it is the first change to make. This is the vendor's reading, not legal advice; the buyer's privacy
official decides who holds `phi.export`.

## 12. Open questions

- **The numbers:** settled 2026-12-07 (DA5): a case covers at most 100 items; a grant lasts 8 hours unless asked,
  24 at most; the review period is `sdh.control.debug.review`, 30 days and at most that.
- **The codes tier's line:** settled for XML and JSON in DA6 (§13.6); delimited, X12, EDIFACT and HL7 v2 have no
  rule yet, so tier 1 withholds them and tier 2 shows them.
- **Read coverage's limits:** settled 2026-12-08 (§13.13): a value only tested or only keyed is counted apart
  from one read, so "read" no longer takes in a condition. Left: a function that tests a value's text
  (`matchesRegex`) still reads it, and a value only tested may have decided the output (a code translated by
  conditions), so "tested" sends the debugger to the set, not to "dropped".
- **Other stages:** read coverage is for the transform stage; whether convert needs an equivalent.
- **Tier 0x's content:** the export form is tier 0 as it is (§13.15). A privacy official who wants less in it (no
  exact counts, no record numbers, sums only) would need the product to give a narrower form; none has asked.

## 13. Build steps (proposed)

| # | Step | Needs |
|---|---|---|
| DA1 | Tier 0 on one failed item, convert and transform: structure and text features, through the control API under `data.shape`, audited. **Built 2026-12-07** (§13.1) | nothing new in the access model |
| DA2 | Read coverage per item in the transform stage, from `ReadTracking`; counts. **Built 2026-12-07** (§13.2) | DA1 |
| DA3 | Tier 0 summed over many items (an intake, a span), small counts suppressed; items found by resource and by patient (§4). **Built 2026-12-07** (§13.3) | DA2 |
| DA4 | The tier 0x export form. **Built 2026-12-08** (§13.15), with draft agreements for the sign-off and the vendor's support ([agreements/](agreements/README.md)) | DA3; the buyer's privacy official for sign-off |
| DA5 | Debug cases and grants: scope, approval, separation of duties, expiry, review, closing summary, audit. **Built 2026-12-07** (§13.4) | DA1 |
| DA6 | The lineage bundle, tiers 1 and 2. **Built 2026-12-07** (§13.6) | DA5 |
| DA7 | The replay, with the unsigned set for a fix check, on quickrun's report mode (§8.3). **Built 2026-12-08** (§13.9), tried on the sandbox (§13.10) | DA5 |
| DA7a | Quickrun gives an item's read coverage and the digest of the set it ran, for the synthetic copy (§8.3). **Built 2026-12-08** (§13.12), as the transform image's `set-coverage`, not quickrun | DA2 |
| DA8 | A harness scenario at the three levels; HIPAA-OPERATIONS.md gains the procedure. **Built 2026-12-08** (§13.11): Testcontainers and sandbox levels pass; AWS: all 13 pass (`restore` and `erasure` rerun after a harness fix) | DA5–DA7 |

### 13.1 DA1, as built (2026-12-07)

DESIGN.md revision (ht).

- **The operation:** `shape`, on the convert and transform stages (every stage built on `connector-record-stage`):
  `POST /failures/{itemId}/{seq}/shape` on the control API, `shape --item-id <id> --seq <n>` on the CLI.
  Permission `data.shape`. Like `export`, it reads the failed record as the stage kept it (the record's read is a
  `reader.record_read`), and gives its view as JSON sealed to one of the caller's registered keys. Audited as
  `control.shape` or `admin.shape`, with the record's size, its format and the number of paths in the view.
- **The view** (`connector-stage`, `com.sdh.healthcare.connector.stage.shape`):
  - the format is told from the first character: XML, JSON, or text read a line at a time;
  - each path, how often it occurs, and the forms of its values, each with a count: digits as `9` (a run over 12
    as `9{n}`), a run of letters as `A`, spaces collapsed, punctuation and symbols kept, invisible characters by
    name, OIDs as `oid` and UUIDs as `uuid`; a value over 64 characters has no form, only its features;
  - each value's length bucket and text features as §5.1's table lists them, with `cdata`, `blank`,
    `leading-space`, `trailing-space`, `crlf` and `number` besides; and for the record, a byte order mark and
    invalid UTF-8;
  - shown as written: template IDs (`templateId`, `typeId`), HL7's structural attributes (`classCode`,
    `moodCode`, `nullFlavor`, `negationInd`, `xsi:type` and the like), OIDs under HL7's public arcs (.1, .4, .5,
    .6, .10, .12), and JSON's `true`, `false` and `null`. Terminology codes are masked: they are tier 1;
  - a record that isn't well formed gives the paths read up to where it stopped, and the line, column and the
    parser's class there, never its message, which can quote the text. The XML parser is set up as the
    converter's: no DTDs, no external entities;
  - bounded: at most 5,000 paths and 20 forms a path, the rest counted.
- **Restricted records are refused:** a confidentiality code of `R` or `V` (`confidentialityCode`, or a FHIR
  `security`), or a DS4P privacy template, refuses the view, audited with `outcome` `restricted`. So does a record
  whose stored row is labelled `R` or `V`, or with any policy code, by its intake's or facility's declared labels
  (DS4P-TAGGING.md §5.4), read before its content is. They wait for a debug case (DA5).
- **Limits:** element names in XML and keys in JSON are taken as structure. A JSON key that doesn't look like a
  name is shown by its form, but an XML element name is shown as written, which is wrong for custom XML whose
  names are data. Delimited, X12, EDIFACT and HL7 v2 records are shown a line at a time, their separators in the
  forms, until each has a rule of its own. The window around a failure's own place (its line and column) isn't
  shown: the fail store keeps no place.
- **Tests:** `RecordShapeTest` (10) and `FailureCommandsTest.givesAFailedRecordsShapeSealed`; the guides'
  checks (`IdentityGuideTest`, `AuditEventsCatalogueTest`).

### 13.2 DA2, as built (2026-12-07)

DESIGN.md revision (hu).

- **The operation:** `coverage`, on every record stage whose step can map a record again, which is the transform
  stage: `POST /items/{itemId}/coverage` (`seq` in the body for one record), `coverage --item-id <id> [--seq <n>]`
  on the CLI. Permission `data.shape`. It reads each current record of the item's newest generation from the
  stage's source, as a reprocess finds them, each read a `reader.record_read`; maps it again under the set in
  force, with nothing stored or sent and no provenance added; wipes it; and gives the report as JSON sealed to the
  caller's key. Audited as `control.coverage` or `admin.coverage`, with the number of records mapped.
- **The report** (`CoverageReport` in `connector-stage`, filled by the transform stage's `ReadCoverage`):
  - `input`: each input path, general (`[*]` for indexes, keys as `shape` shows them), with how many values it
    held and how many the mapping read, from `ReadTracking`. A path with values never read is where data was
    dropped. The converter's own positions (`#line`, `#col`) are left out;
  - `pairs`: an input path and an output path holding the same text, with how often: where read values went. A
    value is paired only if it has at least 4 characters and is found at no more than 3 input paths. Output paths
    name a resource's type after its key (`.entry[*].resource<Patient>.name[*].given[*]`);
  - `resources`: the output's resources by type;
  - `duplicates`: by resource type and identifier system, how many identifier values occur more than once. Values
    are compared by SHA-256 while the report is built and never written; a system is shown when under HL7's URLs
    or public OID arcs, else `local`;
  - `records`: each record's outcome: `mapped`, the class of what the mapping threw (with what was read before
    it), or `TRANSFORM_UNSUPPORTED`; and `version`, the versions the stage's mapping stamps.
- **Restricted items are refused** as `shape` refuses them, on the input's labels and the output's
  (`meta.security`).
- **Limits:**
  - `ReadTracking`'s own: until 2026-12-08 a value only tested in a condition counted as read, and one used only
    as a key as unread; now each is counted apart (§13.13);
  - pairs are by equal text only, so a value the set changes is read but has no pair;
  - the mapping is the set in force now, so for an item mapped under an earlier version the report says what the
    current set does with it; comparing with what is stored, and the resubmission and reprocess links, are DA3's.
- **Tests:** `ReadCoverageTest` (4, in the transformer: a small set's reads, pairs, resources and repeated
  identifier, failures and unsupported records, a restricted record, and a US Core document with no value in the
  report); the guides' checks.

### 13.3 DA3, as built (2026-12-07)

DESIGN.md revision (hv).

- **An intake is a stage's own:** a pipeline carries one intake, so a stage's failures and records are already one
  intake's, and a sum is chosen by a span within it.
- **Summed shape:** `shape --from T --to T [--error-code C]` (`POST /failures/shape`), on the convert and transform
  stages. The stage's open failures that failed in the span (at most 31 days), at most 1,000, each record read as
  for `shape`; their views summed by `TierZeroSum` (`connector-stage`'s `shape` package).
- **Summed coverage:** `coverage --from T --to T` (`POST /items/coverage`), on the transform stage. The items whose
  output the stage stored in the span (at most 31 days), at most 200, each mapped again as for `coverage`.
- **The sum** gives, for each entry, how many views it was seen in (`views`: records for shape, items for coverage)
  and how often in all (`count`; for an input path, also `read`):
  - for shape: each view's format, size bucket and whether it parsed whole; its record features; the class of a
    parser's error; each path; each path's value forms;
  - for coverage: each record's outcome; each input path; each pair; each resource type; each repeated identifier
    system; and the versions the mapping stamps.
- **Small counts are left out:** an entry seen in fewer than 11 views is not shown, only how many were left out in
  each section (`suppressed`). 11 is the CMS cell-size rule, which suppresses counts of 1 to 10. Where a section's
  entries split the views between them (format, size, parsed whole), one entry left out alone could be had from the
  total less the others, so the next smallest is left out with it. Fewer than 11 views give no sum at all, refused
  and audited with `outcome` `too-few`. The minimum is fixed, not a setting: lowering it is a privacy decision, and
  §12's numbers are still open.
- **Restricted views are left out** of a sum, not refused: how many is given, as `1-10` when below the minimum, and
  audited as `refused_count`. Summing them needs a debug case (DA5).
- **Finding the items** (§4): `find-items` (`POST /items/find`), `data.shape`, on every record stage. With a
  patient's identifiers on standard input after the key, as `patients` takes them: their records through the
  patient index over any span, or without one over at most 31 days. With `--resource Type/id`: the FHIR records in
  the span (at most 31 days) holding that resource, as a resource itself or as a Bundle entry by `id` or by
  `fullUrl` `urn:uuid:<id>`. Gives each record's item, seq and record ID, at most 10,000, sealed; shows counts only.
  The identifiers and the resource are never audited. A reader of the FHIR server can usually skip it: the stage's
  Provenance names the item (TRANSFORM-PROVENANCE.md §2.5). `patients` already gave a patient's records under
  `phi.export`, with the identifiers each names; `find-items` gives only where they are, which is what a debugger
  needs, under the tier 0 permission.
- **Limits:**
  - a summed coverage maps again under the set in force, as one item's does; comparing with what is stored, and
    the resubmission and reprocess links §5.1 counts, are not yet given;
  - the 1,000 failures and 200 items are the first in the span; a span with more says nothing of the rest;
  - finding by resource reads every FHIR record in the span: no index finds a resource;
  - a failure of a whole item, with no record of its own, isn't summed.
- **Tests:** `TierZeroSumTest` (4: what few records have left out, the second entry in a split section, too few and
  the restricted, coverage summed), `FailureCommandsTest.sumsTheShapesOfASpansFailuresSealed`,
  `PatientsCommandTest.findsTheItemsOfAPatientOrAResource`; the guides' checks.

### 13.4 DA5, as built (2026-12-07)

DESIGN.md revision (hw).

- **Where:** the control API's own operations (`DebugCaseCommands`), on `DebugCases`, in four tables beside the
  operator keys: `sdh_debug_cases`, `sdh_debug_grants`, `sdh_debug_reads` and `sdh_debug_roles`. None of them holds
  PHI: items by ID, people by principal, reasons as checked text. As built here they were in each stage's own
  schema, so a case was known only at the stage it was opened at (§13.7); since §13.8 they're in the pipeline's
  shared control schema, and any stage's control API serves a case.
- **A case** (`POST /debug-cases`, `debug.request`): a ticket, a reason, the stages, and at most 100 items, each
  an item or one of its records, as `find-items` gives them (§4). Its scope is fixed. It waits for someone other
  than its opener with `debug.approve` as long as `sdh.control.approval.ttl`; approved, its review falls due after
  `sdh.control.debug.review` (30 days, the longest). Its state: `awaiting-approval`, `open`, `rejected`,
  `expired`, `closed`.
- **A grant** (`POST /debug-cases/{id}/grants`, `debug.request`): a grantee (the caller unless named), a tier (1
  or 2; a fix check is 2), a phase (`diagnose`, `fix-check`, `verify`) and 1 to 24 hours, 8 if not given. One
  waiting or active grant per grantee per case; a renewal is a new grant, asked for once the last has ended. It
  begins when approved. Where the pipeline has a data boundary, it says where the grantee will read from
  (`granteeLocation`), and what allows that if it is outside (`locationBasis`): the approver sees both
  (security/DATA-BOUNDARY.md §6.3, DB4). Its state is `awaiting-approval`, `active`, `rejected`, `lapsed`, `expired` or
  `revoked`.
- **The rules, kept by `DebugCases` in a transaction holding the case's row:**
  - a case isn't approved by its opener; a grant isn't approved by its grantee, and a tier 2 grant not by whoever
    asked for it (the control API's four eyes); a tier 1 grant asked for by an approver on someone's behalf may be
    approved by them, the one approver §7.2 asks;
  - whoever acts as an approver in a case (approving or rejecting it or a grant, reviewing, waiving, attesting)
    holds no grant in it, and whoever held one acts in it as no approver; `sdh_debug_roles` records both;
  - the final verifier held no diagnose or fix-check grant, nor the reverse, unless the case waives
    `debug-separate-verifier` (`POST /debug-cases/{id}/waive`), which is recorded in the case and its summary;
  - a case whose review is overdue gives no grant and approves none until reviewed;
  - whoever diagnosed or checked the fix doesn't close the case; the verifier may;
  - a case closes only once each grant that read something has ended and been attested (`409
    attestation-owed`).
- **Closing** (`POST /debug-cases/{id}/close`) revokes each active grant, lapses each waiting one, and keeps the
  summary with the case: the case, each grant with every read under it (`readList`) and its attestation, and each
  waiver. `GET /debug-cases/{id}` gives it, for the ticket; the product has no ticket system to attach it to.
- **Ending on its own:** each control pod's runner sweeps once a minute: a case or grant not approved in time,
  a grant past its length, and a case whose review fell due are each ended or marked by one pod and audited once
  (§10).
- **For DA6 and DA7:** `DebugCases.active(case, principal, tier, item, seq)` gives the grant that lets a read now
  (active, of that tier or above, in an open case not overdue that covers the item), and `read(grant, operation,
  item, seq)` counts and records the read, refused once the grant has ended. Nothing calls them yet, so a grant
  gives nothing until DA6.
- **Limits:**
  - closing deletes no held results: none exist until DA6 and DA7, which are to delete theirs on closing;
  - which grantee is a vendor engineer isn't known to the product, so §7.3's "a vendor engineer never verifies"
    is the buyer's to keep by whom they give `debug.request` and the verifier's role;
  - the summary is kept, not sent: the buyer attaches it to the ticket;
  - the review can't be done by anyone who held a grant, but nothing checks that the reviewer is the security
    official rather than another `debug.approve` holder: the role mapping decides that.
- **Tests:** `DebugCasesTest` (4: a case from opening to its summary; approvers and grantees kept apart, four
  eyes on tier 2; the waiver; what runs out ends, audited once, and an overdue case holds), and
  `ControlDebugCasesTest` (the routes, permissions, refusal codes and audit fields); the guides' checks.

### 13.5 DA1 to DA5 on the sandbox (2026-12-07)

`scripts/sandbox.sh debug-access-check` (SANDBOX.md, "Debug access"), with images built from the commit after DA5,
over 150 synthetic documents pushed to the demo pipeline, through the control gateway to the transform stage's
control API, tokens from the harness's test issuer. All 41 checks passed:

- **DA1:** a failed record's shape, sealed to a key a key admin registered for the debugger, came back as one part
  (291 KB opened, tier 0) and held none of the samples' names or patient identifiers; a caller without
  `data.shape` was refused (`403`).
- **DA2:** the item's coverage (73 KB) came back the same way, with the same check.
- **DA3:** the failures' shapes summed over two days (78 records) and the items' coverage (186 items), each with
  no entry from fewer than 11; `find-items` by a sample patient's identifier found 30 records through the patient
  index, the answer holding no identifier. By resource it was tried only with an ID that names no resource (0
  found, as it should): a real resource's ID would have to come from reading a gold record, which the check doesn't.
- **DA5:** a case over 5 items, opened, refused to its opener (`not-for-yourself`), approved by another; a tier 2
  diagnose grant refused to an approver (`separation-of-duties`) and to its own asker's approval
  (`not-for-yourself`), approved by the approver; a verify grant refused to the diagnoser (`separate-verifier`);
  the grant revoked and attested; a verifier's grant approved; the case closed with both grants in its summary,
  the verifier's revoked by the close. Each principal held both `debug.request` and `debug.approve` where a refusal
  was tried, so each refusal was the rule, not a missing permission.
- **Audit:** each step's `sdh.audit.control.*` event was in the journal, refusals included, and no event held a
  sample's name or identifier.
- **Found and fixed:** `gateway-up` expected the README's control Deployment to ask for 1 GiB; the README gives it
  1,536 MiB since 2026-12-02 (room for a restore repair), so `gateway-up` now takes the README's limit, whatever it
  is. The sweep (§10) wasn't waited out: nothing was left to expire.

### 13.6 DA6, as built (2026-12-07)

DESIGN.md revision (hx).

- **The operation:** `lineage` (`POST /items/{itemId}/lineage`, `phi.debug`), on the split, convert and transform
  stages, through the control API only: the CLI has no grants, and refuses it. The body names the case, the tier
  (1 or 2) and, if wanted, one record (`seq`); the key to seal to is the caller's own, as for every sealed result.
- **The gate:** an active grant naming the caller, of the tier asked or above, in an open case whose review isn't
  overdue, that names this stage and covers the item, or the record if the case lists records
  (`DebugCases.access`, the stage check added to DA5's `active`). Otherwise `403 no-active-grant`, audited, with
  nothing read. A tier 2 grant lets a tier 1 read, which shows less.
- **What a stage gives:** every form of the item it holds, every generation (`LineageAdmin.forms`):
  - **convert and transform:** each of the item's rows in the stage's sink: a record it made (`output`), or one
    that failed there, stored as it came (`failed-input`);
  - **split:** the item as landed (`landed`), when the whole item is asked for, then its rows of `split_records`;
  - each with what it is and no value: record ID, number, format, length, the set and stage version that made it,
    its lineage (generation and revision), cause, reprocess run, the record it corrects, its confidentiality and
    policy codes, its landing-prefix facility's digest (`facility`, `prefix-` and 16 hex digits, never the prefix;
    DS4P-TAGGING.md §5.2), and its item's digest.
  A stage's input is the stage before's output, so each form is given once, by the stage that made it.
- **The answer:** one sealed part a form, then the index: the forms, as listed, and the item's failures at the
  stage by number, state and code (no reason: `export` gives that, under `phi.export`). At most 1,000 forms a call;
  past it, ask for one record. Nothing is held: each part goes to the caller as it is sealed, so closing a case
  has no held result of DA6's to delete.
- **Tier 1** (`TierOneView`): the record itself, its structure as written, with only these shown:
  - **XML:** the attributes `code`, `codeSystem`, `codeSystemName`, `codeSystemVersion` and `unit`, and what tier 0
    shows (template IDs, HL7's structural attributes, OIDs under HL7's public arcs);
  - **JSON (FHIR):** the keys `system`, `code`, `version` and `unit`, `resourceType`, and the code-typed elements
    that decide a mapping (`status`, `intent`, `priority`, `use`, `type`, `mode`, `kind`, `gender`, `language`,
    `comparator`, `criticality`, `severity`); `true`, `false` and `null` as written;
  - a shown value must look like a code: at most 64 characters (a system 256) of letters, digits and the
    punctuation codes, URIs and UCUM units use, with no space but in a system's name;
  - every other value is written as its tier 0 form (§5.1), so a date keeps its precision and a number its
    digits' count, or, past 64 characters, as its length's bucket: names, identifiers' values, `displayName`,
    `display`, `text` and narrative among them. XML comments and processing instructions are left out;
  - delimited, X12, EDIFACT and HL7 v2 records have no rule yet: tier 1 withholds them, saying so, and tier 2
    shows them; so is a form that can't be read as its format, such as a landed item that isn't well-formed, the
    other forms still given (since §13.11);
  - a record with a restrictive security label (DS4P) is given, and marked so: the grant is what its label asks
    for (§5.1).
- **Tier 2:** each form as stored, base64.
- **A person's restriction** (the lockbox, LOCKBOX.md §6.4, since DESIGN.md (kg)): `lineage` and `replay` refuse an
  item if a restriction holds back the record asked for, or, asked for the whole item, any of its records, at any tier
  and under any debug grant: a debug grant is no override. Only an override grant on a ground the restriction's basis
  allows opens it (LOCKBOX.md §6.6, DESIGN.md (kh)): a grant to the operator over every restriction covering it.
- **Reads:** each form's read is recorded under the grant (`DebugGrants.Access.read`) before it is read, so a
  grant that ends between two forms stops the call, and the case's summary lists every read; each record is read
  through an audited reader (`reader.record_read`), and the call is `control.lineage` with the case, grant, tier,
  forms and bytes ([AUDIT-EVENTS.md](security/AUDIT-EVENTS.md) §6.1).
- **Limits:**
  - an item resubmitted under the case is a new item, so the case must list it to reach it: the links between
    the two are in each form's lineage, but a grant doesn't follow them (§6's "reached through its links" is
    reprocessing only, which keeps the item);
  - convert's and transform's rows are read where the stage stores them, so a record purged or past its
    retention is not there to give;
  - the tier 1 line is the vendor's for C-CDA and FHIR, not a de-identification: tier 1 is PHI, read under a
    grant, sealed and attested as tier 2 is (§9);
  - `shape` and `coverage` still refuse a restricted record or item at tier 0: `lineage` reads it under a grant,
    and `replay` gives what it read (DA7, §13.9).
- **Tests:** `TierOneViewTest` (4: a C-CDA fragment's and a FHIR Observation's codes shown and the rest masked,
  well-formed; a sentence or an overlong value in a code's place masked; text withheld, a malformed record refused
  naming no value), `ControlLineageTest` (2: refused before the grant, at a tier above it, for an item or a stage
  the case doesn't cover, without `phi.debug`, once revoked; tier 1 and tier 2 parts and their index; reads
  counted under the grant; audited, no value in any event); the guides' checks.

### 13.7 DA6 on the sandbox (2026-12-07)

`scripts/sandbox.sh debug-access-check` (SANDBOX.md, "Debug access"), with images built from the DA6 commit, over
the items of §13.5's run. The check puts up a control API for the pipeline's split and convert stages for its
length, reached through port-forwards, beside the transform stage's behind the gateway. It opens a second case
over two items: a failed one, and one holding a sample patient (from `find-items`). It names all three stages.

- **What each stage gave**, at tiers 1 and 2:
  - **split:** the landed document and its record (`landed`, `output`), as XML;
  - **convert:** its record (`output`), as FHIR JSON;
  - **transform:** the failed item's input as it came (`failed-input`) with its failure listed, and the other
    item's gold record (`output`).
- **Tier 1:** between 46% and 79% of each item's values were masked at each stage, and no sample's name or
  identifier was in any part, though the item holds the sample patient's.
- **Tier 2:** gave every form as stored, each of its stated length, the names and identifiers in it.
- **Read by record:** one record (`seq`) gave only that record's forms.
- **Refusals:**
  - before the grant, for an item the case doesn't cover, and above the grant's tier: `no-active-grant`;
  - the close, while the grant's reads were unattested: `409 attestation-owed`.
- **Case summaries:** each listed every form read, one read a form.
- **Audit:** `control.lineage` was in the transform stage's journal, with no sample's name or identifier.
- **Found: a case and an operator key are held at one stage, not across the pipeline.**
  - **Where they live:** `OperatorKeys` and `DebugCases` keep their tables beside the stage's audit journal, in
    the stage's own registry schema (`split_<pipeline>`, `convert_<pipeline>`, `transform_<pipeline>`), as each
    stage's journal is.
  - **What failed:** a case opened at the transform stage was unknown at split and convert (`404`), and so was
    the debugger's key (`403 sealing-key-not-yours`).
  - **What §13.4 got wrong:** it says a case spans the pipeline's stages and any stage's control API serves it.
    It doesn't, as built.
  - **How the check went on:** it registered the key and ran a case of each stage's own at split and convert, to
    read their forms. 4 checks failed, all of this cause: the case unknown at split and at convert, and, in §13.5's
    case, the refusals for an unnamed stage, which came back as the key's refusal instead of the case's.
  - **What's open:** where cases and keys should be kept. The user chose one schema the pipeline shares
    (2026-12-08): §13.8.
- **Not yet tried, then:** an item past 1,000 forms, a grant ending mid-call, and a restricted record (none in the
  samples). Tried on the sandbox 2026-12-08 (§13.16).

### 13.8 Cases and keys shared across a pipeline (2026-12-08)

DESIGN.md revision (hy), after §13.7's finding and the user's choice: one place per pipeline.

- **The setting:** `sdh.control.shared-schema` names the schema in the pipeline's database where every stage's
  control API keeps the principals' sealing keys (`OperatorKeys`) and the debug cases, grants, reads and roles
  (`DebugCases`). A key registered or a case opened at one stage is known at each; one case gives one summary, and
  separation of duties is checked across the pipeline. Unset, each control API keeps its own beside its audit
  journal, as before, and logs a warning as it starts; a case can't then span stages.
- **The layout:** `deploy/reference/postgres.sql` (through `postgres-layout.sql`) makes `control_<pipeline>` and
  its five tables, owned by the catalog role, and gives every stage's role `USAGE` and `SELECT`, `INSERT`,
  `UPDATE`: no `DELETE`, since a case, its grants and reads, and a key are kept, ended or revoked, for the audit;
  and no right to create there. A database laid out before is given it by `postgres-relayout.sql`
  (UPGRADES.md §3.8).
- **Starting without the right to create:** Postgres asks for the right to create in a schema before it looks
  whether a `CREATE TABLE IF NOT EXISTS`'s table is there, so a stage's role would be refused tables made for it.
  `SchemaChanges` now looks for the table first, as it does for schemas and indexes, and both stores make their
  tables through it.
- **Where it's set:** the reference `control-application.yml` (`control_${PIPELINE}`), the sandbox's and the AWS
  harness's control settings (`${CONTROL_SCHEMA}`, the token and mtls ones), and the Testcontainers harness.
  Each stage's audit journal stays its own: a stage's `control.*` events, a lineage read included, are in its
  journal.
- **Tests:** `SchemaChangesTest` (a table made only if missing; Postgres's refusal of a role that may not create,
  and the table found without it), `StageRolesIT` (each stage's role, without the right to create, opening the
  stores on `control_<p>`: a key registered at the landing node and a case opened at split found at every stage;
  `DELETE` and `CREATE TABLE` there refused; `postgres-relayout.sql` run twice changing nothing).
- **On the sandbox (2026-12-08):** `debug-access-check` passed all 81 checks.
  - **One case, three stages:** opened at the transform stage, the case was known at split and convert, and
    gave each stage's forms under one grant.
  - **Its summary:** listed all 17 forms read across the three stages.
  - **The unnamed-stage refusals:** in §13.5's case, they came back `no-active-grant`, as they should.
  - **Each stage's journal:** `control.lineage` was in each stage's own journal.
- **Found on the way:**
  - **The Testcontainers harness hadn't started since 2026-12-04:** it started convert before split, and since
    DESIGN.md revision (hm) convert waits for split's table before it's up. It now starts the workers in the
    pipeline's order. Its scenarios then passed but `erasure`: split adopts the pipeline's purge and fails each
    run with rows left. It fails the same on the commit before this change, so it isn't this change's; it's open.
  - **`gateway-up` didn't always fit:** it took the README's 1,536 MiB for the transform stage's two control pods,
    which with the gateway's pods fit in the transform pods' room only when the scheduler split them across the
    workers. It now gives them 1,024 MiB, as SANDBOX.md's memory table has them.

### 13.9 DA7, as built (2026-12-08)

DESIGN.md revision (ia). Run in the stage's control API pod, the user's choice (§8.2).

- **The operation:** `replay` (`POST /items/{itemId}/replay`, `phi.debug`), on the transform stage (a stage whose
  step maps: `RecordTransform.replays`), through the control API only. The body names the case and, if wanted, one
  record (`seq`), and, for a fix check, the unsigned set (`set`: its `.tar.gz`, base64, at most 8 MiB); the key to
  seal to is the caller's own.
- **The gate:** an active **tier 2** grant naming the caller in an open case that names the stage and covers the
  item or record (`DebugGrants.access`), as `lineage`'s; with an unsigned set, the grant must be a fix check's
  (`DebugGrants.access` with a phase). Otherwise `403 no-active-grant`, audited, with nothing read. Signed sets are
  still the only ones the stage runs: the unsigned set is used for this call and deleted after it.
- **The engine:** quickrun's, in the stage: the set loaded again as quickrun's report mode loads it (`WstlSet.load`
  with `Checks.Mode.REPORT`), in the same sandbox as the stage's (`SetSandbox`: no files outside the set, listed
  plugins only, no clock, no chance, no debug target). The stage's own set is loaded again from where the stage
  loaded it and must have the digest the stage runs, or the replay is refused (`409`): a set changed on disk since
  the stage started is not replayed as the stage's. Each record is read as `coverage` reads it, through an audited
  reader.
- **What each record gives,** one sealed part a record (`SetReplay`):
  - **`stage`:** the record mapped again as the stage maps it, fail-fast, by the same set loaded a second time: its
    outcome (`mapped`, `TRANSFORM_CHECK_FAILED` with the check's line and column, `TRANSFORM_FAILED` with the
    failure's class, `TRANSFORM_UNSUPPORTED`), so a fix is checked as it would run (§8.3, "the mode");
  - **`report`:** the record in report mode: `mapped`, or the failure's class and message if it still stopped, and
    every issue with its severity, place, text, line and column;
  - **`calls`:** each function the set declares and each native function called, in order, with its depth, package
    and name, file within the set and line (`ReplayTrace`, a runtime context wrapper; blocks and lambdas the
    transpiler makes are left out), all counted; kept, the first 1,000 and the 100 before each call that raises an
    issue (`check::warning`, `check::error`), that call marked `issue`, up to 20,000 so kept, each numbered `n` so a
    gap is calls left out (§13.18);
  - **`read`, `unread`:** each input value, with its path as read coverage writes it (§13.2), read or not
    (`ReadTracking`); each not read with its `use`: `tested`, `keyed` or `unread` (§13.13);
  - **`output`:** what the set made, every field; the stage's provenance isn't added.
  The last part is the index: the case, grant and phase, the set's name, version and digest, whether it is the
  stage's own, and the records replayed. At most 100 records a call; past it, ask for one.
- **Limits in the control API's pod:** one replay at a time in a pod (`409` while another runs); each mode of each
  record stopped after 60 seconds (the runtime's cancellation, checked at each call: outcome `stopped`); no record
  larger than `sdh.transform.max-bytes` (the read holds to it, as `coverage`'s). The pod loads the set twice for a
  replay, so it needs room for two copies of the set and one record's mapping: the transform kit's README says so
  (§13.10).
- **Audit and reads:** each record's read is recorded under the grant before it is read, and each record is a
  `reader.record_read`; the call is `control.replay` with the case, grant, phase, tier, `kind` (`own` or
  `unsigned`), `set_digest`, records and bytes ([AUDIT-EVENTS.md](security/AUDIT-EVENTS.md) §6.1). A set that
  won't load is refused `422 set-not-loaded` with the transpiler's complaint, which names the set, never a record.
- **Not built:** the replay for convert, which has no set to run again (§12, "other stages"); quickrun's own read
  coverage and digest (DA7a), which this didn't need: read tracking is the transformer's, and the harmonization
  repo's quickrun can't depend on it (since built in the transform image instead, §13.12).
- **Tests:** `SetReplayTest` (7: a mapped record's outcome, rules with file and line, values read and not, and
  output; a data check failing the stage while report mode maps and names the issue; an unsigned fix mapping the
  record the stage fails; an unsigned set that won't load; the stage's set changed on disk; one replay at a time;
  a record the set doesn't read), `ControlLineageTest` (2 more: refused under tier 1, for an item the case doesn't
  cover, and with an unsigned set under a diagnose grant; each record's trace and the index; reads counted;
  audited with the set's digest and no value; an unsigned set under a fix check's grant, one that won't load, and
  one that isn't base64).

### 13.10 DA7 on the sandbox (2026-12-08)

`scripts/sandbox.sh debug-access-check`, with images built from (ia), over the items of §13.5's run: 93 checks, all
passed on the fifth run. The check now ends with a DA7 section: a case over the failed item at the transform stage,
and the replay asked for in each way the gate allows or refuses.

- **Refused:** under a tier 1 grant, and with an unsigned set under a diagnose grant: `403 no-active-grant`.
- **With the stage's set** (tier 2 diagnose grant): one record replayed. The stage outcome was
  `TRANSFORM_CHECK_FAILED`, as the stage had failed it. The trace counted 317,285 calls, 6 issues, 900 values read
  and 1,425 never read.
- **With an unsigned set** (tier 2 fix-check grant, the diagnose grant revoked first: a person holds one grant a
  case at a time): the deployed set's archive, sent as the fix, replayed with its digest given back.
- **The case's summary:** listed the 2 replay reads. **Audit:** 4 `control.replay` events (2 refused, 2 made),
  none holding a sample's name or identifier.
- **Found on the way:**
  - **`SetClosing` didn't pass `replays` and `replay` on** (run 1: `409`, the stage giving no replay):
    `TransformAdmin`'s wrapper now passes each `RecordTransform` method on, and `TransformAdminTest` checks every
    one by reflection.
  - **The fix-check grant was refused `409 grant-pending`** (run 2) while the diagnose grant was active: the check
    revokes it first, as a debugger would end one phase before asking for the next.
  - **The control pod ran out of heap** (runs 3 and 4): with 1,024 MiB (a 512 MiB heap), the replay of the failed
    record stopped the JVM (`ExitOnOutOfMemoryError`), and in run 3, a coverage sum after an earlier run's
    replay thrashed in GC past the client's 600 s. Measured locally, a replay holds both of its sets (about 37 MiB
    each) and, while it maps a 0.5 MB record with every call and value traced, about 200 MiB of heap above what
    the pod holds without it; the replay's sets are freed when it closes. The release check loading the set at the
    same time added to it. `gateway-up` now gives the control pod the README's 1,536 MiB (a 768 MiB heap), and
    its mtls one 768 MiB, which runs no replay (SANDBOX.md, "Memory"); the transform kit's README says why the
    1,536 is needed.
  - **The replay's time limit** now runs on one daemon timer thread, cancelled when the record's mode ends, rather
    than one delayed task per mode left waiting out its 60 seconds.
- **Not yet tried, then:** a replay stopped at its time limit, two replays at once in a pod, more than one record,
  and a fix that changes the outcome (the samples' failed item fails for its data, not the set). Two at once was
  tried with DA8 (§13.11); the other three on 2026-12-08 (§13.14).

### 13.11 DA8, the harness scenario and the procedure (2026-12-08)

DESIGN.md revision (ib).

- **The scenario:** `debug` in the control harness (`DebugScenario`; CONTROL-API-DESIGN.md §14's list), on the
  split and convert stages, as a buyer's people would use debug access on a failed record. Its steps:
  1. A batch with an unconvertible document is pushed; the failed record's `shape` at convert is sealed, tier 0,
     holds no value of the record, and is refused to a viewer.
  2. A case over the item at split and convert is opened at convert and approved at split (a case is the
     pipeline's); its opener is refused as approver.
  3. A tier 1 grant: an approver is refused one, and the debugger approving their own is refused. The item's
     forms at each stage, masked, none holding the record's value.
  4. Refused: above the grant's tier, an item the case doesn't cover, and `replay` at split (`404
     not-on-this-stage`).
  5. A tier 2 grant: convert's forms as stored, each its stated length, the record's value in them, the failure in
     the index; `replay` at convert refused `409 replay-refused`, having no set; the debugger refused as verifier
     (`separate-verifier`); the close refused (`409`) while the grant's reads are unattested.
  6. A verifier's tier 1 grant, another person's: the forms at split.
  7. Each grant revoked and attested; the case closed, its summary listing the three grants and every form read;
     a viewer at split reads it closed; a read after the close refused.
  8. Each stage's journal holds its events (`control.lineage`, and the case's open or approval) and no value of
     the record; the harness's own checks: every call audited with its principal, each answer as the contract
     describes, the journal unchanged.

  The roles are three operators of the harness's: a debugger (who also holds `data.shape` and `debug.approve`, so
  the case's rules and not a missing permission refuse their approvals), a verifier and an approver. The
  Testcontainers target now maps `debug.request`, `debug.approve` and `phi.debug` (the sandbox's and AWS's harness
  settings had them).
- **The replay** is the transform stage's, which no harness pipeline has: the connectors repository doesn't run
  the transformer. `scripts/sandbox.sh debug-access-check` tries it (§13.10), and now also asks for two replays
  at once: one given, the other `409 replay-refused`.
- **The procedure:** [HIPAA-OPERATIONS.md](HIPAA-OPERATIONS.md) §9.1, a debug case step by step, from tier 0 to
  the close, with what each refusal means; §9's item 6 now says a holder of `debug.approve` closes the case (the
  verifier may be one), as §7.1 has it.
- **Found on the way:**
  - **A form that isn't well-formed failed the whole lineage** (`500`, at tier 1). The failed item's landed
    batch holds `&nbsp;`, an entity XML doesn't declare; Woodstox reads text lazily and reports such a fault
    unchecked (`WstxLazyException`), which `TierOneView` didn't catch. It now reads as the record not being
    well-formed, and `lineage` withholds that form at tier 1, saying tier 2 shows it, and gives the others. The
    sandbox's samples hold no such entity, so §13.7's run didn't meet it; a malformed item is what a debug case is
    often for.
  - **`replay` wasn't in the OpenAPI description** (DA7 missed it). It is now, and `ControlOpenApiTest` checks
    that every route the control API serves is described, with its method.
  - **The sdh-it VM's disk was full** (Postgres couldn't start): pruned, as on 2026-11-03.
- **Runs (2026-12-08):**
  - Testcontainers: all 13 scenarios pass, `debug` in 19 s;
  - sandbox, the harness pipeline (`scripts/harness.sh sandbox debug`, images built with this change): `debug`
    passes in 19 s;
  - sandbox, `debug-access-check`: all 94 checks pass, the two replays at once included;
  - AWS, 2026-12-08: `debug` passes in 25 s, with 11 other scenarios; `erasure` failed, then passed after a harness
    fix (below). The first try stopped at `harness-up`: under the `hipaa` profile the harness pipeline's landing
    node refused its push intake for checking no producer certificate's revocation (`push-revocation`), a check
    added after the last AWS harness run. Fixed in `deploy/aws/k8s/harness/apply.sh` with a check, not a waiver: the
    harness CA issues an empty revocation list each apply, and the landing node checks the producer's certificate
    against it, as the sandbox's control API in mtls mode does. `erasure`, run straight after `restore`, failed its
    first push with a TLS handshake error: the intake's port-forward had attached to the landing pod `restore` had
    just stopped. `AwsTarget.restartWorkers` now starts the intake's forward again on the new pod, as the control
    APIs' already were after a restore; a third session ran `restore` then `erasure` with it, and both pass (248 s,
    169 s). The three sessions took about 2 hours 30 minutes, about $1.25 before tax (AWS-POC.md §3).
- **Tests:** `TierOneViewTest` (an undeclared entity refused, naming no value), `ControlLineageTest` (1 more: a
  form that doesn't parse withheld at tier 1, the other given), `ControlOpenApiTest` (1).
- **Still not tried:** a replay stopped at its time limit, a replay of more than one record, and a fix that
  changes the outcome on the sandbox (`SetReplayTest` covers the last two's code).

### 13.12 DA7a, a synthetic copy's coverage (2026-12-08)

DESIGN.md revision (ic).

- **Where:** not in quickrun. Read tracking and the coverage report are the transformer's and the connectors', and
  the harmonization repo's quickrun can depend on neither. The transform image already has `set-digest` beside
  the stage, so the command is there: `set-coverage <set> <record.json>... [--against <report.json>]`
  (`SetCoverage`). It needs no settings, database, keys or grant, and runs on a workstation.
- **What it gives:** the set's digest line, as `set-digest` prints it, then the records' read coverage, worked out
  as the stage's `coverage` works it out: the stage and the command share `ReadCoverage.map`, the record under
  `ReadTracking` and the output written once. Records are numbered from 0 in the order given. The report's
  version is `set-coverage/<name>@<version>/<12 digits of the digest>/local`, the stage's without its build and
  settings.
- **The comparison:** with `--against` the item's report, as unsealed, the copy matches when the stage's version
  names the same set and digest, the records end the same way in order, every input path's values have the same uses
  (read, tested, keyed, unread; since §13.13), and the same pairs, resource types and repeated identifier systems
  are found. How many values a path holds may differ. A report that left entries out (`notKept`) is named as a
  difference: compare a smaller copy. Only paths, types and outcomes are printed. Exit 0 for a match, 3 for a
  difference, 1 for a set, record or report it can't read, 2 for a wrong usage.
- **The copy's form:** the record as the transform stage reads it, JSON. For a C-CDA document ccda-quickrun's `-o`
  writes it (`ccda-json/<name>.json`).
- **Tried by hand:** the published AliceNewman sample converted by ccda-quickrun matches, under the US Core set,
  the coverage of the JSON the convert stage stored for it, and the set's digest is the same from its folder and
  its `.tar.gz`; another sample against it differs by 1,298 paths, with no value printed.
- **Tests:** `SetCoverageTest` (4: the digest line and the stage's coverage but for the version; a faithful copy
  matches with no value shown; a missing, an extra and a differently read path, and another set, are named;
  refusals). transform-stage: 151 tests pass.
- **Not done, then:** the coverage of a record the stage refuses as one the set doesn't read
  (`TRANSFORM_UNSUPPORTED`): the command mapped whatever it was given. Done 2026-12-08 (DESIGN.md (if)): the stage's
  coverage report names each record's content type and mapping (`CoverageReport.stored`, filled by the record
  stages' `cover`; a name that isn't plain is written `other`, and the sums count records by mapping), so tier 0
  says why a record was refused; `set-coverage` takes each record as the item's report says it was stored, or
  `--mapping <name>`, or else the set's one mapping, and ends one the set doesn't read `TRANSFORM_UNSUPPORTED`, as
  the stage does; a copy stored otherwise than the stage's record is named as a difference
  (`SetCoverageTest.endsARecordTheSetDoesntReadAsTheStageDoes`, `CoverageReportTest`).

### 13.13 Read coverage: tested and keyed apart (2026-12-08)

DESIGN.md revision (id), §12's question on read coverage's limits.

- **What was wrong:** `ReadTracking` noted a value read whenever the mapping took its text, number or truth, or
  compared it. A condition takes a value to test it, so a field a set only tests (`if $x == "H" then …`) counted as
  read though its content went nowhere, the unsafe side for "dropped". A value only hashed (`unique`) counted as
  unread.
- **Now:** each value has one use, the first that applies: **read** (its content taken by anything but a test, or
  text made of it), **tested** (only compared, or tested for presence, truth or type), **keyed** (only its hash
  taken), **unread**. A test is told by who asks: an `equals` method, or the runtime's `isTruthy`, `isBoolean`,
  `isString`, `isNumber` and `isTruePrimitive`, found by walking the stack past the accessors (a wrapper passing a
  call on is skipped); asking for a kind the value isn't (a text's number) gives nothing, so it only tests it.
  `unread()` is now every value not read, and `use(path)` gives each one's use.
- **Where it shows:** the coverage report's `input` entries gain `tested` and `keyed` counts beside `read`
  (`CoverageReport.Use`); `read` counts only values read, and the span sums (DA3) sum it so. `set-coverage
  --against` compares each path's uses (`read`, `tested, unread` …); a report from before has neither count, so
  its values are read or unread. The replay's `unread` entries name their `use`. The WSTL set kit's coverage step
  passes a column only tested with a note, `coverage.field_tested`, counted as "only tested": it may be a code
  translated by conditions, which the reviewer checks (the kit guide's §9).
- **Over the US Core set** (`ReadTrackingTest`, 19 synthetic documents, 31,683 values): of 4,254 values outside the
  converter's positions not read, 1,184 are only tested, 14 only keyed and 3,056 untouched. The 1,184 counted as
  read before. Most are structure the set selects on: template roots (621), status and mood codes, list types, type
  codes. Some are worth the standards team's look: `telecom.use` (68), `addr.use` (23),
  `administrativeGenderCode.code` (19), `name.use`, `preferenceInd`, `negationInd`; likely translated by conditions,
  so not dropped, but now visible. Checked the same day: all six are translated by conditions; the look found a
  set-valued `use` (`"H PHYS"`) matched no code and lost it whole, and codes with no R4 equivalent (an address's
  `CONF`, a confidential address) were left out silently; both fixed in the US Core set, which now maps each code
  and warns of the ones it leaves out. Tracking still changes no output, and costs nothing measurable.
- **Tests:** `ReadTrackingTest` (a condition and a comparison either way round only test; `unique` keys; an id made
  with `strFmt` and `hash` reads), `ReadCoverageTest.countsValuesOnlyTestedOrKeyedApart`, `SetReplayTest`; the
  connectors' shape tests. transform-stage: 152 tests pass.
- **Left:** a function that tests a value's text (`matchesRegex`, `startsWith`) reads it; telling those apart needs
  the runtime to mark its tests, not done.

### 13.14 The replay's untried cases, on the sandbox (2026-12-08)

After the user's "We should do the untried cases": `debug-access-check` now pushes one item of two C-CDA documents
under a wrapper element, myra-jones-v7 (which fails the US Core set's CareTeam role check) then alice-newman
(which maps), waits until convert has stored both records, and replays it in a case of its own (ticket OPS-4),
with images built from (ie):

| Case | Asked | Result |
|---|---|---|
| More than one record | the whole item, under a tier 2 diagnose grant | 2 traces, seqs 0 and 1: `TRANSFORM_CHECK_FAILED` and `mapped`, as the stage ended them (17 s) |
| One record alone | `seq` 1 | 1 trace (16 s) |
| A fix that changes the outcome | the failed record, under a fix-check grant, with the deployed set changed to make the missing care team role a warning | `mapped`, the role's issue now a warning (19 s) |
| The time limit | the same record with a set ending in a loop of 9 × 10⁸ steps | `stopped` in both modes, 127 s for two modes of 60 s |
| After the limit | the deployed set again | `mapped` (22 s): the pod serves again |
| The case | closed | its summary lists the 6 replay reads |

Both changed sets are made by the check from the deployed archive and sent as unsigned fixes, as a fix check
sends one; the slow one was checked locally first to run past a minute on the mapped record (on the failed one,
fail-fast stops at the check before the loop). Two runs failed before this one, each for the check, not the
product: the item was pushed while split and convert were held for their control APIs, and the section used
tokens minted at the start, which last 5 minutes (each call now mints its own, as the audit section does). The same
run asked for tier 0x with no sign-off set at the stage: refused, `403 export-form-not-signed-off` (§13.15).
A rerun with the gateway brought up again passed all 105 checks, the audit journal holding each step's event;
its times were shorter on a warm pod (whole item 15 s, one record 9 s, the fix 8 s, the limit 123 s).

### 13.15 DA4, the tier 0x export form (2026-12-08)

Built after the user's "for DA4, we may create a draft form": the export form in the product, and draft agreements
for what it and the vendor's support rest on, kept apart from the runbooks.

- **In the product:** `shape` and `coverage`, for one failure or item and for a span, take `exportForm` (in a pod,
  `--export-form --sign-off <reference>`). The view is tier 0 as it is (§5.2's five points are tier 0's masks and
  sums), marked `"tier":"0x"` with `"signOff"`, the reference of the privacy official's sign-off (`ExportForm`,
  connectors' `shape` package). Through the control API the reference is the stage's own setting,
  `sdh.control.debug.export-sign-off` (`ControlSettings.Debug`), checked as a plain reference (a letter or digit,
  then letters, digits and `. _ : / -`, 64 at most) at start; a caller can't give one (`signOff` is no field of the
  routes), and with it unset the call is refused, `403 export-form-not-signed-off`, audited. The export's audit
  event gains `sdh.tier=0x` and `sdh.sign_off`. `find-items` has none: which items name a patient stays inside.
- **Kept apart:** the signed form is the buyer's, filed in its privacy records; the product holds only the
  reference. [agreements/](agreements/README.md) holds drafts for the vendor's counsel, not legal advice and not
  the delivery team's forms: the privacy official's sign-off (**0X**), a debugging-support schedule to the BAA
  (**DS**, clauses DS-1 to DS-16, for named engineers in a buyer's case and tier 0x exports, for a buyer-operated
  pipeline only), and a register the buyer keeps of which are in force, by reference, and where each is filed. The
  runbook (DATA-FAULT-RUNBOOK.md §2.1, §10.3, §12.3, §13) and SUPPORT-AND-DEBUG-ROLES.md §4 name the kind and clause
  a step needs and send the reader to the register; no signed paperwork sits beside them.
- **Tests:** `ExportFormTest` (2); `FailureCommandsTest.givesTheExportFormWithItsSignOff` (the form, its audit,
  `--export-form` and `--sign-off` only together, a name refused); `ControlSealedTest
  .stampsTheExportFormWithTheStagesSignOff` (the stage's reference stamped, tier 0 without `exportForm`, a caller's
  own `signOff` refused). `debug-access-check` on the sandbox asks for the export form where no sign-off is set.
- **Left:** the agreements are drafts until counsel decides V1a. On the sandbox the refusal was tried with no
  sign-off set (§13.14), and the stamped form with one (§13.16).

### 13.16 Lineage's untried cases, tier 0x signed off, and an unsupported record's coverage (2026-12-08)

After the user's go-ahead for the rest of the debugger's list. DESIGN.md revision (if).

`debug-access-check` now also pushes, before split and convert are held, a copy of myra-jones-v7 labelled
restricted (confidentiality `R`) and an item of 1,000 small C-CDA documents under a wrapper element, and waits
until convert has stored all three of its items; then, in a case of their own (ticket OPS-5) naming split and
convert:

| Case | Result |
|---|---|
| A restricted record at tier 0 | `coverage` at transform refused, `409 refused`; the audit event says why (`sdh.outcome=restricted`): the API answers a refusal with its class only |
| The same at tier 1, under a grant | lineage at convert gives its 1 form, marked `restricted`, no sample name or identifier |
| An item past 1,000 forms | lineage at split refused whole, `400` (the landed item and its 1,000 records are 1,001 forms); one record of it (`seq` 7) given |
| A grant revoked mid-call | lineage at convert of the 1,000 records, tier 2, the grant revoked when the first part arrived: the call stopped after 13 forms with no trailer, the next call refused (`403`), and the case's summary lists the 13 reads, as far as the call got |
| Tier 0x with a sign-off set | the transform stage's control API restarted with `sdh.control.debug.export-sign-off=SANDBOX-0X-1`: a failure's shape in its export form carries it, no item ID and no sample's name or identifier; the setting is unset after |

The fourth run passed all 122 checks (the item of 1,000's stop came 13 forms in, 1.1 s after the revoke). The three
before it failed on the check, not the stage: the first looked for the refusal's reason in the answer, which by
design holds only `refused` and the class, and now reads it from the audit journal; the next two picked their
sample failure from the newest 50 listed, by then all the first run's 1,000 small documents (lineage of that item
was refused at split as past 1,000 forms, and its tier 2 read at convert outlasted the 5-minute tokens), so the
sandbox now gives the check a failure of an item of at most two (`--failed`), and every role's token is minted at
each call.

The 1,000 small documents fail the US Core set at transform once the gateway is down, so each run of the check
adds up to 1,000 open failures to the sandbox: harmless for the demo, but they are among the shape sums' inputs
after it.

**An unsupported record's coverage** (§13.12's "not done"): the stage's coverage report names each record's
content type and mapping (`CoverageReport.stored`; a name that isn't plain is written `other`; the sums count
records by mapping), so tier 0 says why a record ended `TRANSFORM_UNSUPPORTED`; `set-coverage` takes each record
as the item's report says it was stored, or `--mapping`, or else the set's one mapping, and ends one the set
doesn't read as the stage does. Tests: `CoverageReportTest` (2), `SetCoverageTest.endsARecordTheSetDoesntReadAs
TheStageDoes`; transform-stage 153, connector-stage 254, connector-record-stage 30 pass.

### 13.17 A worked example: a date the set lost, found and fixed without a value (2026-12-10)

DESIGN.md revision (ig), after the user asked for real examples of the artefacts that find a fault in a WSTL set,
then "Yes, fix both".

**The item.** The public HL7 sample myra-jones-v7 (no PHI), with one producer fault put in: an allergy's onset,
`effectiveTime/low/@value`, written with a no-break space and a dash. Its care team member was given a
`functionCode`, so that the sample maps without its own error.

**What tier 0 showed, with no value:**

| Artefact | What it said |
|---|---|
| Failure | none: the item mapped without error, so nothing was kept. The fault would be reported from downstream ("this allergy has no onset") and the item found through the resource's Provenance (§4) |
| Shape | at `…/act/entryRelationship/observation/effectiveTime/low/@value`, 10 values: 7 of the form `99999999`, 2 `9999`, and 1 `9999⟨NBSP⟩-99`, flagged `NBSP` and `non-ascii` |
| Coverage | the path's 10 values all read; 3 `AllergyIntolerance`, and (with the output counts added here) 2 `onsetDateTime` |
| Set digest | the set and digest the stage ran |

**The cause, from those alone:** `common::ToDate` reads `YYYY`, `YYYYMM` and `YYYYMMDD…`. Anything else gave nil,
and each of the set's 48 date call sites then left the date out with no issue. A value in TS form that is no date
(`20241301`) was worse: `formatDateTime` failed on the nil parse, so the whole section was left out, an error in
report mode and the record failed in fail-fast.

**What the example showed of the comparison.** A copy with a well-formed onset, which doesn't reproduce the fault,
matched the item as well as the faithful copy did: `set-coverage` compared no counts, and a pair is found by equal
text, so a reformatted date has no pair at all. Such a loss shows only as a count at an output path, which the
report didn't hold.

**Fixed:**

- **The US Core set** (mapping): `common/date-checks.wstl` walks the document once over its time elements
  (`effectiveTime`, `time`, `birthTime`, `expectedUseTime`, `sdtc:birthTime`, `sdtc:deceasedTime`, and
  observation values of type `TS` or `IVL_TS`; their value, `low`, `high`, `center` and `comp`), skipping elements
  whose content model holds no time, and warns at the element, by line and column and never the value: `not a date
  in a form of HL7 TS the mapping reads (…); left out`, `not in HL7 TS form (…); only the date at its start used`,
  or `the time of day can't be read; the date alone used`. They are warnings, the set's rule for an optional value
  it can't use. `ToDate` gives nil for a date that doesn't exist instead of failing. New fixture `date-forms`: the
  synthetic copy's form and five others, and numeric intervals that must not warn. The Patient's own `birthTime`
  warning gives way to the walk's, and the document's `effectiveTime` is warned of only when partly lost, as one
  that can't be read is the Composition's error. Three documents' issue baselines change, all truly: the two Epic
  samples gain warnings for their de-identified times (minute 99), and patient-defects' `birthTime="unknown"` is
  warned of by the walk instead. No Bundle changed.
- **The coverage report** (connectors): an `output` section, each output path with how many values it holds,
  summed as the other entries are.
- **`set-coverage`** (transformer): for a copy of the item's size (the same paths, as many values at each) it
  compares counts too: each path's read, tested and keyed values, and each output path, pair, resource type and
  repeated identifier system. A match says `matches the stage's coverage, counts too`; a smaller copy, `… but not
  its counts`, with why.

**The example again:** the faithful copy (`1999⟨NBSP⟩-07`) matches, counts too; the well-formed one (`199907`)
differs by `output <Bundle>.entry[*].resource<AllergyIntolerance>.onsetDateTime: 2 at the stage, 3 in the copy`.
ccda-quickrun on the item: `warning at effectiveTime/low (line 955, column 41): not a date in a form of HL7 TS the
mapping reads (…); left out`.

**Cost:** the set's JMH benchmark on four documents, without and with the walk, alternating, twice each: time
+0% to +6% on three and −4% on the fourth, within the runs' own spread (up to 12% between two runs of one); memory
allocated +2% to +4.5% on three. A first walk that visited every element cost 12% to 18%.

**Not done:**

- **The transform stage keeps no warning.** It is fail-fast and keeps only failures, so a date left out is warned
  of in quickrun, the replay and the kit, but not in service, and the producer isn't told. KNOWN-GAPS.md §5;
  planned for the week of 2026-12-14, by rule ID.
- **The set's performance baseline was stale.** Without the walk the set maps 2.5 to 5.8 times slower than
  `performance.json` (2026-10-30) recorded. Looked into the same day: the set grew slower a step with each mapping
  and check added, not the JDK or runtime; the baseline was refreshed (the set's README, "Performance"), and the
  next AWS run measures the transform stage's cost per record with it (KNOWN-GAPS.md §5).
- **The shape gives an odd form's path, not its line;** the warning gives the line.

Tests: the set's 390 pass; connector-stage 255 (`CoverageReportTest.countsTheOutputsPaths`); transform-stage 154
(`SetCoverageTest.comparesCountsForACopyOfTheItemsSize`).

### 13.18 The replay's calls around each issue, and coverage with a signed set not yet deployed (2026-12-10)

DESIGN.md revision (ih), after the user asked to close the two limits DATA-FAULT-RUNBOOK.md §14.3 found, the same
week.

**The replay's calls.** It kept the first 10,000 calls. The US Core set makes 762,641 mapping the Myra Jones v7
sample, so the calls kept ended in the document's header and said nothing of the rules behind an issue in a
section. Now `ReplayTrace.Calls` keeps the first 1,000, and the 100 calls before each call that raises an issue,
that call included and marked `"issue": true`, up to 20,000 so kept; every call is counted and each kept one
numbered (`n`), so a gap is calls left out. A call is looked up (its name, file and line) only when kept. On the
sample with the planted onset (§13.17): 3,800 calls kept of 762,641, for 28 issues, and the date's warning came
with the rules that led to it: `common::CheckTimes`, `CheckTs` (`common/date-checks.wstl` line 69), `ToDateTime`,
`ToDate`, `Where`, `At`, then `check::warning`.

**Coverage with a signed set not yet deployed.** Coverage mapped only with the set in force, so before a fix was
deployed it was tried on a real record only by the replay, at tier 2. Now `coverage` of an item (not a span) takes
a set and its signature: `set` (the `.tar.gz`, base64) and `signature` (base64) in the body of
`POST /items/{itemId}/coverage`, or on the CLI after the key, the signature on one line and then the set. The set
must be signed by one of the stage's signers (`sdh.transform.wstl-signers`); a stage with none refuses it. An
unsigned set isn't taken at tier 0: a set could write a value into an output path's name, and coverage shows those
names; only a reviewed, signed set is trusted not to. The set is loaded in the same sandbox, one at a time in a pod,
and the item's records mapped by it as coverage maps them; the report's version names it, so `set-coverage
--against` and a reader can tell it from the stage's. Audited as `coverage` with `kind` `candidate`, `set_digest`
and `set_signer`. Refused `422 set-not-signed`, `422 set-not-loaded` or `409 candidate-refused` (no signers, or
another such set mapping in the pod).

- **Where:** `RecordTransform.candidate(set, signature)` and `CandidateSet`, `RecordStageAdmin.candidate` and
  `cover(..., candidate)`, `CoverageCommand` (connectors); the control route's input `SEAL_SIGNED_SET`; Attr
  `SET_SIGNER`. `MappingTransform.candidate` and `withSigners`, `TransformConfiguration.signers`,
  `SetSignature.signature(byte[])` (transformer).
- **Used by:** the verifier, between signing and deploying (DATA-FAULT-RUNBOOK.md §15): the fix on the real record,
  at tier 0, with no grant.
- **Tests:** `SetReplayTest.keepsTheCallsBeforeAnIssuePastTheFirst`; `CandidateSetTest` (3: a signed set covers in
  the stage's place, a stranger's signature and a set that won't load are refused and leave the pod's place free,
  no signers refuses); `CoverageCommandTest` (2: the signature split from the set).
- **Tried on the sandbox (2026-12-10):** `debug-access-check` passed all 130 checks, after two fixes the run found:
  the control API's step was built without the stage's signers (`TransformAdmin.cli()`), so it refused every set
  not yet deployed; and the sandbox signed its set afresh at each `images`, which its immutable ConfigMap refused
  (a signature that still verifies is now kept). The calls: 3,800 kept of 761,771 for myra-jones-v7, 28 issues, each
  with the 99 calls before it. The signed fix: both records mapped, the report naming the set; the three refusals
  and the audit event as expected. AWS is still owed. `debug-access-check` checks both: the calls kept around each issue
  past the first 1,000 on myra-jones-v7, and coverage of the two-document item with the care team fix signed by
  the sandbox's set signer (SANDBOX.md: the sandbox signs its set, and the stage and its control API check it),
  refused for a stranger's signature, a signature with no set and a set over a span, and audited with digest and
  signer. The harness's pipelines have no transform stage, so the harness's `debug` scenario can't try either;
  on AWS, the same check against the load pipeline's transform stage, in the next AWS session.

### 13.19 The producer's failure report on the sandbox, and resends in the harness (2026-12-13)

Part 4f of STAGES.md §15.9. **The sandbox** (`debug-access-check`, `--producer-key`): the sandbox now pins a
producer's key at each pipeline's transform stage (`sdh.results.recipient`, results off; `<pipeline>-producer.pem`
in the state directory, unencrypted, standing for a key only the producer holds). The check declines the failure
it started from for the producer, makes the report through the gateway, opens it with the producer's key and checks
it is signed, lists the failure with every issue from the set in report mode, each with a rule and a line, the
failing rule and its place; that the answer in the clear names no document; that a viewer is refused; then reopens
the failure as it was, and finds `control.producer_report` in the audit (`admin.producer_report` from the command
line). **The harness** (`failures` scenario): a whole item resent now supersedes the split stage's declined failure
(it was left declined before part 4b); and a document failing at the convert stage, declined for the producer, is
listed as waiting, then listed in the producer's report where the target pins a producer's key (Testcontainers; not
yet the sandbox's or AWS's harness pipelines), and its
corrected copy pushed alone with `Replaces: <item>:<seq>` supersedes it and takes it off the waiting list. The guide
for buyers and producers is UPSTREAM-CORRECTIONS.md (D23). **The harness's `failures` scenario passes on
Testcontainers (2026-12-13)**, after fixing the two faults its first runs found: the split stage's fast path never
superseded by a clean resend, and the stage messages dropped a pushed or marked document's link (STAGES.md §15.9).
**Tried on the sandbox (2026-12-13):** `debug-access-check` passed all its checks, and the sandbox harness all its
scenarios, after fixes the runs found: the replay marked no call of the rule-ID checks (`check::ruleWarning`,
`check::ruleError`) as raising an issue, so a failed record kept its first 1,000 calls only (`ReplayTrace`); the
check's own fix, report span and audit name were out of date (a report through the control API is audited
`control.producer_report`); and two second control API pods didn't fit beside the sandbox's others (DESIGN.md (iw)).
The report: one document, 28 issues from report mode, each with a rule and a line, failing at `CARETEAM-2`, line
2777, column 37, opened with the producer's key. AWS is still owed.
