# Enforced DS4P tagging: labels a feed or facility must carry

Status: **Choices T1–T8 decided by the user 2026-12-21, as recommended (§4), with the SLS's place (§5.3). DS1 built
2026-12-21** (the setting, the pinned list, the start checks and the label ledger: DESIGN.md (jw)). **DS2 built
2026-12-21** (the floor at transform, `policy` on the row, the empty `LabelSource` step: DESIGN.md (jx)). **DS3 built
2026-12-21:** facilities told from the content (DESIGN.md (jy)). **DS4 built 2026-12-21:** every stage labels its
rows, landing-prefix facilities matched at split and carried by digest, the tier-0 views refusing by row labels, the
mismatch warning (DESIGN.md (jz)). **DS5 built 2026-12-21:** a CSV kit set's own label columns (DESIGN.md (ka)). **DS6
built 2026-12-21:** the buyer docs and the sandbox run, `labels-check`, passed on a C-CDA push pipeline and a CSV
bucket pipeline (DESIGN.md (kc)). Next, the lockbox (DESIGN.md (jv)). Written after the user's "Write the design doc",
as item 9 of SOAK-TESTS.md §4 phase 2, after the access log (AL1–AL6) and before the lockbox (LOCKBOX.md, LB1–LB8),
which needs its labels. **Operating it:** [PRIVACY-RUNBOOK.md](PRIVACY-RUNBOOK.md).

**This is an engineering design, not legal advice:** counsel decides the questions in §7. Which feeds are Part 2
programs or specialty sources is the buyer's to declare; the product carries what it is told and checks it was
told.

## Contents

1. [Why](#1-why)
2. [What the rules and guides ask](#2-what-the-rules-and-guides-ask)
3. [Where the pipeline stands](#3-where-the-pipeline-stands)
4. [Choices, decided](#4-choices-decided)
5. [The design, as recommended](#5-the-design-as-recommended)
6. [What is not the product's](#6-what-is-not-the-products)
7. [Questions for counsel](#7-questions-for-counsel)
8. [Order of building and tests](#8-order-of-building-and-tests)
9. [Sources](#9-sources)

## 1. Why

Labels come only from the sender's own markings today (HIPAA.md P9; DESIGN.md (fe), (ff)): a C-CDA document's,
section's and entry's DS4P codes. A Part 2 program's feed, or a specialty source's (behavioural health, HIV,
sexual health), whose documents aren't segmented reaches gold labelled only by its confidentiality code, if that.
Its records can then go out as ordinary records (KNOWN-GAPS.md §5; HIPAA.md §8.1 item 10). Every other format
carries no labels at all, so a restricted record from a CSV or X12 feed isn't recognised anywhere: not by gold's
readers, and not by the tier-0 debug views that refuse restricted records (DEBUG-ACCESS.md).

The lockbox depends on it (LOCKBOX.md):

- **L9:** a record labelled Part 2 goes only to readers a permitting `Consent` names. Without a label it can't be
  told apart.
- **§6.3:** a block set in the source arrives as a label on the record, not as a Consent.
- **§6.8:** the check `restrictions-part2` refuses an intake declared Part 2 with no Part 2 label configured. This
  design is where that declaration and its labels live.

## 2. What the rules and guides ask

| Source | What it asks | What it means here |
|---|---|---|
| 42 CFR 2.32 (2024 rule) | Each disclosure made with consent carries a notice that the record is protected and may not be redisclosed; the 2024 preamble accepts a computable label as the way to carry it | A Part 2 record carries the policy `42CFRPart2` and the refrain `NORDSCLCD` (LOCKBOX.md §6.5), however it arrived |
| 45 CFR 164.514(d) | Minimum necessary for uses and disclosures | A reader can filter by label before opening a record |
| HL7 FHIR DS4P 1.0.0 (STU 1) | The sender labels what it sends: confidentiality on the resource and the Bundle (high-water mark), sensitivity, purpose, obligations and refrains on the resource; sensitivity codes kept out of a Bundle's labels, since they say what it holds | Sensitivity stays on resources, inside the sealed record (as (fe) decided) |
| HL7 CDA DS4P R1 | Document, section and entry labels | Built in (ff) for C-CDA |
| ONC 45 CFR 170.315(b)(7), (b)(8), **removed from 2026-12-28** (HTI-5 final rule, 91 FR 67916) | Until then, an EHR may be certified to send and receive DS4P-labelled documents, at document level. It was voluntary, and few were. The rule cites that low uptake and difficulty in use, looks to FHIR-based labelling, and doesn't stop systems that label from going on | Even fewer sources can be counted on to label, and certification is no sign that one does: the feed's labels are the floor |
| PHIPA ss. 37–38, 50 (lockbox), OLIS's block | A block set at the source travels with the record | A source's own block marking is carried as a label (HL7 v2 is future work: HL7V2-FUTURE-WORK.md) |
| GDPR Art. 9 | Special categories need a condition for processing; no marking is required | Nothing here is required by the GDPR; the labels serve the buyer's own rules |

## 3. Where the pipeline stands

**What it has:**

- **C-CDA labels at three levels** (DESIGN.md (fe), (ff)). The mapping (`mapping`, us-core-6.1,
  `secondary/security.wstl`) puts confidentiality, obligations, refrains and purposes of use in `meta.security` on
  each resource. The Bundle and the Composition take the high-water confidentiality. A lower level may label down
  from the one above.
- **`confidentiality` in plain on the gold row** (`RecordsTable` field 33), the high-water code
  (`RecordTransform.Result.Made.confidentiality`, set by `MappingTransform.confidentiality`), so a reader filters
  before decrypting. Handling codes are on resources only, never on the Bundle or the row.
- **Restricted records refused** in the tier-0 views (`shape`, `coverage`), as `outcome` `restricted`.
- **Each record's origin** at every stage: intake, format and landing time (ACCESS-LOG.md §5.3).

**What it lacks:**

- A way to say "every record from this feed or facility is Part 2" (or `R`, or `HIV`).
- Labels for formats with no markings of their own: CSV, X12, EDIFACT, Parquet, the preview formats.
- Any check that a declared Part 2 or specialty intake is labelled.

## 4. Choices, decided

**Decided 2026-12-21:** the user accepted the recommendation for every choice (the "Recommended" column), with
"Accept all recommendation for this design phase". Counsel's questions (§7) don't block building; their answers
may change T1 (question 2) or T5 (question 5).

| # | Choice | Recommended | Alternatives |
|---|---|---|---|
| T1 | **What sits in plain on the gold row** | **`confidentiality` as now, plus a new `policy` column** holding privacy-law and policy codes (`42CFRPart2`; a source block's code, §5.4). Readers and the lockbox filter Part 2 records before decrypting. **Sensitivity codes and handling codes stay inside the sealed record**, as (fe) and (ff) decided: a plain `HIV` says what the record holds. The row names no patient, so `policy` says only that some record is Part 2, not whose (counsel, §7 Q2). **Amended 2026-12-22** (DESIGN.md (ke), LOCKBOX.md §6.3): the three refrains that block a record at its source, `NOAUTH`, `NODSCLCD` and `NODSCLCDS`, are kept in plain in `policy` too, and only those of the handling codes, so a reader holds a blocked record back before decrypting it; they say how a record is to be handled, not what it holds | Every label in plain (sensitivity names the condition); nothing new in plain (the lockbox would decrypt every record to find Part 2 ones) |
| T2 | **How configured labels combine with the sender's** | **A floor.** Confidentiality is the more restrictive of the sender's and the configured, resource by resource, so (ff)'s labelling down stops at the floor. Sensitivity, policy, obligations and refrains are added to the sender's, never removed. The Bundle's and the row's confidentiality is the high-water mark after the floor | The configured labels replace the sender's (loses the sender's finer marking); the sender's win (a feed declared Part 2 could come out unlabelled) |
| T3 | **How a facility is told** | **From the content by default, from where the record landed as an option.** Each set says where its facility is: the US Core set, the identifier of the Composition's custodian organisation, else its author's; a CSV kit set, a named column. An intake whose sources land in their own folders may instead name facilities by landing object-key prefix. A record whose facility can't be told gets the intake's labels | Landing path only (most feeds put every facility in one folder); content only (misses folder-per-facility feeds); per-intake only (a regional feed mixes a Part 2 program with others) |
| T4 | **Where it is enforced** | **In the transform stage, after the mapping and outside it,** so no set, custom kit sets included, can skip or change it. **The intake's labels are also known at split and convert**, from the intake alone, so a declared intake's records are restricted in every stage's tier-0 views before transform has run. Facility labels need the mapped content, so they apply at transform only | In the WSTL sets (each set would have to do it, and a kit set could leave it out); at split (facility and resources aren't known there); **a sidecar container beside each stage pod (rejected, §5.10)** |
| T5 | **Changing an intake's labels** | **Forward only.** A change applies to records transformed after it; **gold is never rewritten**. Raising labels: records already in gold are covered at once by a lockbox restriction scoped to that source (LOCKBOX.md L3), and can be re-labelled as new generations with the existing reprocess, opt-in. Lowering or removing: audited as a warning with a reason, and refused under `hipaa` for an intake declared Part 2 | Re-label gold in place (supplants stored data); refuse every change (a mistaken label could never be corrected) |
| T6 | **Which codes** | **HL7 v3 codes only, as P9 uses:** confidentiality from v3 Confidentiality (`U` to `V`); sensitivity from v3 ActCode's information-sensitivity policies (e.g. `ETH`, `HIV`, `PSY`, `SDV`, `SEX`, `STD`, `BH`); policy from its privacy-law and policy codes (`42CFRPart2`); obligations and refrains from its security-policy codes (`NORDSCLCD`, `NORDSCLCDS`, `DELAU`). The list is pinned to one HL7 Terminology release, `hl7.terminology.r4#5.0.0` (US Core 6.1.0's; DS1), and checked at start. A code outside it refuses start (the message names the setting, never the code, per the no-values rule) | Any code (a typo would pass unseen); a buyer-extensible list (later, if asked) |
| T7 | **The declaration and its checks** | **Each intake declares `part2`, `specialty` or `none` (the default).** Under the `hipaa` profile, start is refused for `part2` without `42CFRPart2`, `NORDSCLCD` and at least `R` (`labels-part2`, which is LOCKBOX.md's `restrictions-part2`); `specialty` without a sensitivity code and at least `R` (`labels-specialty`); and an unknown code (`labels-codes`). Waivable by reason, as other checks | No declaration, labels only (nothing can tell a Part 2 intake left unlabelled); checks without the profile (`none` means no checks, design §7.6) |
| T8 | **A format's own markings** | **Read where the format has them:** C-CDA as built; a CSV kit set may map a column to confidentiality, sensitivity or policy, validated against T6's list, under the floor (T2). Formats with none (X12, EDIFACT, Parquet) take the intake's and facility's labels only. FHIR input keeps its `meta.security` once a FHIR set exists (none ships: DEPLOYMENT.md "Formats"). HL7 v2's blocks come with HL7 v2 | Feed labels only, for every format (throws away a CSV source's own row-level markings) |

The recommendations change one thing from what was said in the chat on 2026-12-21: there, handling codes were to
be in plain on the row too. They stay inside the record, as (ff) decided, since the lockbox needs only the policy
to filter.

## 5. The design, as recommended

### 5.1 The setting

One setting for the pipeline, read by split, convert and transform (`sdh.labels`), so every stage knows an
intake's declaration:

```yaml
sdh:
  labels:
    intakes:
      clinic-sud:                     # an intake's name, as landing names it
        declared: part2               # part2 | specialty | none (the default)
        confidentiality: R
        sensitivity: [ETH]
        policy: [42CFRPart2]
        handling: [NORDSCLCD]
        reason: "Programme X is a Part 2 program (privacy officer, 2027-01-04)"
      regional-feed:
        declared: none
        facilities:                   # T3: told from the content, or by landing prefix
          - organization: { system: "urn:oid:2.16.840.1.113883.19.5", value: "BH-01" }
            declared: specialty
            confidentiality: R
            sensitivity: [BH]
          - prefix: "inbound/hiv-clinic/"
            declared: specialty
            confidentiality: R
            sensitivity: [HIV]
```

- **The reason is required** for every intake or facility with labels. It is audited, never shown on a record.
- **A facility's labels add to its intake's**, by T2's rule.
- **The stages record the labels and their digest** in `sdh_labels_seen` (DS1: the label ledger, beside the
  settings ledger's `sdh_settings_seen`), so each start is compared with the last (§5.7). Transform warns
  (`labels-mismatch`) when split's or convert's digest differs from its own, since a declared intake could then be
  treated as ordinary before transform: DS4, with the rest of every stage's part.

### 5.2 Telling the facility

Each set's manifest names where its facility is (T3):

- **The US Core set:** the identifier of the Organization the Composition's `custodian` references, else its
  author's organisation.
- **A CSV kit set:** a column named in the manifest (WSTL-SET-KIT.md gains the field).
- **A set with no field:** no facility from the content.

The transform stage reads the field from the mapped output, not the source, so it works for any format a set
maps. Matching is on system and value exactly. A landing prefix is matched against the item's object key, known
at every stage from its origin. When both match, both apply.

**As built (DS3, DESIGN.md (jy)):**

- **The manifest field** is `facility`, naming a rule (`FacilityRule` in connector-core): `custodian`, the
  Organization the Composition's `custodian` references, else, when it has no identifier, the organizations of
  the Composition's authors (an Organization, a PractitionerRole's `organization` or a Device's `owner`); or
  `managing-organization`, the Organization each Patient's `managingOrganization` references, for a set with no
  Composition. The US Core set names `custodian` (mapping's `mapping.set.facility`); the kit checks the field as
  the stage does. References are resolved within the output: by an entry's `fullUrl`, by `<type>/<id>`, or a
  contained resource's `#<id>`.
- **A CSV kit set** maps its facility column to the Patient's managing organization and names
  `managing-organization`, rather than the stage reading a column itself: the value then has its system, the
  column counts as read in coverage, and the stage stays format-blind (WSTL-SET-KIT.md §6). The template maps none.
- **A record from a facility** gets the facility's labels added to the intake's (T2), on every resource as the
  floor's; a record from two (two identifiers of its custodian) gets both. A record from no configured facility,
  or whose output names none, gets the intake's labels only, and a failed record's row the intake's, since it
  has no output to tell the facility by.
- **A set that can't tell them:** an intake with facilities told by organization, under a set whose manifest
  names no rule, refuses start (the stage and the admin commands alike), naming the setting and no identifier.
- **The version:** each facility's key and codes join the floor's digest; an intake without facilities keeps
  DS2's digest.

**Landing prefixes, as built (DS4, DESIGN.md (jz)):** the design assumed an item's object key is known at every
stage. It isn't: landing keeps only its keyed hash and its name encrypted (STAGES.md §5.3.2: keys often hold names
or MRNs), and the producer's reference reaches a record stage only with the item's end, which can come after its
records. So:

- **Matched at split.** Split already decrypts the item's original name to send it on with the item's end; it
  matches the intake's prefixes against that name. Landing is unchanged.
- **Only for files and objects** (DESIGN.md (kb)). The name is a path only for a file from a directory or share
  and an object from a bucket, whose folders the store's access control can give to one writer each. A push's
  name is its correlation ID, whatever its producer sends, so a producer could put its records under a facility's
  labels or keep them out; a message batch or a table's data file has none. Split matches no prefix for those: the
  item gets the intake's labels alone, and split warns once a kind (`labels.prefix_not_applied`, naming the kind).
  A facility within a pushed feed is told by organization instead, or given an intake of its own. **The buyer's
  part:** a prefix tells a facility only as well as the store keeps other writers out of its folder, so each
  facility's credentials must write to its folder alone.
- **Carried by digest, not by prefix.** Every record message (`record.split`, `record.stored`,
  `record.transformed`) and every row of the records table (`facility`, field 39) names the facility as `prefix-`
  and 16 hex digits of the SHA-256 of `prefix <prefix>`. A prefix such as `inbound/hiv-clinic/` on every row would
  say what the sealed content is about; the digest says only that the record came from a configured facility.
  Convert and transform find the facility's labels by the digest in their own copy of the setting. A reprocessed
  record keeps its facility from its row.
- **No overlap.** Prefixes of one intake one of which starts another are malformed (`labels-codes`, naming the
  intake's `facilities`), so an item matches at most one.
- **A digest the stage doesn't know** (the setting changed between stages, or a prefix was renamed while records
  were in flight) gets the intake's labels alone and is warned of once (`labels.facility_unknown`, the digest
  only). Removing or lowering a `part2` facility is refused at start (`labels-lowering`), so a Part 2 record can't
  lose its labels this way unnoticed.
- **Both kinds apply.** A record from a prefix facility whose output also names an organization facility gets both
  facilities' labels.

### 5.3 Applying the floor (transform)

After the mapping and before the record is stored (`MappingTransform`, through a new `SecurityLabels` in
connector-core so the floor's rules live once):

1. Find the intake's labels and the facility's (§5.2). None: nothing changes.
2. On every resource in the output Bundle:
   - raise `meta.security`'s confidentiality to the floor, or add it where there is none;
   - add the sensitivity, policy, obligation and refrain codes not already there.
3. Set the Bundle's and the Composition's confidentiality to the high-water mark of the resources. Sensitivity
   codes never go on the Bundle (DS4P FHIR guide).
4. Give the row its `confidentiality` (the high-water mark) and `policy` (the union of every resource's policy
   codes) (T1).

Codes added are carried with their system and with no display, so the row and the record hold only codes. A
record the floor changed counts in `sdh.labels.applied` by intake.

A failed record has no resources to label. Its row still gets the intake's `policy` and confidentiality, so a
failed Part 2 record is as restricted as a stored one.

**As built (DS2, DESIGN.md (jx)):**

- **Which intake:** a pipeline is one intake (DEPLOYMENT.md), so a stage applies the labels of its own: the one
  `sdh.landing.intake` names, else `sdh.telemetry.pipeline`, which the reference deployment makes the same. A
  transform stage with labels configured that can name neither refuses start (`labels-codes`, §5.6), since its
  records would otherwise go unlabelled.
- **Every row, made or failed:** the record-stage library adds the intake's confidentiality and policy codes to
  every row by T2's rule (`RecordTransform.rowLabels`), so a record stored as it came, failed or with nothing to
  apply, is as restricted as one the set made, whatever the set did.
- **An output the floor can't label** (not a FHIR resource or Bundle, or `meta.security` not a list) fails
  `TRANSFORM_LABELS_FAILED` and is kept as it came, its row labelled as above; so does one a label source can't
  answer for, or gives a code outside the pinned list.
- **The version:** a floor with labels joins the stage's settings digest (and the Provenance's), so outputs made
  under it carry a version of their own; a stage without one keeps its version and its outputs byte for byte.
- **The Provenance resource** the stage adds after the floor (TRANSFORM-PROVENANCE.md) carries the record's
  confidentiality, as before, and none of the floor's other codes: it describes the transformation, not the
  patient. Its agents, the operator's Organization and the transformer's Device, carry no labels (seen on the
  sandbox, DS6: a reader filtering by resource labels should key on the Bundle or the gold row).
- **The row's `policy`** holds the codes sorted and separated by commas. Without a floor, it holds the policy codes
  the set itself labelled the output with, if any.

**Where a security labelling service goes (user, 2026-12-21):** an SLS, which infers sensitivity from clinical
codes, follows right after semantic standardization. In this pipeline that is the transform stage's mapping, where
a source's codes become US Core's through the set's ConceptMaps: value sets match standard codes, not each source's
local ones. So its place is fixed now, though it isn't built (§6):

```
mapping (semantic standardization) → SLS (inferred labels) → floor (declared labels, §5.3) → sealed write
```

- **Before the floor,** so the floor stays the minimum whatever the SLS says, and the row's `confidentiality` and
  `policy` include what it inferred. Its labels combine by T2's rule, as the sender's do: added, confidentiality
  raised, nothing the sender or the configuration set ever removed or lowered.
- **Upstream of every reader of labels:** gold's row, `QueueReader`, the lockbox (L9, §6.3), the tier-0 views and
  the access log all see its labels without knowing it exists.
- **Failing closed:** a record the SLS can't answer for fails with its batch, and is kept in the fail store as
  any failed record is, so nothing reaches gold labelled only by what the SLS would have missed.
- **An extension point now, no implementation:** DS2 gives `SecurityLabels` a `LabelSource` step between the mapping
  and the floor, empty by default and tested with a stub, so an SLS lands later without moving the floor or the
  commit. Whether it runs in-process or as a service the stage calls is decided then (§5.10).

### 5.4 Recognised at every stage

At split and convert, a record from an intake declared `part2` or `specialty` (by intake or landing prefix) is
restricted in the tier-0 views as gold's labelled records are, before it is mapped. Its split and convert rows
gain the same plain `policy` column, from the intake's labels alone. The debug-access views' `restricted` outcome
then covers every stage.

**As built (DS4, DESIGN.md (jz)):**

- **Every row labelled.** Split, convert and transform each write `confidentiality` and `policy` on every row,
  made or failed, from the intake's labels and its record's prefix facility's, at least; transform adds the
  floor's on the content (§5.3). A row's labels never fall below its intake's at any stage.
- **Restricted by the row.** A row is restricted when its confidentiality is `R` or `V` or it has any policy code
  (`CommittedRecords.Row.restricted()`). `shape` refuses such a failed record without reading it (outcome
  `restricted`), and over a span leaves it out unread, counted in `refused_count`; `coverage` treats an item with
  such an input row as restricted. The content checks (a label inside the record) stay as they were, for records
  that carry their own.
- **Mismatch warned.** Each stage sends its setting's digest on every record message (`labelsDigest`). A stage
  receiving a digest other than its own warns once per digest (`labels.mismatch`, both digests, no value): the
  stages disagree, so a declared intake may have been treated as ordinary before it. A stage without the setting
  sends the empty setting's digest, so a stage with labels after one without warns too.

### 5.5 The gold row

`policy` is a new optional column of the records table (field 38, after `issue_count`), added to existing tables at
start, as `confidentiality` (field 33) was. Rows
from before have none. A reader filters on it before decrypting. The `record.transformed` message is unchanged:
readers open records through `QueueReader`, which the lockbox (LB) extends to check `policy` before opening.

### 5.6 Checks at start

| Check | Where | Fails when |
|---|---|---|
| `labels-codes` | split, convert, transform | a configured code isn't in the pinned list (T6), a setting under `sdh.labels.` isn't one the stages know, a reason is longer than a line of 200 characters, or a facility has neither `organization` nor `prefix`, or both |
| `labels-part2` | transform | an intake or facility declared `part2` lacks `42CFRPart2`, `NORDSCLCD` (or `NORDSCLCDS`) or confidentiality of at least `R` |
| `labels-specialty` | transform | one declared `specialty` lacks a sensitivity code or confidentiality of at least `R` |
| `labels-reason` | transform | an intake or facility with labels has no reason |
| `labels-lowering` | split, convert, transform | an intake or facility declared `part2` at the last start is lowered or removed (T5); found against the label ledger as the stage starts |

Under the `hipaa` profile, with waivers by reason as for other checks. `labels-codes` is checked under every
profile, and can't be waived: a mistyped code is never right. `labels-lowering` is T5's refusal; a mistaken
declaration is corrected by waiving it with the reason (DS1).

### 5.7 Audit events

- **`labels.configured`** at each stage's start: the setting's digest, and for each intake its declaration and
  codes (codes aren't PHI). No reason text.
- **`labels.changed`** when the digest differs from the last one seen: which intakes changed, raised or lowered.
  A lowering is a warning, with the reason (T5).
- **`labels.lowering_refused`** when T5 refuses a lowering under `hipaa`.
- **No event per record:** `record.transformed` already names the record, and its row holds the labels.

The access log (ACCESS-LOG.md) is unchanged. Its rows' `categories` keep coming from the categories map, not from
sensitivity codes, unless counsel asks otherwise (§7 Q4).

### 5.8 Records already in gold

The floor applies to records transformed after the setting. For records already in gold (T5):

- **Covered at once, for a whole intake or a prefix facility declared `part2`:** the lockbox's reader applies the
  current declaration at the read, from the pipeline's intake and the row's `facility` (LOCKBOX.md §6.4a, as aligned
  2026-12-22; a register restriction always names a person, so it can't do this). **Not for an organization
  facility,** which isn't on the row: reprocess (below). Until the lockbox is built, the interim in HIPAA.md §4.5 (a
  pipeline of its own, its gold restricted) stays the advice.
- **Re-labelled, if the buyer wants:** the existing reprocess makes a new generation of each item with the labels.
  The old generation is kept, as reprocess always keeps it.

### 5.9 Telemetry

- `sdh.labels.applied{intake}`: records the floor changed.
- `sdh.labels.restricted{stage}`: records a tier-0 view refused or left out because their rows' labels restrict
  them, beside the existing `restricted` outcome. **Built (DS4).**

Dashboards and alert rules wait for phase 3 (SOAK-TESTS.md §4).

### 5.10 In the stage's own process, not a sidecar

**Decision (proposed with T4):** the floor runs inside the stage processes. At transform, `MappingTransform` calls
`SecurityLabels` (connector-core) between the mapping and the sealed write. At split and convert, the stages read
`sdh.labels` themselves. The Kubernetes deployment gains no container, service or volume: only the setting in each
stage's configuration. The user asked on 2026-12-21 whether a sidecar would enact it; this records why not.

**What was considered:** a container beside each stage pod (or a node-level agent) that applies the labels, either
on the record between the mapping and the write, or on what the stage emits.

**Why it is rejected for this problem:**

1. **Where the labels must go in.** They are added to the mapped Bundle before it is sealed under the sink KEK and to
   the row in the same batch. Between those points the record is plaintext inside the JVM. A sidecar would need it
   handed out of the process (localhost socket or shared volume) and back: a new place PHI crosses, inside the pod but
   outside the process, with its own transport, keys and failure modes to secure and audit (45 CFR 164.312(e);
   [security/DATA-FLOWS.md](security/DATA-FLOWS.md) would gain a flow). After the write, the record is sealed and a
   sidecar can't read it without the sink KEK, which would then live in two containers.
2. **One commit, nothing unlabelled.** The record, its `confidentiality` and its `policy` are written in one
   batch commit, so a record is stored labelled or fails with its batch. A second process means a two-step
   protocol: what happens when the sidecar is down, slow, restarted or behind. Every answer either stops the stage
   (the same outcome as in-process, with more parts) or lets a record through unlabelled, which T4 exists to
   prevent (no-lost-data and fail-closed rules: the lockbox's L8 takes the same line).
3. **It can't be bypassed any less.** T4's aim is that no WSTL set can skip the floor. The set runs in the Whistle
   engine inside the JVM; the floor runs after it in the stage's Java, which a set can't reach or change. A
   sidecar adds a process boundary that gives no protection here: the stage's own image and configuration are
   already the trust boundary, signed and checked at release (SBOM, image digests).
4. **Recognised at every stage.** Split and convert need the declaration for their rows and tier-0 views (§5.4).
   A sidecar would be needed beside all three stages, to do in each what is a lookup in a map.
5. **Cost and memory.** A sidecar runs beside every pod, including each burst transform pod. The sandbox's per-node
   memory budget has no room for it, and on AWS it adds requests to every pod for no return (the tuning rule:
   judge a change on $/M documents and nodes).
6. **Consistency.** The project uses sidecars for infrastructure next to a store (the Postgres WAL archiver and
   capacity guard on the AWS PoC), never for record processing, which is one process per stage
   (STAGES.md §17).

**What would change it.** Any of these would reopen the choice, and each points to a **called service** the stage
uses, with the stage still applying the result and failing closed, more than to a sidecar:

- **Labels inferred, not declared:** a security labelling service (SLS) that reads clinical codes against value
  sets and terminology (§6) has its own runtime, data and release cycle. Its place is decided (§5.3): right after
  the mapping, which is the pipeline's semantic standardization, and before the floor, through the `LabelSource`
  step. If it can run in the stage's JVM, it stays in-process; if it needs its own runtime, the stage calls it as a
  service inside the pipeline's boundary, over mTLS, and audits each call. Either way the stage keeps the floor as
  the minimum and fails the record if the SLS can't answer. A sidecar would only be the transport for such a
  service, and gains nothing over a Deployment the transform pods share.
- **Labels decided by someone other than the vendor:** a buyer, or a regulator's certified component, that must own
  and deploy the labelling code apart from the product's image. A sidecar from the buyer's own registry, or a service
  in their boundary ([security/DATA-BOUNDARY.md](security/DATA-BOUNDARY.md)), is then the line between their code and
  ours.
- **A buyer's policy enforcement point:** a deployment that mandates an external policy engine (such as OPA
  behind a service mesh) for every labelling or access decision. The stage would ask it, as `QueueReader` will ask
  the lockbox's register.
- **A stage not on the JVM,** or a third-party stage (a plugin splitter run out of process), that can't call
  `SecurityLabels`. A shared labelling service, or a sidecar for that stage alone, would be cheaper than a port.
- **Labelling outside the pipeline's sealed path,** for example labels applied to data another system already
  holds in plaintext. That isn't this pipeline's flow.

Short of these, a sidecar adds a PHI path, a failure mode and a pod's worth of memory for nothing the stage's own
code doesn't already give.

## 6. What is not the product's

- **Deciding which feeds are Part 2 programs or specialty sources:** the buyer's privacy officer declares it. The
  product refuses an undeclared label set, not an undeclared program.
- **Inferring sensitivity from clinical codes:** a security labelling service's job, as is labelling by state or
  jurisdiction rules. That is the buyer's, a partner's, or a separate product the vendor may offer, not this
  pipeline's (DESIGN.md §17). Run downstream of gold, it must label records before they go to anyone a rule
  protects against, and `QueueReader` doesn't hold records back on such labels. If one is ever
  called from the pipeline, its place is decided (§5.3: after the mapping, before the floor), and DS2 leaves the
  `LabelSource` step for it.
- **What a recipient does with a label:** the reader's system attaches the § 2.32 notice and honours refrains.
- **Strict DS4P conformance testing** against a receiving system: the buyer's integration testing.

## 7. Questions for counsel

1. Is a feed-level `42CFRPart2` with `NORDSCLCD` on every record a sufficient § 2.32 notice for disclosures the
   pipeline makes on the buyer's behalf, or must the statement's text travel too?
2. Is a plain `policy` column on gold rows (no patient named, records sealed) acceptable, given it shows that some
   record came from a Part 2 program?
3. Under PHIPA, does a specialty source (mental health, HIV) need anything beyond the lockbox, or are labels a
   convenience there?
4. Should the access log's categories show sensitivity (an `HIV` row category), or would that itself disclose more
   than the log needs?
5. When a buyer lowers an intake's labels, should it need a second person's approval, as span logs do?

## 8. Order of building and tests

| Step | What | Tests |
|---|---|---|
| DS1 | The `sdh.labels` setting, the pinned code list, the start checks (§5.6), `labels.configured` and `labels.changed`, the settings digest. **Built 2026-12-21** (DESIGN.md (jw)), with `labels.lowering_refused` and `labels-lowering` (T5) | settings parsing and refusals; each check and its waiver; the digest compared: `LabelSettingsTest`, `ComplianceRulesTest`, `LabelLedgerTest` |
| DS2 | `SecurityLabels` and the floor at transform (§5.3), with `policy` on the row (§5.5); the empty `LabelSource` step for a later SLS. **Built 2026-12-21** (DESIGN.md (jx)), with `TRANSFORM_LABELS_FAILED` and the stage's intake named by setting | `SecurityLabelsTest`, `RecordStageProcessorTest`, `MappingTransformTest` (the floor on the 20 test documents), `ComplianceRulesTest`: a stub `LabelSource`'s labels kept, raised by the floor, never lowered, and its failure failing the record; a document labelled lower than the floor raised; a section labelling down stopped at the floor; sensitivity never on the Bundle; a failed record's row labelled; every baseline unchanged without the setting |
| DS3 | Facilities: the manifest field, US Core's custodian and author, the kit's column, landing prefixes (§5.2). **Built 2026-12-21** (DESIGN.md (jy)), the kit's column as a mapped managing organization; landing prefixes built with DS4 | a regional feed with two facilities and an unknown one; both matching; the author when the custodian has none: `SecurityLabelsTest`; one facility of mapping's test documents labelled, the rest byte for byte unchanged: `MappingTransformTest`; the field: `WstlSetTest`, mapping's `SetManifestTest`; an untold facility refusing start: `TransformConfigurationTest` |
| DS4 | Every stage: the intake's declaration at split and convert, their rows' `policy`, the tier-0 views refusing (§5.4); landing-prefix facilities (§5.2). **Built 2026-12-21** (DESIGN.md (jz)) | a declared CSV intake refused in `shape` at convert (split has no tier 0 view: `shape` and `coverage` are convert's and transform's, so split's `failedRestricted` had no caller and was removed in DS6; "at split" here was a slip, found in DS6). Built: an item under a prefix labelled at split, by digest, and one elsewhere not: `ItemProcessorTest`; rows labelled by intake and facility at convert and transform, digests carried, a mismatch and an unknown facility warned once: `RecordStageProcessorTest`; `shape` refusing unread a CSV record its row restricts, and leaving it out of a sum: `FailureCommandsTest`; prefixes, digests, overlap: `StageLabelsTest`, `SecurityLabelsTest`; a prefix facility labelling gold: `MappingTransformTest`; the message fields: `ContractRoundTripTest`. Convert's row lookup on a running pipeline: shown by the DS6 sandbox run |
| DS5 | A CSV kit set's own label column (T8), under the floor. **Built 2026-12-21** (DESIGN.md (ka)): the kit's helpers `kit::Confidentiality`, `kit::Sensitivity`, `kit::Policy` (rules `KIT-6` to `KIT-8`), checked against copies of the pinned lists that a stage test keeps equal to `LabelCodes`; the stage itself unchanged, its floor already keeping a sender's codes (WSTL-SET-KIT.md §6) | a row's `R` kept, a row's `N` raised. Built: `SecurityLabelsTest` (a CSV row's collection Bundle: `R` and a policy code kept under an `N` floor, `N` raised to a Part 2 floor); mapping's `TemplatesTest` (the helpers' `meta.security`, an empty column none, wrong codes `KIT-6`/`KIT-7`/`KIT-8` by column, no value quoted); `KitLabelCodesTest` (the bundled helpers' lists equal the stage's); `WstlSetToolTest` (the template still passes, 9 rules) |
| DS6 | Buyer docs (CONFIGURATION.md, INTAKE-ONBOARDING.md, CLEARINGHOUSE-PART2.md, HIPAA.md §8.1 item 10, AUDIT-EVENTS.md, WSTL-SET-KIT.md); a sandbox run. **Built 2026-12-21** (DESIGN.md (kc)); AUDIT-EVENTS.md needed no change (DS1–DS4 wrote its rows), DEBUG-ACCESS.md gained lineage's `facility` | the sandbox with a Part 2 intake and a regional feed: labels on gold, `policy` filtered, tier-0 refusals at every stage, a lowering audited. Run as `labels-check` (SANDBOX.md, "Checked"): `labels.configured` at three stages; a Part 2 facility told by custodian (every patient resource of its document with `42CFRPart2`, `NORDSCLCD` and `R` or more, the Bundle at the high-water, the gold row's `policy`; the other document untouched); a push never matched by a prefix (`labels.prefix_not_applied`); a Part 2 facility told by folder (its rows' digest at split, convert and transform, none elsewhere; a row's own `R` kept and its `N` raised); convert's `shape` refused for a Part 2 row, given for another; a lowering audited (`labels.changed`, let through under profile `none`) and a mismatch warned. **Not run there:** the lowering refused and waived (profile `none`; `LabelLedgerTest`), a reader filtering gold on `policy` (the column is checked, no reader runs), `labels.facility_unknown`, the author fallback |

Estimated at one to two weeks, across this repository, `mapping` (the manifest field, the kit column) and
`healthcare-data-transformer` (calling the floor). The lockbox's L9 then uses `policy`.

## 9. Sources

- HL7 FHIR Data Segmentation for Privacy (DS4P) 1.0.0, STU 1: labelling and the high-water mark.
- HL7 CDA R2 Implementation Guide: Data Segmentation for Privacy (DS4P), Release 1: kept under
  `~/Projects/reference` (licensed; (ff)).
- HL7 Terminology (THO): v3 Confidentiality and v3 ActCode (information sensitivity, privacy law, security
  policy); the release pinned at DS1.
- 42 CFR Part 2, as amended 2024 (89 FR 12472), § 2.32 and the preamble on labelling; read for LOCKBOX.md §10.
- 45 CFR 164.514(d); 45 CFR 170.315(b)(7), (b)(8), until their removal on 2026-12-28.
- ONC Deregulatory Actions To Unleash Prosperity (HTI-5) final rule, 91 FR 67916 (2026-10-28), the "Security Tags"
  part of the preamble and the effective date; read 2026-12-23 on govinfo.gov. The DS4P CDA standard itself stays
  adopted in 45 CFR 170.205(o).
- LOCKBOX.md, ACCESS-LOG.md, DEBUG-ACCESS.md, security/CLEARINGHOUSE-PART2.md, HIPAA.md §4.5, §8.1, P9.
