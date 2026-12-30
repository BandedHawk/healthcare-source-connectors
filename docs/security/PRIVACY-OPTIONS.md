# Security labels and restrictions: a buyer's options, by source format (D25)

For a buyer's privacy officer and the delivery team setting up a feed. It says what the product does with the
privacy of a record, and how a buyer gets that for each kind of source: C-CDA, whose senders can mark their own
documents, and CSV, which has no privacy fields of its own. Written 2026-12-22 (DESIGN.md (ke)). The design is in
[DS4P-TAGGING.md](../DS4P-TAGGING.md) (labels) and [LOCKBOX.md](../LOCKBOX.md) (restrictions); operating them, in
[PRIVACY-RUNBOOK.md](../PRIVACY-RUNBOOK.md) (D26).

**Where the build stands:** labels are built and tried on the sandbox (DS1–DS6). The lockbox is built (LB1–LB8):
the register keeps Consents, finds the records each covers, readers and operator views hold them back, overrides are
granted on the grounds each basis gives, restrictions arrive from a signed feed or an operator (§8), with checks,
alerts and recovery after a restore. It passed on the sandbox on 2026-12-22; its run at size on AWS is still to come.
Part 2 records are closed only once counsel has answered (LOCKBOX.md L9).

## 1. Two things restrict a record

**Labels say what a record is** (HL7 DS4P security labels): its confidentiality (`N`, `R`, `V`), its sensitivity
(`HIV`, `ETH`), the privacy laws that cover it (`42CFRPart2`), and how it is to be handled (`NORDSCLCD`, no
redisclosure without the person's consent). They come from four places, combined as a floor that can only raise a
record's labels (DS4P-TAGGING.md T2):

1. **the sender's own markings**, which a C-CDA document can carry at document, section and entry level;
2. **the intake**: every record of a feed, set in `sdh.labels.intakes.<intake>` (CONFIGURATION.md, "The security
   label checks");
3. **a facility within a feed**, told by the landing folder its files arrive in, or by its organization's identifier
   in the record;
4. **a row's own columns**, for an extract that marks its rows, mapped by the WSTL set
   ([WSTL-SET-KIT.md](../WSTL-SET-KIT.md), "A row's own labels").

Labels travel inside every record a reader gets. Two of them are also kept in plain on the gold row, where a reader
can see them before decrypting: the confidentiality, and the `policy` column (the privacy laws, and the three
source blocks of §2).

**A restriction says who may not see it:** a person's instruction, sent as a FHIR `Consent` to the pipeline's
restrictions register: a PHIPA lockbox, an agreed restriction under 45 CFR 164.522, a Part 2 restriction or
consent, or a GDPR or EHDS restriction (LOCKBOX.md §6.2).

**What stops a reader** that uses `connector-queue-reader` with the register (§5):

| A record that is | Is held back from a reader | Unless |
|---|---|---|
| covered by a person's restriction | the restriction applies to: one it names, or any reader if it names none; for the purposes it lists | an exception in the Consent names the reader; an override (LB5) |
| labelled Part 2 (`42CFRPart2`), once Part 2 handling is on | every reader | a Part 2 consent in the register names the reader's purpose and the reader, or no recipient |
| **blocked at its source** (§2) | every reader | a consent directive or a Part 2 consent, as above; an override (LB5) |
| labelled anything else (`R`, `V`, `HIV`, ...) | no reader, by the label alone | |

The last row is deliberate: a reader that should not see specialty records says so by its purposes and by the
custodian's Consents, not by the product reading `R` as "deny" (LOCKBOX.md §6.4a). A record held back in part comes
without the resources covered, and without every reference to them, their narrative and any attached document
(LOCKBOX.md L5). The reader's `notice` setting decides whether the record is flagged as incomplete (`PHIPA`, the
default) or shows no sign (`NONE`, for EHDS).

## 2. Blocks set at the source

Some senders mark a record as not to be disclosed without the person's say, as OLIS lets a person block a lab
test. In HL7 terms that is one of three refrain codes in the record's security labels:

| Code | Means |
|---|---|
| `NOAUTH` | no disclosure without the person's authorization |
| `NODSCLCD` | no disclosure without the person's consent directive |
| `NODSCLCDS` | no disclosure without the person's consent directive, specific to the information |

Where any of the three is on the record or one of its resources, the transform stage keeps it in plain in the gold
row's `policy` column, beside the privacy-law codes (DS4P-TAGGING.md T1, as amended in DESIGN.md (ke)). The other
handling codes stay inside the record. A reader then holds the record back whole before decrypting it. It goes to a
reader only when the register holds a `permit` Consent for that person, with the basis `consent-directive` or a
Part 2 consent, that lists the reader's purpose and names the reader or no recipient. The other way through is an
override grant (LB5). A reader built without the register gets no blocked record at all, since nothing could open
it. Each read is audited with the outcome `restricted`.

**Where blocks come from today:**

- **a C-CDA sender's own DS4P markings**: a refrain on the document, a section or an entry is carried onto the
  resources it covers (DESIGN.md (ff)), so the record is blocked;
- **an intake or a facility**: `handling` listing one of the three codes blocks every record of that feed or
  facility. This suits a feed whose every record needs the person's consent; it is coarse for anything finer;
- **a CSV row**: a column holding one of the three codes, or the sender's own turned into one by a code table, mapped
  by the set with `kit::Handling` (§4; built 2026-12-30).

OLIS's own block flag arrives in HL7 v2 messages, which the product doesn't read yet
([HL7V2-FUTURE-WORK.md](../HL7V2-FUTURE-WORK.md)), or, in its FHIR R4 query guide (v2.0.2), as an extension on the
`ServiceRequest`, which no mapping reads yet. **Reading a source's block is this product's job,** in every format:
nothing after the pipeline can recover a block it dropped. So OLIS isn't supported, in either format, until its flag
is read and tested ([DEPLOYMENT.md](../DEPLOYMENT.md), "Formats"). What isn't the product's: showing the user that
something was withheld (the receiving application, from the reader's `notice`), and overriding a block in OLIS itself
(the buyer, under Ontario Health's terms).

**An extract made from OLIS, or from any source with blocks, loses them unless the buyer acts.** A CSV column that
says "blocked" does nothing unless the set maps it with `kit::Handling` (§4). A buyer who can't have it mapped either
sends the blocked rows as files in a folder of their own, declared as a facility whose `handling` lists `NODSCLCD`, or
leaves them out of the extract and records that it did. Never send them unmarked among the others.

## 3. The options, by source format

| Need | C-CDA (US Core 6.1 set) | CSV (a set made with the kit) | Previews (X12, EDIFACT, Parquet, FHIR, other XML) |
|---|---|---|---|
| Labels on every record of a feed | intake labels | intake labels | intake labels; FHIR and other XML have no set yet ([DEPLOYMENT.md](../DEPLOYMENT.md), "Formats") |
| Labels for one clinic in a regional feed | facility by folder or by organization (the set reads the Composition's custodian) | facility by folder; by organization if the set maps a facility column to the Patient's managing organization | facility by folder |
| Labels that differ record by record | the sender's DS4P markings | label columns in the extract, mapped by the set | a set of the buyer's own |
| Part 2 records | a pipeline of its own for a Part 2 sender (CLEARINGHOUSE-PART2.md §2.3, way A), declared `part2`; or the sender's `42CFRPart2` markings | a pipeline of its own, declared `part2`; or a policy column holding `42CFRPart2` | a pipeline of its own, declared `part2` |
| Blocks at the source | the sender's refrain markings; or intake or facility `handling` | a handling column in the extract, mapped by the set; or intake or facility `handling` | intake or facility `handling` |
| A person's restriction matched to records | by the patient identifiers the set maps, each with its issuer | the same: the set must map each identifier column with its system | the same, once a set exists |

## 4. CSV: choosing an approach

A CSV extract says nothing of privacy unless the buyer's sender adds columns for it. The buyer's choices, from the
strongest to the finest-grained:

1. **A pipeline of its own for each sensitive sender.** One intake, one pipeline, one gold table: the records never
   mix with others, readers are given that pipeline's gold or not, and a declaration covers every record. The way
   to take a Part 2 program's extract, and the simplest to explain to an auditor.
2. **Intake labels.** `sdh.labels.intakes.<intake>` labels every row of the feed, and `declared: part2` or
   `specialty` makes the stage check the labels are enough. With `handling` listing a block code, every row is
   blocked until a consent opens it.
3. **Folder facilities.** Files for one clinic land in a folder of their own (`facilities[n].prefix`); every record
   from that folder gets the facility's labels, and a reader can tell it from the row, even for records stored
   before the facility was declared Part 2. Not for push intakes, whose file names are the producer's to choose.
4. **An organization facility.** The extract has a facility column, and the set maps it to the Patient's managing
   organization (WSTL-SET-KIT.md, "Facilities"). This works within one file, but a facility declared Part 2 after its
   records reached gold needs a reprocess (DS4P-TAGGING.md §5.8).
5. **Row label columns.** The sender marks each row: a confidentiality, a sensitivity, a policy and a handling column,
   mapped by `kit::Confidentiality`, `kit::Sensitivity`, `kit::Policy` and `kit::Handling`. The finest-grained,
   and only as good as the sender's marking. The floor still applies, so a row can be raised above the intake's labels but never lowered.

For a person's restriction to reach a CSV record, the set must map every patient identifier column to
`Patient.identifier` with the system of the organization that issued it. The register matches identifiers exactly,
system and value, and the pipeline has no master patient index (LOCKBOX.md §6.3). A restriction scoped to a kind of
data (`class`, such as `Observation`) works on the resources a row's Bundle holds. One scoped to a specific
document needs the set to give each Bundle an identifier.

**Someone at the buyer decides these columns before the set is made:** the kit's check refuses a set until `kit.json`
says which column holds each, or why none does, and who decided. The decisions are in the report the reviewer signs.

**Not for CSV:** anything inferred from the data, such as reading a diagnosis code as sensitive. The product doesn't
infer labels for any format (KNOWN-GAPS.md §5).

## 5. What a reader of gold sets

Every application that reads gold with `connector-queue-reader` now says whether the lockbox applies to it, or it
doesn't start (HIPAA-OPERATIONS.md §2.5):

```java
QueueReader.builder()
        .auditAs("claims-service")
        .purpose("HPAYMT")                                  // required with the register
        .restrictions(registerDataSource, "sdh_transform")  // its login holds restrictions_reader_<p>
        .identifier("urn:ietf:rfc:3986", "urn:example:reader:claims")  // as Consents name it
        .notice(QueueReader.Notice.PHIPA)                   // or NONE (EHDS)
        .part2(false)                                       // true only once counsel has answered (L9)
        .part2Sources(sources.intake(), sources.facilities()) // LabelSettings.part2Sources(intake)
        ...
```

- `unrestricted()` in place of `restrictions(...)` is for a pipeline where no one's restriction or consent is
  kept. It still gets no blocked record, nor a Part 2 record once `part2` is on. Where a register is kept, its first
  read is refused (`restrictions-register`).
- The register unreachable: no record is opened (`RestrictionsUnavailableException`). A delayed read can be retried;
  a leaked restricted record can't be undone (LOCKBOX.md L8).
- `part2Sources` comes from the reader's copy of the pipeline's `sdh.labels`, so records already in gold from before
  an intake or folder facility was declared Part 2 are told too.
- A reader that reads gold's tables directly, without `connector-queue-reader`, applies none of this. Only an approved
  one could: everyone else is without the FHIR KEK, and gold's catalog rows are kept from other logins (DESIGN.md
  (jl)). So approve an application only once it is shown to read through the library (HIPAA-OPERATIONS.md §2.5).

## 6. Limits to know

- **Nothing is inferred from clinical codes.** A label comes from the sender, the buyer's settings or a set's column,
  never from reading a diagnosis code (KNOWN-GAPS.md §5).
- **A Bundle's own confidentiality stays as stored** when resources are left out: it is the highest of what it held,
  so it may be above what a reader gets.
- **A record carrying its source document** (a `DocumentReference` with data, a `Binary`) is held back whole when
  anything in it is restricted: the document may hold what was left out.
- **Records stored before an organization facility's declaration** keep their earlier labels until reprocessed.
- **The product tells no one.** In Canada, telling a patient of a breach or an override, and a recipient that a record
  is incomplete, is the buyer's duty, whatever the source format (HIPAA-OPERATIONS.md §6.2).
- **A consent feed's full set must be one file** (64 MiB), and the feed is read from an object store only (§8).

## 7. CSV: what to check by hand

The review of CSV feeds was made on 2026-12-29 ([CSV-PRIVACY.md](../CSV-PRIVACY.md)). Since
2026-12-30 the set kit refuses a set whose patients can't be found by a restriction, or whose privacy columns no one has
decided. A set checked with an earlier kit wasn't tested for either: check it again. The rest is still by hand. Before a
CSV feed goes live, and whenever its sender or set changes, check that:

- **the split stage has `csv.columns`** (CONFIGURATION.md), which refuses a file whose header isn't the one the set was
  made for. Without it, or with no header in the file, an added column can make a label or a patient's identifier be
  read from the wrong one, with no error. When a sender changes its columns, change over as UPGRADES.md §3.29 says;
- **the set's `wstl-set.json` says `"patients": "identified"`,** so a row whose patient no restriction could find
  fails. Without it, the row is stored, and only an alert says so (`SdhPatientsUnfindable`);
- **the patient's identifier has exactly the form the restrictions will use** (`1234-567-890` isn't `1234567890`);
- **the privacy decisions in the kit's report are true,** and no column the set leaves out (`unmapped`) says anything of
  privacy;
- **a made-up restriction holds back a made-up patient's row,** end to end, and a blocked row, a changed header and a
  row with no patient number are each refused. INTAKE-ONBOARDING.md §4, step 5, says how; the vendor's sandbox does the
  same (`csv-privacy-check`, SANDBOX.md).

## 8. Sending restrictions to the pipeline

A person's restriction reaches the register in one of two ways (LOCKBOX.md §6.2), whatever the source format:

- **The custodian's consent system sends a signed feed** to a bucket prefix of its own, set in
  `sdh.stage.consent-feed` (CONFIGURATION.md). Each file is a FHIR R4 Bundle of Consents, `<name>.json`, with a
  detached signature beside it, `<name>.json.sig`. Sign with a key whose public half the buyer gives the stage:

  ```bash
  openssl dgst -sha256 -sign consent-signer.key -out feed-0001.json.sig feed-0001.json
  ```

  or `cosign sign-blob --key consent-signer.key --output-signature feed-0001.json.sig feed-0001.json`. Put the
  signature first, or within `settle` (5 minutes) of the file; a file still unsigned then is refused, and taken once
  its signature arrives. A Bundle of type `collection` or `transaction` is a set of **changes**; one of type
  `searchset` is the **full set** of the consent system's restrictions, and any restriction the feed sent before that
  it leaves out is **reported, never withdrawn**. To withdraw one, send its Consent with `status` `inactive`.
- **An operator adds or withdraws one by hand**, with permission `consent.manage`: `restriction-add` with the Consent
  on standard input (or `POST /restrictions`), `restriction-withdraw --restriction <system|value>`.

Either way the Consent must meet the profile (LOCKBOX.md §6.2): a refused one is counted, and named only by its
reason. A new restriction is `resolving` at first: it holds records back at once, and becomes `active` once its second
pass over stored records is done, one `sdh.maintenance.interval` later. The `consent-feed` operation lists the files
read, taken or refused, and what each did. The events to watch are `consent_feed.refused` and `consent_feed.absent`
(AUDIT-EVENTS.md): the first is a restriction not yet in force, the second one the consent system may no longer hold.
