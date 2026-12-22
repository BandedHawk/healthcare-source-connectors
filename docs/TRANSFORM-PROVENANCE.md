# Transformation provenance in the FHIR output

Proposed 2026-12-05 (DESIGN.md (hr)); **being built** (§9). It answers the user's questions of 2026-12-05: should
each FHIR Bundle the transform stage makes carry a Device for the transformer and a Provenance for the
transformation; how, given that WSTL sets are signed; what happens when a record is made again (a reprocess after
the transformer changes); what can't be done, and why; and why the output itself is not signed. Revised the same
day after reading US Core 7.0.0 and the 10.0.0 ballot build, Da Vinci PDex 2.2.0, FHIR R5, W3C PROV-DM and HL7's
Basic Provenance guide's product brief (§1.1 to §1.4): the source format (§2.6), the choice of agent (§2.7), and
the two kinds of reprocess (§3.2, §3.3). Revised again the same day after reading that guide itself (§1.1): the
agent is the operating Organization (§2.7), and a reprocess whose output is unchanged sends the earlier Provenance
again unchanged (§3.2). The user decided the extensions' domain and that provenance is on by default (§7).
Revised again the same day: the user accepted the recommendations on the set's signature, `target` and the CSV
source format, and FHIR's document rules settled a reprocessed document's identifier (§3.7); every decision is now
made (§7).
On 2026-12-06 the user decided how the product's extensions are published (canonical URLs, a package shipped
and hosted, kept by a standards implementation team); a change never breaks a URL: a breaking change is a new
extension, the old kept (§7.1). What is to be watched is listed as things to do, each with its trigger (§7.2).
Maintainers' duties are in PROVENANCE-MAINTENANCE.md.

It applies to every WSTL set whose output is a FHIR R4 Bundle: the US Core 6.1 C-CDA set today, kit-made CSV sets
(WSTL-SET-KIT.md), and X12 and HL7 v2 sets when they come (PAYER-X12-FUTURE-WORK.md, HL7V2-FUTURE-WORK.md).

## 1. What the standards say (read 2026-12-05)

**US Core 6.1 doesn't require a transformation Provenance; it allows one.**
- The US Core Provenance profile requires `target` (1..\*), `recorded` (1..1) and at least one `agent`. Its slices
  fix the `author` and `transmitter` agent types; the slicing is open. `agent.who` may be a plain R4 Device.
  Invariant **provenance-1** (an error): a Practitioner or Device agent needs `onBehalfOf`, a US Core Organization.
- US Core's Basic Provenance guidance, for an intermediary that transforms data (its "HIE Transformation" case):
  the transformation *may* change authorship, the intermediary must keep the original data source, and an
  `assembler` or `transmitter` agent *may* be included. It says it doesn't specify authorship for this case, and
  that the original author, author organization and timestamp must be kept when data is passed on.
- The profile says systems that need to know the activity occurred *should* populate `activity`.

**FHIR R4 Provenance** says the application that creates a resource prepares its Provenance; each activity on a
target gets its own Provenance; one Provenance may have many targets; targets are "usually version specific". For
transformation it describes middleware recorded as an agent with the `assembler` role, the original optionally kept
and named as an entity (this part was read from a summary of the page, not its text). R4 Provenance has **no
`identifier` element**.

**Corrections to the proposal as first put (2026-12-05):**
- **There is no `TRANSFORM` activity code** in any HL7 code system. The nearest is `transform` ("Transform/Translate
  Record Lifecycle Event") in `http://terminology.hl7.org/CodeSystem/iso-21089-lifecycle` (informative). It isn't in
  R4's `provenance-activity-type` value set, whose binding is extensible, so it may be used where nothing listed fits;
  nothing listed does (`CREATE`, `UPDATE`, `APPEND` are data operations, not a change of form).
- **The timestamp can't replace the clinical one.** The transformation's time goes in its own Provenance's
  `recorded`; the clinical Provenance the set already makes (authors and their times) stays as it is.
- **Device has no element for tags or digests.** It has `version` (repeating, each with a type) and `identifier`;
  digests go in as identifiers (§2.4). `Attachment.hash` is defined as SHA-1, so it can't hold a SHA-256.

### 1.1 Later US Core, and HL7's Basic Provenance guide

- **US Core 7.0.0** and the **10.0.0 ballot build** (`build.fhir.org`, not an authorized publication) say the same
  as 6.1 about transformation: authorship may change, the original source must be kept, `assembler` and
  `transmitter` are optional, and authorship isn't specified "due to insufficient implementer guidance". 7.0.0 adds
  that it doesn't limit the number of Provenance records a resource may have; both add that HL7 plans to put more
  into the "HL7 Basic Provenance Informative guide for C-CDA and FHIR". Their principle is the **last hop**: what
  matters most is the last organization to make a meaningful clinical update, not the whole chain.
- **HL7 Guidance: Basic Provenance for C-CDA and FHIR, Release 1 – US Realm** (June 2020; informative, product
  brief 531; read 2026-12-05 from the user's licensed copy, `HL7_PROVENANCE_CCDA_FHIR_R1_INFORM_2020JUN.pdf`). It
  is where US Core's guidance came from, written for USCDI v1's provenance class. Informative, but with numbered
  conformance statements. What bears on this design:
  - **CONF:1003:** data transformed through an intermediary (its example: "V2 to CDA or FHIR") with no change of
    meaning SHALL keep the source's author, author organization and author timestamp, and the **transformer
    (assembler) organization and timestamp SHALL be included** as an additional actor. Its "HIE Transformation" use
    case says a transformer agent (assembler) must be included when the intermediary manipulates data.
  - **Authorship:** transforming from one format to another doesn't change it; the transformer is an author only
    of new information it adds (a quality measure's score, say). Stricter than US Core's later "MAY change"; this
    design changes no authorship, so it meets both.
  - **The assembler is an organization:** its CDA template (Appendix C) records the assembler organization, which
    may differ from the author's and from the organization that wrote the software; CDA can't record the software
    itself, a limitation it names. "Transformer" and "assembler" are the same thing in the guide.
  - **CONF:1013:** a Provenance's last-updated time SHOULD change only when its target is updated; with a business
    identifier, it lets a client tell whether reconciliation is needed again.
  - **CONF:1010:** FHIR Provenance SHALL conform to US Core Provenance.
  - It assumes the transports carry authenticity, integrity and confidentiality (its §2).
  - Its scope is the **last hop**, not the full chain of custody, which it leaves to other means.

  US Core 7 says HL7 is still to add transformation guidance to it; **when a later release does, this design is to
  be checked against it.**

### 1.2 Da Vinci PDex (payers)

PDex 2.2.0 (published, trial use; its Provenance profile experimental, on US Core 7.0.0) bears on payer buyers
(PAYER-X12-FUTURE-WORK.md):
- **`agent.who` may only be a US Core Organization or Practitioner**, not a Device. A Provenance with the Device as
  its agent would not conform. §2.7 settles the agent as the Organization.
- **The source format** goes in the extension
  `http://hl7.org/fhir/us/davinci-pdex/StructureDefinition/ProvenanceSourceFrom`, whose context is
  `Provenance.entity`, from the value set `ProvenancePayerSourceFormat` (extensible on the extension; **required**
  in the PDex profile), code system
  `http://hl7.org/fhir/us/davinci-pdex/CodeSystem/ProvenancePayerDataSource`. Codes include `hl7ccda`, `hl7cda`,
  `x12837`, `x12278`, `x12275`, `x12other`, `hl7v2oru`, `hl7v2adt`, `hl7v2vxu` and other v2 message codes,
  `hl7v2other`, `ncpdp`, `script`, `hl7fhirr4`, `customtx` ("Trading Partner Format"), `unstructured`, `other`.
  There is no CSV code. Adopted in §2.6.

### 1.3 FHIR R5

R5 (5.0.0, the current published FHIR) drops the `derivation` entity role and adds `instantiates`; makes `recorded`
optional; makes the activity binding an example; still allows a Device as `agent.who`; and adds `authorization`,
`basedOn`, `patient` and `encounter`. This design uses only the roles `source` and `revision`, which both versions
have.

### 1.4 W3C PROV-DM

FHIR Provenance is based on W3C PROV (its target the generated entity, its entities the used ones, one Provenance
an activity). PROV-DM (Recommendation, 2013) adds the principles that govern a reprocess:
- **A generated entity "did not exist before generation"**: every run is a new activity making a new entity, even
  on the same input.
- **The plan an agent follows is itself an entity,** and since plans may evolve, their provenance may be tracked.
  Here the plan is the WSTL set; its digest and signature are its provenance.
- **Revision** is a derivation whose result "is a revised version of some original"; a plain derivation needn't be.
- **Invalidation** (`wasInvalidatedBy`) can mark an earlier entity as ended; PROV doesn't require it.

**None of these sources speaks of reprocessing, re-running or re-transforming.** The nearest is the Basic
Provenance guide's CONF:1013 (§1.1). §3's two scenarios apply their principles; they are this design's reading,
not a rule any source states. Where PROV-DM and the guide pull different ways (a rerun with unchanged output,
§3.2), the guide is followed: it is written for health data and for the readers who reconcile it.

HL7's C-CDA on FHIR 2.0.0 (mapping guidance, read 2026-12-05) adds two things: FHIR documents have no context
conduction, so "all FHIR resources in a FHIR document should have explicit Provenance", which `target` per
resource meets (§2.5); and its preliminary guidelines for an assembler-generated document use agent type
`assembler` with `onBehalfOf` the organization. Its form puts the organization in `onBehalfOf`; this design puts it
in `who`, as the Basic Provenance guide and PDex require (§2.7). It has no map for the C-CDA header (§3.7).

Not read: the US Core 6.1.1 pages (6.1.0 was read); PDex's own guidance pages beyond its profile, extension and
value set; the International Patient Summary and UK Core (§2.8). C-CDA on FHIR 2.0.0's guidance, first fetched
empty, was read in the browser (above).

## 2. What the transform stage adds to each Bundle

### 2.1 Where it is made: the stage, not the set

The transform stage adds the resources after the set has run, to every Bundle a set makes whose manifest says
`application/fhir+json` (WstlSet.Manifest's `makes`). Not in WSTL, because:
- a set sees only its record; the stage holds what goes in (the item, its digest, the line, the run, the set's
  digest and signer);
- a set written by a delivery team (WSTL-SET-KIT.md) can neither leave it out nor forge it;
- the sets' baselines and the kit's determinism check are untouched: they run the set alone.

### 2.2 The Device: the transformer

| Element | Value |
|---|---|
| `id` | the keyed hash of everything below, so one release makes one Device, the same in every Bundle |
| `deviceName` | "SDH transform stage", `user-friendly-name` |
| `version` | one each, typed in text: the transform stage's build; the set's `name@version`; the settings digest; the convert stage's version that made the input (the row's `input_version`) |
| `identifier` | the set's SHA-256 digest; the SHA-256 of the signer's public key (SPKI), when the set is signed (§2.4) |
| `owner` | the Organization (§2.3) |
| extension | the set's detached signature (base64), when signed (DESIGN.md (fz)): with the vendor's public key and the statement rebuilt from `version` and `identifier` (`<digest>  <name>@<version>` and a line feed), anyone can check offline that the vendor signed that set. Included, not only the key's digest (§7): a few hundred bytes a Bundle |

What the Device proves: **the set named was signed by its key.** What it doesn't: that this output was made by
it (§5).

### 2.3 The Organization

The operating organization is the Provenance's agent (§2.7). The stage takes it from new settings
(`sdh.transform.provenance.organization.name`, `.identifier` as `system|value`), and refuses to start without them
when provenance is on, as other missing settings do. A US Core Organization: `name`, `active`, the identifier.

### 2.4 Identifiers without a vendor domain

- The landed item: `system` `urn:ietf:rfc:3986`, `value` `urn:uuid:<item_id>` (item IDs are UUIDs).
- Digests: `system` `urn:ietf:rfc:3986`, `value` an RFC 6920 `ni:///sha-256;<base64url>` URI: the set's digest, the
  signer key's, the item's content (`item_sha256`, which landing keeps).

The product's extensions (§2.2, §2.5, §2.7) take canonical URLs under `https://www.smiledigitalhealth.com/fhir/sdh`
(§7.1).

### 2.5 The Provenance: the transformation

| Element | Value |
|---|---|
| `id` | the keyed hash of the item, generation, sequence number and line: **a new one for each revision** whose output changed (§3) |
| `meta` | the Provenance profile the set names (US Core Provenance for a US Core set; none otherwise, §2.8); the Bundle's highest confidentiality label (DS4P, DESIGN.md (ff)) |
| `target` | every resource the set made in this Bundle, one reference each (§7) |
| `recorded` | when the stage made the output (the gold row's `ingested_at`) |
| `activity` | `iso-21089-lifecycle` `transform` |
| `agent` | type `assembler` (`provenance-participant-type`), `who` the operating Organization (§2.7), with the product's extension naming the Device |
| `entity` (role `source`) | the landed item, by its ID, with the source format (§2.6); and by its content digest |
| `entity` (role `revision`) | on a reprocess whose output changed: the Provenance of the output it supersedes (§3.3) |
| extension | where the output stands (STAGES.md §15.8.2): item, generation, sequence number, the record's offset and length in the item (a CSV row), the line, the cause (`reprocess`, `correction`), the run ID, the failure a correction was made for |

The clinical Provenance the set makes (US Core 6.1 set: the document's and each entry's authors) is unchanged. A
document Bundle's entries must be reachable from its Composition; the new resources aren't, so the validator warns,
as it already does for the entry Provenance (mapping us-core-6.1 README). A warning, not an error.

**Cost:** roughly 3 to 8 KB a C-CDA Bundle (one `target` reference per resource), against gold's 87 KB a document
measured on AWS: about 5 to 10% more. Measured when built; if the measured cost proves too high, a smaller form is
decided then (§7).

**Carried further** (built 2026-12-06, DESIGN.md (hs)): landing hashes the item, and every stage carries its
SHA-256 on every row (`item_sha256`) and record message (`itemSha256`) as it does the landing time (DESIGN.md (hp)),
so the transform stage has it for the content entity. An item landing has no digest for (one resumed after a
restart, whose first chunks weren't read again) and an input from before it was carried give a Provenance that
names the item by ID only.

### 2.6 The source format

The source entity carries PDex's `ProvenanceSourceFrom` (§1.2), so a reader, payer or not, sees what the FHIR was
made from. Only the set's author knows its input, so each set declares the code in its manifest: a new optional
`sourceFormat` in `wstl-set.json`, checked against the value set when the set loads. The US Core set declares
`hl7ccda`; X12 and HL7 v2 sets their transaction's or message's code; a kit-made CSV set `customtx` ("Trading
Partner Format"), as PDex has no CSV code: a CSV layout is agreed between its sender and the buyer, which is
what `customtx` says, where `other` says nothing (§7). A set that declares none gets no extension.

### 2.7 The agent: the operating Organization (settled 2026-12-05)

**`who` is the operating Organization, type `assembler`; the Device stays in the Bundle, linked from the agent by
the product's extension.** The Basic Provenance guide's CONF:1003 asks for the transformer (assembler)
organization, and its assembler is an organization (§1.1); PDex allows only an Organization or Practitioner
(§1.2); US Core 6.1 allows either. A reader that ignores extensions still sees who transformed the data, not which
software. An Organization agent needs no `onBehalfOf` (provenance-1 covers Practitioner and Device agents).

Not chosen: the Device as `who`, on behalf of the Organization. It is how R4 and PROV describe an automaton, and
conforms to US Core 6.1, but not to PDex, and isn't the guide's form.

### 2.8 Sets for other profiles, and what set authors are told

The stage adds the same resources whatever the set's profile, but claims a profile only where there is one: the
set names its Provenance profile in its manifest (a new optional `provenanceProfile` in `wstl-set.json`, beside
`sourceFormat`), and with none the Provenance is plain FHIR R4. AU Core 2.0.0, HL7 Europe Base and Core 2.0.1 and
the European Patient Summary 1.0.0 ballot define no Provenance profile (read 2026-12-05); the International Patient
Summary wasn't reachable. PDex's source format is a US payer extension: a set outside the US declares none.

The sets carry the other half, authorship from the source, and nothing of the transformation. That is said to
their authors in the kit's guide (healthcare-data-transformer `wstl-set/GUIDE.md` section 7.8: map who and where,
never the vendor or the pipeline as author, no clock times, a converted document's own identifier, by profile),
pointed to from the CSV template, and to engineers adding a standards set in the mapping repository's README
("Adding an implementation", step 5).

## 3. A record made again

### 3.1 What the pipeline already does

STAGES.md §15.8: a reprocess, retry or correction never overwrites. A record's reprocess at any stage makes its
next **revision** (a line such as `r1.3.1`); an item's reprocess at the split stage makes its next **generation**, a
new set of records never lined up with the old. The newest is current; everything earlier is **superseded**, kept
and readable. Outputs name their generation, line, cause and run. **The pipeline doesn't decide the final record**
(§15.8.1 point 8): what a reader does with a newer output (replace, keep both, retract, ask someone) is the reader's.

Resource IDs are derived from the source's content (the set's keys, `common::Uuid`), so a record made again under a
changed set mostly keeps its resources' IDs: loaded into a FHIR server, each becomes a new version of the same
resource. A resource whose key the change touched gets a new ID.

A reprocess whose output changed is **a new activity** (PROV-DM: a generated entity didn't exist before), so the
new output gets **a new Provenance** (its `id` includes the line, so it differs) beside the earlier one, which stays
wherever it was loaded (R4: each activity its own Provenance; US Core: no limit on their number). It names its line,
cause and run (§2.5 extension); the reader takes the current one by STAGES.md §15.8.3. A reprocess whose output is
unchanged is the exception (§3.2).

### 3.2 Scenario 1: reprocessed with no change to the mapping

The same set (same digest) runs again on the same input: a retry, or a reprocess asked for after a lost message.
- **The same plan, so the same Device** (its `id` comes from the set's digest and the stage's build).
- **The output is usually the same.** The stage already notes when it is (`same_output`, STAGES.md §15.8.2).
- **Then the earlier Provenance is sent again, unchanged:** the same `id`, `recorded`, line and run as the output it
  matches. The Basic Provenance guide's CONF:1013: a Provenance's last-updated time should change only when its
  target does, so that readers aren't prompted to reconcile again (§1.1). A FHIR server that loads it sees no change.
  The rerun itself is still recorded: its gold row and audit events name its own line and run.
- To rebuild it byte for byte, the stage takes the matched output's line and `ingested_at` from its registry and gold
  row; it decrypts nothing. (To be confirmed when building.)
- PROV-DM would give the rerun a new Provenance (§1.4); the guide is followed instead.
- If the output differs all the same (the convert stage changed; the line shows which), it is treated as
  Scenario 2.

### 3.3 Scenario 2: reprocessed with a new mapping or transformer

A new set (or a new stage build or settings) runs on the same input.
- **A different plan, so a new Device**, naming the new set's digest, version and signer: the set's signature is the
  plan's provenance (PROV-DM).
- **A `revision` entity** ("a revised version of some original") whose `what` is the superseded output's
  Provenance, by its ID, which the stage works out from the line its registry holds for that place
  (STAGES.md §15.8.3); plus the same `source` entity.
- **A new document:** a document Bundle gets its own identifier and a `relatesTo` `replaces` on its Composition
  (§3.7).
- **The set's clinical Provenance** (authors) keeps its ids, as its keys come from the source; on a FHIR server it
  becomes a new version of the same resource, possibly changed (a fixed recorder, say).
- **Resources the new set no longer makes:** PROV would invalidate the earlier entity, FHIR record a `removal` with
  a `DELETE`; both are the reader's act (§4, item 3).

The `revision` entity points at the earlier output's Provenance, not the earlier resource versions: we never know
the versions a server assigns (§4, item 1).

### 3.4 A new generation (an item split again)

The records of two generations are never lined up (§15.8.1 point 2), so a new generation's Provenance has **no
`revision` entity**, whichever scenario caused it. Its source entity names the same item; its extension names the
higher generation. A reader finds what it supersedes by the rule of §15.8.3: everything of the item's lower
generations.

### 3.5 A late arrival

An output stored after a newer one (marked `superseded_on_arrival`) gets its Provenance like any other, with its own
line. The line says it is older; the Provenance doesn't claim otherwise.

### 3.6 Exact copies and `same_output`

`recorded` differs every time, so two outputs are never byte-equal once the Provenance is added. The stage's
`same_output` (§15.8.2) and its exact-copy handling (§15.5a) must compare the set's output **before** the stage adds
the Device, Organization and Provenance, and before it gives a revised document its own identifier (§3.7).

### 3.7 A reprocessed document's identifier (settled 2026-12-05)

FHIR R4's document rules (`documents.html`, Bundle and Composition definitions) decide it:
- A document's identifier is `Bundle.identifier`, "globally unique for this instance of the document" and "never
  re-used"; invariant bdl-9 requires its `system` and `value`.
- Once assembled, a document is immutable; it may be serialized again (XML or JSON) and stay the same document.
- `Composition.identifier` is version-independent ("similar to ClinicalDocument/setId in CDA") and stays the same
  across the documents made from one composition. A document that supersedes another says so in
  `Composition.relatesTo`, code `replaces`, its target the superseded document's identifier.

The US Core set gives the Bundle its own `urn:uuid` identifier, made from the C-CDA's `ClinicalDocument/id`, keeps
that id as `Composition.relatesTo` `transforms`, and takes `Composition.identifier` from its `setId` (below). So:
- **Output unchanged (Scenario 1):** the same document, sent again with its earlier Provenance; the identifier
  stays.
- **Output changed (Scenario 2, same generation):** a new document. The stage gives the Bundle its own identifier,
  `urn:ietf:rfc:3986` `urn:uuid:<uuid>` from the keyed hash of the item, generation, sequence number and line (as
  the Provenance `id`), and adds to the Composition a `relatesTo` `replaces` whose `targetIdentifier` is the
  superseded output's `Bundle.identifier` (the set's, or one the stage made, worked out from the line its registry
  holds, as the `revision` entity is). `Composition.identifier` is left as the set made it. This also gives
  readers what FHIR asks of them: to withdraw what they took from a superseded document (§4, item 3).
- **A new generation:** a new identifier the same way, with no `relatesTo`, as it has no `revision` entity (§3.4).
- **Collection Bundles** (CSV, and X12 and HL7 v2 sets unless they make documents): `Bundle.identifier` is optional
  and has no such rule; left as the set makes it.

Not added: a `relatesTo` `transforms` naming the C-CDA; the Provenance's `source` entity already names it.

**The first output, changed in the US Core set (2026-12-05):** it reused the C-CDA's `ClinicalDocument/id` as the
FHIR document's identifier. FHIR treats a document made by transforming another as a different document (the
`transforms` code), so its identifier should differ too. HL7's C-CDA on FHIR 2.0.0 (STU 2, and its CI build, read
2026-12-05) doesn't settle it: it has no map for the header (its maps are clinical, PAMI+ first, and an element
with no map is one where "this team did not find a target"), and its general guidance maps a CDA `id` to an
`Identifier` (a UUID root as `urn:ietf:rfc:3986` `urn:uuid:`, lower case) without saying which element. FHIR R4's
rules therefore govern. At the user's word the set now gives the Bundle its own identifier (`common::BundleKey`:
the same C-CDA always gives the same one) and keeps `ClinicalDocument/id` as `Composition.relatesTo` `transforms`,
which is what that code is for; none when the id is nullFlavored. Every baseline changed in just those two places.
The set also maps the C-CDA's own `relatedDocument` (the sender's replacement, addendum or transformation) to
further `relatesTo` entries, naming the parent C-CDA's id, which that parent's FHIR document carries in its own
`transforms`. These are the sender's relationships between documents; the stage's `replaces` on a reprocess is
the pipeline's, between two outputs of one C-CDA, and sits beside them.

## 4. What can't be done, and why

1. **Point at the exact version a resource replaces, or name versions in `target`.** A FHIR server assigns
   `versionId` on each write and ignores the client's; the pipeline doesn't write to the server (loading gold is the
   reader's, KNOWN-GAPS §5). `target` and `revision` are therefore version-less. A loader that captures the versions
   its server returns could make version-specific Provenance itself.
2. **Link a record of one generation to the record of another it replaces.** A split again is a new set of records
   by design (§15.8.1 point 2); for a C-CDA item (one record) the reader still has the item and generation.
3. **Withdraw resources a new run no longer makes.** FHIR's only way is a `DELETE` (with a Provenance whose entity has
   role `removal`), in a transaction or against the server, which is the reader's act. Collection and document
   Bundles have no way to say "no longer made". Doing it in the stage would mean deciding the final record, which the
   pipeline doesn't (§15.8.1 point 8), and reading and decrypting the earlier output for every reprocess. A reader
   can compare the two outputs, both kept in gold, by their place and line.
4. **Say which output is right.** The newest is current, not judged better (§15.8.1 point 4).
5. **Change or assert clinical authorship.** The Basic Provenance guide says a change of format doesn't change
   authorship (US Core leaves it unspecified); the transformation is recorded as an `assembler`, not an `author`,
   and the source's authors and times stay where the set put them. Should a set add new information (a computed
   score), its authorship is the set's to record.
6. **Name the operator who asked for a reprocess or correction.** It would put workforce identities into clinical
   output and need a Practitioner for each. The run ID in the Provenance leads to the audit events, which name them
   (AUDIT-EVENTS.md).
7. **Record what happens after gold.** Whatever a reader or FHIR server does (loading, merging, disclosing) is outside
   the product. An accounting of disclosures (HITECH, 42 U.S.C. 17935(c)) is the covered entity's record system's.
8. **Give a failure a Provenance.** A failed record has no FHIR output; it is in the fail store, with its version.
9. **Add Provenance to outputs made before this is built.** They gain it only when reprocessed; their gold rows keep
   `stage_version`, which names the set by digest.
10. **Prove to a third party that this output came from that set.** §5.

A reprocessed document Bundle whose output changed would have kept the C-CDA's identifier; FHIR doesn't allow it,
so it gets its own (§3.7).

## 5. Not built: signing each output

**What it would be.** Each Bundle (or its Provenance's targets) signed in `Provenance.signature` by the transform
pod's own key, which KMS certifies (DESIGN.md (dg)), so that a recipient could prove that this output came from
this pipeline under this set, without trusting the pipeline's storage.

**Why not now:**
- **HIPAA asks for integrity within the custody of the entity, and it is met.** The integrity standard
  (§ 164.312(c)(1)) is met, and its mechanism to authenticate ePHI (§ 164.312(c)(2), addressable) is implemented
  within the pipeline: AES-256-GCM on everything stored, keyed record digests, every message between stages signed,
  nothing overwritten (HIPAA.md §3). Gold's readers take it over TLS (§ 164.312(e)(1)); its integrity in the
  receiving system is that system's own duty under § 164.312(c)(1).
- **The health-data provenance guidance doesn't ask for it.** HL7's Basic Provenance guide assumes the transports
  carry authenticity, integrity and confidentiality (§1.1); US Core Provenance doesn't constrain `signature`.
- **HIPAA has no electronic signature standard.** The 2003 Security Rule says it adopts only security standards;
  the proposed electronic signature standard was left for a later rule (68 FR 8334–8335), and none was found to have
  been issued.
- **A signature wouldn't survive the usual next step.** Loading into a FHIR server changes `meta.versionId`,
  `lastUpdated` and often the ids, which breaks a signature over the JSON; R4's `Bundle.signature` is trial use.
  Recipients would have to keep the Bundle as received, alongside the loaded resources.
- **Checking it years later needs more than a key.** Pod keys are short-lived and revocable by statement; a signature
  checkable for the record's life needs the pod's KMS-signed statements, and the KMS public keys, kept for as long,
  and a policy for keys retired or revoked meanwhile.
- **FIPS 140 isn't supported** (DEPLOYMENT.md, HIPAA.md §8.1): buyers who want signatures as evidence often want them
  from validated modules.

**What it waits on: commercial demand.** It will be supported, with FIPS 140, when buyers need it; buyers are told
so (each distribution's README, "Cryptography and FIPS 140"; DEPLOYMENT.md, "FIPS 140"). What would show that
demand, or bring it:
- a buyer, exchange or regulation needing recipients to verify outputs themselves (a payer exchange or TEFCA
  participant's terms, for example);
- HHS finalizing the proposed Security Rule (90 FR 898) in a form that makes § 164.312(c)(2) required and is read to
  reach recipients' copies; it was not final when last checked (UPGRADES.md, 2026-11-25), and is to be checked again;
- a way of keeping the received Bundle with its signature that readers adopt (a Binary or DocumentReference of the
  Bundle as received);
- a decision on FIPS 140.

**What it would take:** sign a canonical form of the Bundle (R4's JSON canonicalization) with the pod key in
`Provenance.signature` (type: source signature, `who` the Device); keep the pod statements and KMS public keys for the
retention period; a `verify-output` command beside `set-digest`; a measurement of the cost per record.

## 6. HIPAA and HITECH grounds

Regulation text read 2026-12-05 from Cornell LII (45 CFR Part 164; 42 U.S.C. 17931, 17932, 17935) and the Federal
Register on GovInfo (68 FR 8334; 90 FR 898). These are the product's reasons, for the customer's security official
and counsel to judge; not legal advice.
HIPAA.md carries them as §8.1 item 16 and P14.

| Rule | What it says | How this design stands |
|---|---|---|
| § 164.312(b) audit controls (standard) | mechanisms that record and examine activity in systems holding ePHI | Reprocesses are already audited (run, operator, reason); the Provenance carries the run ID into the output, so a resource leads back to the audit |
| § 164.312(c)(1) integrity (standard); § 164.304 "integrity" | protect ePHI from improper alteration or destruction; data not altered or destroyed in an unauthorized manner | Nothing is overwritten: a reprocess adds an output and a Provenance and keeps what it supersedes (§3) |
| § 164.312(c)(2) mechanism to authenticate ePHI (**addressable**) | corroborate ePHI hasn't been altered or destroyed improperly | Implemented within the pipeline (HIPAA.md §3). Output signatures for recipients are not built (§5); under § 164.306(d)(3) an addressable specification is assessed, and where a measure isn't reasonable and appropriate the reasons are documented and an equivalent measure used: §5 is that record, and the pipeline's own mechanisms the measure |
| § 164.306(b) flexibility | any reasonable measures, weighing size, capabilities, cost and risk | §5's costs and limits are those factors |
| § 164.312(e)(1), (e)(2)(i) (addressable) transmission security, integrity controls | guard ePHI in transmission; detect improper modification | Between stages: signed and encrypted messages. To gold's readers: TLS. After that: the recipient's |
| § 164.526(c)(1) amendments | identify the records affected; append or link to the amendment | The product doesn't amend (that is the covered entity's act on its designated record set), but its outputs are appended and linked, never replaced, so an amendment process built on them can do the same (§3) |
| § 164.316(b)(1), (b)(2)(i) documentation (6 years), (b)(2)(iii) updates | keep the policies, procedures and required assessments 6 years; review and update | §5's assessment is documentation the customer keeps; this file is updated when the decision changes |
| 42 U.S.C. 17931 (HITECH § 13401) | §§ 164.308, 164.310, 164.312, 164.316 apply to business associates as to covered entities | A business associate operating the product is held to the same assessment; nothing here differs by which it is |
| 42 U.S.C. 17932 (HITECH § 13402) breach notification | for unsecured PHI | Unchanged: the new resources hold no clinical content and carry the Bundle's labels; gold stays encrypted |
| 42 U.S.C. 17935(c) accounting of disclosures from an EHR | 3 years of disclosures, on request | Outside the product (§4, item 7) |
| Proposed Security Rule, 90 FR 898 | would revisit the addressable classification (read from a summary of the NPRM, not its text) | Not final when last checked; if made final as proposed, §5 is assessed again (UPGRADES.md) |

## 7. Decisions

**Decided (2026-12-05):**
- **The extensions' domain** (§2.2, §2.5, §2.7): `smiledigitalhealth.com`, chosen by the user; the URLs under it,
  shipping and hosting, who keeps them and how they change decided 2026-12-06 (§7.1).
- **On by default** for sets making FHIR R4 Bundles, with the Organization settings required; under the `hipaa`
  compliance profile, turning it off is refused unless waived and recorded, as the profile's other checks are.
  Chosen by the user.
- **The agent** (§2.7): the operating Organization, with the Device linked; settled by the Basic Provenance guide's
  CONF:1003 and PDex.
- **A rerun with unchanged output** (§3.2): the earlier Provenance sent again unchanged, by the guide's CONF:1013.
- **The Basic Provenance guide** (§1.1): Release 1 read; to be checked again when a release covers transformation.

- **The set's signature in the Device** (§2.2): included, so the set can be checked offline; not only the signer's
  key digest. The user accepted the recommendation.
- **`target`** (§2.5): one reference per resource the set made; measured when built, and a smaller form decided
  only if the cost proves too high. The user accepted the recommendation. **Measured 2026-12-06** (§9): about 62
  bytes a resource, 4.6% of the stored output, and no time worth counting, so every resource stays listed.
- **The source format** (§2.6): PDex's extension, declared by each set; `customtx` for CSV. The user accepted the
  recommendation.
- **Sets for other profiles** (§2.8): the Provenance claims the profile the set names, none by default; set
  authors and engineers are told what is theirs (authorship) and what is the stage's (the transformation), at the
  user's request.
- **A reprocessed document's identifier** (§3.7): a new `Bundle.identifier` and `Composition.relatesTo`
  `replaces` when the output changed, by FHIR R4's document rules.

Nothing is left to decide before building. The US Core set's first output now has its own `Bundle.identifier`
too, the C-CDA's `ClinicalDocument/id` kept as `Composition.relatesTo` `transforms` (§3.7; mapping repository,
built 2026-12-05).

### 7.1 Publishing the extensions' definitions (added 2026-12-06)

The stage writes three extensions of the product's own: the set's signature on the Device (§2.2), where the output
stands on the Provenance (§2.5) and the agent's link to the Device (§2.7). A reader's validator or FHIR server that
checks extensions needs each one's StructureDefinition; without it, the HL7 validator reports the extension as
unknown unless told to allow that domain, and a strict server may refuse the resource. The kit doesn't meet this:
it validates a set's output before the stage adds its resources (§2.8). Not a HIPAA requirement; a matter of the
output being usable.

**Decided (2026-12-06, the user):**
- **Canonical URLs:** the form below, taken from published practice, to be changed if the domain's owners can't
  accommodate it. A canonical URL is written into every output, so a change is cheap only before the first output
  reaches a buyer; after that the old URLs stay defined for good (to do, below).
- **Shipped and hosted, both:** a FHIR package (`.tgz`) with each release, for buyers whose validators and servers
  can't reach the internet, and the same definitions served at their URLs, which is what HL7's own guides and the
  vendors below do.
- **Kept by the standards implementation team**, not yet hired; until then by engineering, who build them.

**Published practice the form follows** (the four packages found on the FHIR registry 2026-12-06, and
`com.smiledigitalhealth.sdh` free there):

| Publisher | Extension canonical URL | Package |
|---|---|---|
| HL7 US Core | `http://hl7.org/fhir/us/core/StructureDefinition/us-core-race` | `hl7.fhir.us.core` |
| HL7 Da Vinci PDex | `http://hl7.org/fhir/us/davinci-pdex/StructureDefinition/ProvenanceSourceFrom` | `hl7.fhir.us.davinci-pdex` |
| HL7 Australia | `http://hl7.org.au/fhir/StructureDefinition/indigenous-status` | `hl7.fhir.au.base` |
| NHS England | `https://fhir.nhs.uk/StructureDefinition/Extension-...` | `uk.nhsdigital.r4` |
| Oracle Health (Cerner) | `https://fhir-ehr.cerner.com/r4/StructureDefinition/...` | none published |
| Epic | `http://open.epic.com/FHIR/StructureDefinition/extension/...` | none published |

The common form is `<base>/StructureDefinition/<id>`, the base a host that serves FHIR content (often a `fhir.`
host name) and, for a publisher with more than one product or guide, a path naming the guide; `https` for new
bases (`http` survives in HL7's only because it predates it, and a canonical URL is compared as a string, so the
scheme is part of it); ids in lower-case kebab case; packages named by the publisher's reversed domain.

**The URLs, as decided:**

| | |
|---|---|
| Base | `https://www.smiledigitalhealth.com/fhir/sdh`, on the corporate site under `/fhir/` (chosen by the user 2026-12-06, replacing `https://fhir.smiledigitalhealth.com/sdh` before anything was released): `/fhir/`, as HL7's and most publishers' canonicals, marks it as FHIR definitions, not the corporate site's content; `www` because the site redirects the bare domain there and a canonical URL should answer without a redirect; the `sdh` path keeps the company's other products' definitions apart |
| Set signature (Device, §2.2) | `https://www.smiledigitalhealth.com/fhir/sdh/StructureDefinition/device-set-signature` |
| Where the output stands (Provenance, §2.5) | `https://www.smiledigitalhealth.com/fhir/sdh/StructureDefinition/provenance-output-place` |
| The agent's Device (§2.7) | `https://www.smiledigitalhealth.com/fhir/sdh/StructureDefinition/provenance-agent-device` |
| `provenance-output-place`'s `cause` codes | `https://www.smiledigitalhealth.com/fhir/sdh/CodeSystem/transform-cause` (`reprocess`, `correction`) and its ValueSet `https://www.smiledigitalhealth.com/fhir/sdh/ValueSet/transform-cause`, a required binding |
| Package | `com.smiledigitalhealth.sdh`, its own semantic version, independent of the product's (the definitions change rarely) |
| Licence | `CC0-1.0`, as HL7's packages, so any reader's tools may load, copy and change the definitions (decided by the user 2026-12-06); in `package.json` and each resource's `copyright`. The product stays under its own licence |
| Hosted | each URL returns its StructureDefinition (JSON to `Accept: application/fhir+json`, a page to a browser); `<base>/package.tgz` the current package and `<base>/<version>/package.tgz` each earlier one; also published to the FHIR package registry (packages.fhir.org), so a validator can load it by name (`-ig com.smiledigitalhealth.sdh#<version>`) |

**A change to a definition never breaks its URL** (decided by the user 2026-12-06). Outputs name an extension by
its URL only, never by a version, and are kept for years; whatever a reader's validator loads for that URL later is
what an old output is checked against. So:
- **A change every earlier output still meets** (wording, a new optional part, a loosened rule) keeps the URL and
  raises the StructureDefinition's `version` and the package's minor or patch version.
- **A change some earlier output would fail** (a changed type, a part made required, a value no longer allowed, a
  changed meaning) is a new extension at a new URL (`provenance-output-place-2`), in a new major version of the
  package. The old definition stays published, `status` `retired`, with a note naming its successor; new outputs
  use the new one; delivered outputs keep validating against the old.
- **Nothing is ever removed:** no URL stops resolving and no package version is withdrawn.
- The package's check (built 2026-12-06, §9) compares each definition with the last release's and refuses a
  breaking change under an existing URL.

**Also hosted, decided by the user 2026-12-06:** the vendor's set-signing public keys, current and every retired
or revoked one, never removed, so a reader can check a Device's set signature years later (a kit-made set's
reviewers' keys are the buyer's to give its readers); and a page for each transformer release and each standards
set version, kept for good, so a reader can look up what made an output. What maintainers owe and do, release by
release: [PROVENANCE-MAINTENANCE.md](PROVENANCE-MAINTENANCE.md).

HL7 treats its own extensions this way. Not chosen: a version in every URL (every change, even harmless, a new URL
in all new output), and breaking changes in place (every buyer pinning an old package to validate old outputs,
which servers loading one version can't do).

### 7.2 To do, so they aren't forgotten (added 2026-12-06, at the user's word)

Each has its trigger; none blocks building.

| To do | When | Whose |
|---|---|---|
| The base `https://www.smiledigitalhealth.com/fhir/sdh` (chosen 2026-12-06): agreed with the corporate site's owners: the `www` form served without a redirect, `/fhir/` routed through its Cloudflare to the host with the `Accept` header passed and the JSON and HTML answers cached apart, and the path never used for anything else (`/fhir/` answered 404 on 2026-12-06) | before the first output reaches a buyer | the user |
| The check that refuses a breaking change under an existing URL (§7.1). **Done 2026-12-06** (§9), as is packing the package into the release and signing it | with the first release that carries provenance | engineering |
| Stand up hosting for §7.1 (definitions, package, keys, release and set pages) and its check, and publish the first package to the registry. **Tooling built 2026-12-06** (§9): the site's source, its build and the check; **the host built 2026-12-06** (§9: S3 and CloudFront on the proof of concept's account, at its CloudFront address); left: the corporate Cloudflare routing `/fhir/*` to it, the first publish, the registry (how to register settled 2026-12-06, PROVENANCE-RUNBOOKS.md Gaps 2), and the check on a schedule (a stand-in built 2026-12-06: an hourly Lambda on the host's account, alarming by email, until the vendor's CI runs it) | with the first release that carries provenance | engineering, then the standards implementation team |
| Write the runbooks PROVENANCE-MAINTENANCE.md calls for, with exact commands, expected output, checks, undo and escalation, each rehearsed before it counts as done: (1) release publishing (package, registry, pages, the hosted-content check), as part of `sign-release.sh`'s runbook; (2) set-signing key changes (add, retire, revoke on compromise, telling buyers); (3) a failed hosted-content check (a file differing from its release, a URL not resolving), an incident procedure under HIPAA-OPERATIONS.md §6; (4) a standards set version (mapping repository steps and the set's page). **Written 2026-12-06** (PROVENANCE-RUNBOOKS.md) and rehearsed locally against a stand-in host and throwaway keys, then R1 steps 6 and 7 and R3 on the host; left: rehearsing the vault, Cloudflare and registry steps on a real or rehearsal release | written with the tooling they run, rehearsed on a real or rehearsal release; all four before the first release that carries provenance | engineering, with the standards implementation team for (4) |
| Hire or name the standards implementation team, owner of the definitions (§7.1) | before the first release that carries provenance | the user |
| Read HL7's Basic Provenance guide again; follow a release that covers transformation (§1.1) | at each new release of it; checked at each US Core release otherwise | the standards implementation team |
| Read the US Core release after 6.1 the product adopts, PDex's next release, and AU Core's and HL7 Europe's for a Provenance profile (§1.1, §1.2, §2.8) | at each adoption or release | the standards implementation team |
| Signing each output (§5): check whether its triggers have come (a buyer's or exchange's need, the proposed Security Rule made final, readers keeping signed Bundles, a FIPS 140 decision) | at each release; the Security Rule at each check in UPGRADES.md | product management and the security official |
| Version-specific `target` and `revision`, and withdrawing resources a new run no longer makes (§4 items 1, 3) | when loading gold into a FHIR server is built (KNOWN-GAPS §5): that loader sees the server's versions and is where a `DELETE` would be | engineering |
| Provenance for outputs made before it is built (§4 item 9): offer buyers a reprocess of their gold on upgrade | in the release notes of the release that carries provenance | engineering |
| The remaining limits in §4 (items 2, 4–8, 10): look again at each FHIR major release (R6) | at each FHIR major release | the standards implementation team |
| Measure `target`'s cost (§2.5) and decide a smaller form if needed. **Done 2026-12-06** (§9): 4.6% of the stored output, kept whole; measured again if a set's outputs grow much larger in resources than in bytes | when built | engineering |

## 9. Built so far

**2026-12-06, the first part** (healthcare-data-transformer, mapping and connector-runtime):
- `sdh.transform.provenance.enabled` (default true) and `.organization.name` and `.identifier` (`system|value`);
  for a set making `application/fhir+json` the stage doesn't start without the organization while provenance is on
  (`TransformConfiguration.provenance`). The reference settings take it from `ORGANIZATION_NAME` and
  `ORGANIZATION_IDENTIFIER` in `values.env`; the sandbox and AWS PoC name made-up organizations.
- The `hipaa` profile's `provenance-off` check refuses `enabled: false` on a transform stage unless waived
  (CONFIGURATION.md §1).
- `wstl-set.json` may add `sourceFormat` and `provenanceProfile` (`WstlSet.Manifest`; mapping's
  `mapping.set.provenance`): the US Core set declares `hl7ccda` and US Core Provenance, the CSV template
  `customtx`.
- `OutputProvenance` makes the Organization, Device and Provenance of §2.2 to §2.7, and a revised document's own
  identifier and `replaces` (§3.7), from a record's facts: the same facts give the same bytes, so a rerun given
  the earlier output's facts sends it again unchanged (§3.2). The extensions' URLs are §7.1's. IDs are the first
  16 bytes of a SHA-256 over their parts, as the sets make theirs; nothing secret goes into them. The set's
  signature and its signer's whole key digest come from the signers the stage checked at start
  (`SetSignature.keyDigest`). Numbers that may pass R4's `integer` (sequence, offset, length) are `valueDecimal`.

**2026-12-06, the second part** (connector-stage, connector-record-stage and healthcare-data-transformer): every
FHIR R4 output now carries it.
- The record stage digests the set's own output, then lets the transform finish it (`RecordTransform.finishes`,
  `finish`): `same_output` and exact copies compare the set's output, not what is stored (§3.6). It gives the
  transform the lineage, cause, correction, the time made and, when the record's line has a revision past the
  first, the output at its place it would supersede (`StageRegistry.current`: its line, digest and kept facts).
- The registry keeps on each output's row (`stage_record.provenance`) what made its provenance: the record's facts
  in compact JSON and the ID of the stage's plan. The plan (build, set, digest, signer, signature, settings
  digest, source format, profile) is kept once, as a note in a new `stage_note` table under an ID made from it,
  not on every row.
- **An unchanged reprocess, even under a new set version, sends the earlier Device and Provenance byte for byte**
  (§3.2, CONF:1013; the user's choice, option A): when the earlier output has kept facts and the same digest, the
  stage makes the output again from those facts and the plan in their note. A changed output gets a new
  Provenance naming the earlier one as `revision`, its own document identifier and `replaces` (§3.7).
- An earlier output with no kept facts (made before provenance, or a row the reconciler rebuilt): if the new output
  is the same, it is treated as a first output; if it changed, `replaces` names the set's own identifier and no
  `revision` entity is added, as there is no earlier Provenance to name. If a plan's note is missing, the stage
  logs `transform.provenance_note_missing` and makes a new provenance.
- **A gold record's ID is made from the set's own output**, before the stage adds provenance, not from the stored
  bytes (DESIGN.md §7.3; the user's choice): the same document in two items keeps giving gold records the same ID,
  as before, though the stored bytes differ (`RecordBatchWriter.recordId`, given ahead by the record stage).

**`target`'s cost, measured 2026-12-06** (`ProvenanceTargetCostTest` in healthcare-data-transformer, run by hand
with `-Dsdh.measure.target=true`): the US Core set over the 18 test documents that map (mapping's, with the HL7
samples), on a workstation. The stage added 77,507 bytes to 624,102 (12.4%; the median document 20.2%, the largest
share 45.8%, in the smallest documents), of which the Provenance was 59,345 and `target` 32,320: 4.6% of what is
stored (median 5.1%, at most 6.1%), about 62 bytes a resource, 18 resources the median document and 119 the most.
One target instead would save 4.4% of what is stored. Compressed (gzip) the stage adds 17.3%, since the references'
UUIDs don't compress, though gold stores each record encrypted, so its bytes count as they are. Finishing an output
(parsing the Bundle, adding the three resources, writing it again) took 5.1 ms in all against 1,918 ms of mapping:
0.2% of the mapping's time at the median, 0.4% at most. **Kept as built:** one reference per resource, as decided
(§7), since the cost is small, proportional to the resources and not to their size. Measure again if a set makes far
more, smaller resources a document than the US Core set.

**2026-12-06, the definitions** (healthcare-data-transformer, `fhir-package/package/`): the package
`com.smiledigitalhealth.sdh` 0.1.0 for FHIR 4.0.1, as §7.1 decided: StructureDefinitions for `device-set-signature`
(on Device, `valueBase64Binary`), `provenance-agent-device` (on `Provenance.agent`, a Reference to a Device) and
`provenance-output-place` (on Provenance, complex: `item` uri, `generation` integer, `sequence`, `offset` and
`length` decimal, `line` string required; `cause` code, `run` uri and `correction-of` string optional; the slicing
closed, so no other part), and the CodeSystem and ValueSet `transform-cause` its `cause` is bound to. Each is
`active`, version 0.1.0, with a short narrative, under `CC0-1.0` (§7.1). `FhirPackageTest` (transform-stage, in the build; its second test
skipped without the kit's validator, which `-Pdist` downloads) checks that each URL the stage writes is defined there,
and runs the kit's HL7 validator (7.0.3), offline, with the package over the definitions and the stage's output for
one document as a first output, a reprocess and a correction: no error, other than for PDex's and US Core's
definitions, which the kit's packages don't hold (US Core's are the kit's and mapping's to check); and an output whose
place lacks `generation` is refused, naming the definition. Warnings left, on the stage's choices rather than the
definitions: the Device's identifiers have no `type`, and the `activity` code isn't in R4's example value set
(extensible). The same day, the release: the transform stage's `-Pdist` build packs the package as
`transform-stage/target/com.smiledigitalhealth.sdh-<version>.tgz` (the pom's `fhir-package.version`, which the test
holds equal to `package.json`'s), and `sign-release.sh` copies it to `target/release/`, signs it and verifies the
signature as it does the tarballs; `FhirPackageTest` validates with that file when it has been packed. Not yet done
(§7.2): the breaking-change check, hosting.

**2026-12-06, the item's digest** (DESIGN.md (hs)): carried from landing's summary row onto every stage's rows and
record messages, a correction and a resend included, and given to the Provenance as its second `source` entity and
kept in the output's facts (§2.5). An unchanged reprocess of an output made without it resends that output's
provenance as it was, without it (§3.2, option A). Tested in each stage and in `MappingTransformProvenanceTest`.

**2026-12-06, on the sandbox** (SANDBOX.md, "Checked"): every one of 7 gold Bundles carried the Device, the
operating Organization and the Provenance, its `target` every resource the set made and its content entity the
digest landing gave in the receipt; an unchanged reprocess at the transform stage stored the same Bundle byte for
byte; with provenance off the Bundles were as the set made them and the `hipaa` profile refused `provenance-off`;
on again, the provenance came back. A changed reprocess, under a copy of the set with one element added to the
Bundle, stored a new revision with its own Bundle identifier and Provenance, whose `revision` entity named the
first output's Provenance and whose Composition `replaces` named the first Bundle's identifier; both earlier
revisions were kept (§3.3, §3.7).

**2026-12-07, against the guides** (`ProvenanceConformanceTest`, transform-stage, run only when asked, as it needs
the network): `FhirPackageTest` checks the stage's output offline against base R4 and the product's package only,
setting aside every issue naming US Core or PDex, and its outputs claimed no profile. The new test makes the same
three outputs (first, reprocess, correction) with the source format and profile from the set's manifest, as the
stage takes them, so the Provenance claims US Core Provenance, and runs the HL7 validator (7.0.3) twice, with a
terminology server, failing on any error on a resource the stage added (the Provenance, its Organization and
Device); errors on what the set made are mapping's to check:

- **US Core 6.1.0 alone**, on copies without PDex's extension. PDex 2.2.0 depends on US Core 7.0.0, and once that
  is loaded, with PDex or fetched by the validator when it meets PDex's extension, an unversioned US Core claim
  resolves to 7.0.0: the first attempt checked everything against 7.0.0. The test fails if any other US Core is
  loaded. A Provenance with `recorded` removed is refused citing `us-core-provenance|6.1.0`, so the profile is
  applied.
- **PDex 2.2.0 alone**, on copies claiming no profile, for its `ProvenanceSourceFrom` extension.

Result: no error in either run. Warnings on the added resources, all on the stage's own choices: no narrative
(dom-6, best practice) on the Organization, Device and Provenance; the Device's identifiers have no `type`; the
`activity` code isn't in R4's example value set (extensible). Not done: PDex's own Provenance profile, which the
stage doesn't claim (§2.7).

**2026-12-06, the breaking-change check** (healthcare-data-transformer, `FhirPackageCompatibility`, tested by
`FhirPackageCompatibilityTest` in every build): each released package is kept, as signed, in
`fhir-package/released/<version>/package/`, and the package is compared with the highest release recorded below its
own version, so recording a release beside it still compares it with the one it followed. Definitions are matched by
URL, a StructureDefinition's differential elements by `id`. Refused: a definition removed; a changed `kind`, `type`,
`baseDefinition`, `derivation`, `fhirVersion` or `abstract`; a context removed; an element's minimum raised, maximum
lowered, a type removed, a fixed or pattern value added or changed, a binding made stronger or bound elsewhere, a
shorter `maxLength`, a new or changed constraint, slicing added, made closed or ordered or its discriminator
changed; a new required part or a new constraint on a part earlier outputs may have (one inside a new slice
excepted); a slice removed; a code removed from a CodeSystem or no longer in a ValueSet; a definition changed without
a higher `version`; a released version changed in place; a version lower than the last released; a definition
retired without a new major version. Any other difference, apart from wording, dates, status and the like, is
refused as unclassified, for a person to judge. Its tests change a copy of the package, as if 0.1.0 were released,
in each of these ways, and in the harmless ones (wording, a part made optional, a new optional slice, a new code, a
new context, a new definition), which pass. Nothing is recorded yet, as nothing is released: the first release
records 0.1.0. `sign-release.sh` refuses a release (`SDH_SIGNING_KEY` set) whose package, as a folder and as the
signed `.tgz`, isn't the recorded one file for file, and warns a test run (PROVENANCE-MAINTENANCE.md §4).

**2026-12-06, the hosting tooling** (healthcare-source-connectors, `provenance-site/` and
`scripts/provenance-site.py`; PROVENANCE-MAINTENANCE.md §3): the hosted content's source, kept in the repository,
append-only: each FHIR package as signed (`record-package`, refused unless it is the transformer's recorded release
file for file, or if that version is recorded differently), the vendor's set-signing keys with their status
history (`record-key`, `key-status`: forward only, a key file checked against its digest, never reused), a record
for each transformer release (`record-release`: the Device's version, package, images' digests, what changed) and
each standards set version (`record-set`: its digest from the transformer's `set-digest`, its signature checked with
an active published key). `build` renders, for the packages' canonical base, each definition (from the highest
package holding it) as FHIR JSON and as a page, the current package and every one with its signature, the keys,
and the release and set pages and indexes, deterministically, with `routes.json` for the host (JSON to an `Accept`
or `_format` asking for it, HTML otherwise); it refuses a source that drops a path published before or changes a
record (`published.json`, written by `build --publish`). `check` fetches every path and variant and compares each
with the build, byte for byte, and its content type. `sign-release.sh` prints the record steps after a release.
Tested by `scripts/provenance_site_test.py` (14 tests, on the transformer's own package recorded as released in a
throwaway folder): every definition, package, key and page built; the check passing against `serve`, a local host
following the routes, and naming a changed definition, a missing package and a missing path, and an unreachable
host; a package differing from the transformer's record or outside the base refused; a recorded package, record or
key never changed; a key's status only forward; a set's signature refused from an unknown, retired or wrong key.
Nothing is recorded yet, as nothing is released, and the release page's path is the release's version, not the
Device's whole version string (its build time is on the page).

**2026-12-06, the runbooks** ([PROVENANCE-RUNBOOKS.md](PROVENANCE-RUNBOOKS.md)): R1 release publishing, R2
set-signing key changes (new, retired, revoked on compromise, with every set it signed re-released as a new
version), R3 a failed hosted-content check (an incident: evidence, kind, exposure span, put right from the source)
and R4 a standards set version, each with its commands, expected output, checks, undo and escalation. Rehearsed on a
workstation with the transformer's jar and package, mapping's US Core set, openssl keys for the vault's and `serve`
for the host; every step but the vault's, the host's and the registry's ran as written. The rehearsal found that
the repository ignored `*.pem`, so a recorded key would have been left out of the commit (fixed), and four smaller
faults, fixed. The site also serves a package feed (`package-feed.xml`, RSS 2.0, an item per package version) for
the FHIR package registry, which crawls the feeds listed in FHIR/ig-registry's `package-feeds.json`; how a feed is
registered there was settled later the same day (below). Not built, and named in the runbooks' gaps: the vendor's set-signing key and
signing standards sets in the release (WSTL-SET-KIT.md §9 said the release did; corrected), and how buyers are
told (VENDOR-COMMITMENTS.md V4).

2026-12-06, **set signing in the release.** Decided: the set-signing key is a key of its own, never the release
key (one key, one purpose: a compromise of either leaves the other's signatures standing, each rotates on its own
schedule, and each can sit behind its own vault principal). `sign-release.sh` now ships each standards set
(`STANDARDS_SETS`, from the local Maven repository at the transformer's `mapping.version`) with its statement, its
signature by `SDH_SET_SIGNING_KEY` and the key's public half (`set-signers.pem`), which a buyer gives to
`render.sh`; it refuses a release without the set key, with one key for both, with a set key not recorded
active, or with a set version recorded with other content or another signer (`provenance-site.py set-status`).
Recorded keys now carry their purpose (`set-signing`). Tested as PROVENANCE-RUNBOOKS.md's Rehearsals say; the key
itself isn't created yet.

2026-12-06, **the base moved** to `https://www.smiledigitalhealth.com/fhir/sdh` (the user's choice, §7.1), while
nothing was released: the package's definitions and `package.json`, the stage's extension URLs
(`OutputProvenance.EXTENSIONS`), the site's tests and these documents. Package 0.1.0 keeps its version, as no
release recorded it.

2026-12-22, **package 0.2.0** (LOCKBOX.md LB7, DESIGN.md (kj)): the CodeSystem and ValueSet `restriction-basis`, the
bases of a person's restriction HL7 has no code for (`ontario-phipa`, `gdpr-18`, `gdpr-21`, `eu-ehds-8`,
`eu-ehds-10`, `consent-directive`), as a Consent's `policyRule` names them for the lockbox
(`RestrictionBasis.SYSTEM`). Additive, so a minor version: every definition moves to 0.2.0 with the package, and
`FhirPackageCompatibilityTest` now counts seven. Not yet released: it is packed, signed and hosted at the next release
as above.

2026-12-06, **the host** (healthcare-source-connectors, `deploy/aws/provenance-site.sh` and
`deploy/aws/terraform/provenance-site/`): S3 behind CloudFront on the proof of concept's AWS account, its own
Terraform layer that `poc.sh` never touches, for cents a month. The origin bucket is private (CloudFront's origin
access control only, TLS only), versioned, with every earlier version kept 400 days; access logs 400 days in a
bucket of their own. A CloudFront Function applies the site's rule (JSON or HTML per path, by `Accept` or
`_format`; `404` outside `/fhir/sdh`) and adds `Vary: Accept`, so a cache in front keeps the two apart;
`provenance-site.py host-plan` refuses a build it wouldn't serve as `routes.json` says, and `test-function` asks
CloudFront's TestFunction about every path. The deployer got a policy of its own for it (`sdh-poc-deployer-site`,
iam/README.md). The host found that `_format=application/fhir+json` sent unencoded was answered with HTML by
`serve` and `check` (the `+` read as a space); fixed in both. R1 steps 6 and 7 and R3 rehearsed on it
(PROVENANCE-RUNBOOKS.md, Rehearsals). A CloudTrail trail of its own then records every write and delete of a site
file, with who made it and from where (S3 data events, writes only, log file validation on), which
`provenance-site.sh writes` lists and validates, for R3 step 3. Until the vendor's CI runs the check on a schedule,
a stand-in does (`terraform/provenance-site/check.tf`): an hourly Lambda compares every path and variant served
with the digests of the build last deployed, using `provenance-site.py`'s own check, and a failed run, or three
hours without one, sets off an alarm that emails the topic's subscribers; a tampered file in the bucket was caught
on the next run and alarmed within a minute.

2026-12-06, **the registry** (PROVENANCE-RUNBOOKS.md, Gaps 2): a feed is registered by a pull request to
FHIR/ig-registry's `package-feeds.json`, with a `package-restrictions` entry reserving `com.smiledigitalhealth.*`
to this feed; the feed's `fhir:kind` is now the package's own type, `Conformance`, as fhir.org's feed lists
definition packages that aren't guides; the registry's feed-check read the hosted feed with no complaint but the
canonical address's `404`. The registry also checks publishers' signatures in its own form, the HL7 IG
Publisher's: a Sigstore bundle beside the package (`package.tgz.sigstore.json`, ECDSA P-256 over an in-toto
statement naming the package and its sha512), linked by `fhir:signature`, against keys the feed's entry lists.
`sign-release.sh` now makes it with the release key, through cosign as the rest, and checks it as the registry
does (`provenance-site.py package-statement`, `package-bundle`, `package-verify`); the site records it beside the
package, serves it and links it from the feed; the entry lists the release key with `"required": true`, so the
crawler refuses a version the key didn't sign. The registry's feed-check, given a throwaway key, confirmed a bundle
made so on the host and rejected it with another key.

**Next:** the corporate site's Cloudflare routing `/fhir/*` to the host (§7.2); and creating the vendor's
set-signing key in the vault (PROVENANCE-RUNBOOKS.md R2.1).

## 8. Sources

- US Core 6.1.0: Basic Provenance (`basic-provenance.html`), US Core Provenance profile. US Core 7.0.0 Basic
  Provenance; the 10.0.0 ballot build (`build.fhir.org/ig/HL7/US-Core`).
- HL7 Guidance: Basic Provenance for C-CDA and FHIR, Release 1 – US Realm (June 2020): read in full from the
  user's licensed copy; product brief 531.
- Da Vinci PDex 2.2.0: PDex Provenance profile, `ProvenanceSourceFrom`, `ProvenancePayerSourceFormat` (and the
  2.2.1 CI build).
- W3C PROV-DM and PROV-CONSTRAINTS (Recommendations, 2013-04-30).
- FHIR R4: Provenance, its entity-role and activity-type value sets, Resource, HTTP, References, Bundle, Composition,
  Documents (`documents.html`), the document-relationship-type value set, DocumentReference, Device;
  `iso-21089-lifecycle` code system. FHIR R5 (5.0.0) Provenance (§1.3).
- 45 CFR §§ 164.304, 164.306, 164.308, 164.312, 164.316, 164.526, 164.530; 42 U.S.C. 17931, 17932, 17935;
  68 FR 8334 (2003); 90 FR 898 (2025, proposed).
- HL7 C-CDA on FHIR 2.0.0 (STU 2): mapping index and general and structural guidance (`mappingGuidance.html`),
  and its CI build.
- RFC 6920 (Naming Things with Hashes).
- In this repository: STAGES.md §15.5a, §15.8; DESIGN.md (dg), (ff), (fz), (hp); HIPAA.md §3; UPGRADES.md;
  WSTL-SET-KIT.md; KNOWN-GAPS.md §5.
