# The WSTL set kit: making, checking and handing over a mapping

Status: **Design, for review, 2026-11-29.** The set sandbox (§3), the CSV path (§12, step 3; §14), the kit image
and archive, and the guide (§12, step 4) are built; vendor-signed standards sets and the other input shapes aren't. What §1 says was decided with the user
on 2026-11-29; the rest is proposed. It closes the transform stage README's "no kit for writing, packaging and
testing one is provided yet" (its "Your own sets"), and adds to STAGES.md §17.10.2, the WSTL set at run time.

## 1. What is decided

1. **Who uses it.** Buyers' staff and our delivery teams. Delivery teams aren't developers and can't reach the
   engineering repositories, so everything they need ships in the product: the tool in the transform stage's
   image and distribution, and its guide with it, with no links into the repositories.
2. **What they make.** Mostly sets for proprietary or customer-specific inputs, such as a customer's CSV extract.
   The input isn't fixed, and neither is the output: a buyer in Australia makes AU Core, one in the EU an EU
   profile, one in the US US Core. Standards-based sets (C-CDA to US Core 6.1, one standard to another) stay with
   the engineering and standards teams; changing them in the field invites quality problems.
3. **Whistle is the language.** A declarative spec would grow into a worse Whistle as inputs and profiles vary, so
   sets are written in WSTL, with a shared helper library and templates to start from (§6). One convention stays
   declarative: code tables are data files, not code (§5).
4. **Guardrails, not limits.** The likely failure of a set written in the field isn't a crash but a field silently
   left out, which breaks the rule that no data is lost or replaced without notice. The kit's check holds the
   line (§4.3): coverage, validation against the buyer's chosen profile, determinism, enough cases, and a report
   the reviewer signs.
5. **Handed over, not pushed.** The kit makes one bundle (§7); the deployer verifies it and deploys it as today
   (`render.sh`, an immutable ConfigMap and the pin, or GitOps). There is no operation that puts a set into a
   running pipeline: a new set stays a reviewed change of the Deployment, which `kubectl rollout undo` takes back
   with the set, and whoever makes or approves a set isn't whoever deploys it.

## 2. The pieces

| Piece | Where it is built | What it is |
|---|---|---|
| The set sandbox | transform stage | a set reads only its own files and loads only the plugins allowed (§3); built 2026-11-29 |
| `wstl-set` | transform stage (its image and distribution) | the tool: `new`, `add-case`, `check`, `accept`, `sign`, `bundle`, `verify`, `guide` (§4); built 2026-11-29 |
| Helper library and templates | mapping, as an artifact the transform stage bundles | dates, identifiers, references, code-table lookup, failures that quote no values; a small working set per input kind (§6); the CSV template built 2026-11-29 (§14) |
| Generic input shapes | the convert stage (`connector-core`) | delimited, schemaless XML and pass-through JSON as record JSON a set can read (§8) |
| Vendor-signed standards sets | the release (`sign-release.sh`) | each standards set signed with the vendor's set key (§9) |
| `render.sh` takes a bundle | `deploy/reference/k8s/` | `WSTL_BUNDLE=` instead of `WSTL_SET` and `WSTL_DIGEST` (§7); built 2026-11-29 |
| The guide | the transform stage's distribution, printed by `wstl-set guide` | for delivery teams: a Whistle primer around the helpers, the process from change ticket to handover, the codes `check` gives; built 2026-11-29 (§14) |
| Editor support | healthcare-data-harmonization's Whistle language server | later: an editor plugin that shows errors as they are typed (§11) |

The repositories' direction holds (healthcare-data-harmonization depends on neither; mapping on both; the
transformer on mapping): the helpers and templates are WSTL in mapping, packed as an artifact as the US Core set
is, and the transform stage bundles them, as it bundles the US Core set for its tests today. `wstl-set` is in the
transform stage so that it loads, digests and signs a set with the stage's own code (`WstlSet`, `SetDigest`,
`SetSignature`): what the kit passes, the stage loads, and the two can't drift.

## 3. The set sandbox

**Built 2026-11-29** (DESIGN.md (gn)), in the transform stage: `SetSandbox`, used by `WstlSet` for every set it
loads, so by the stage and its operator commands alike. No change to the Whistle runtime was needed: its built-ins
plugin already takes a configuration (`BuiltinsConfig`) for the file built-ins, the clock, random IDs and the plugins
a set may import, and the stage gives it a subclass of that plugin with its own loaders and targets.

A set is code that runs with the transform stage's privileges. Until then nothing limited what it reached, which was
acceptable while engineering wrote every set and isn't once sets are written in the field:

- **Files.** Imports and Whistle's file built-ins (`loadJson`, `loadText`, `listFiles`, `fileExists`, in the
  runtime's `FileFns`) reached any path: the `file` loader's root is `/`, and `listFiles` and `fileExists` look at
  the file system directly. A set could read the stage's keys under `/etc/sdh/keys`, or its settings, and write
  what it read into gold; an import of a file that isn't WSTL could put its text into the transpiler's message.
- **Plugins.** `import "class://…"` loaded any plugin class on the stage's class path.
- **Time and chance.** `currentTime`, `timed` and `uuid` make a set's output differ run to run, which the stage
  finds only afterwards (`record.conflict`, reprocess `different`).
- **The debug target.** `Debug(): …` writes a value, a record's, to the log.

For every set, now:

1. **Files inside the set's folder only.** The `file` loader resolves a path, links followed, and refuses one that
   leaves the set's folder (or the folder the `.tar.gz` was unpacked to): `..`, an absolute path, or a link. The
   load stops, `transform.set_not_loaded` with "… reads <path>, which is outside the set": the path is the set's
   own text, and nothing outside is read. A link in a folder set is refused even before that, as the digest takes
   files and folders only, and a `.tar.gz` holding one isn't unpacked.
2. **No file built-ins.** `loadJson`, `loadText`, `listFiles` and `fileExists` aren't given to a set at all; a call
   to one fails the record. Code tables (§5) will be read through the kit's lookup helper, inside the set.
3. **Plugins from an allow-list.** A set may import only the runtime's data checks (`CheckPlugin`, which the US Core
   set uses) and code tables (`TablesPlugin`, §14, since 2026-11-29). Any other `class://` import stops the load,
   before its class is looked up, naming the plugin (the set's own text).
4. **No clock, chance or debug target.** A call to `currentTime`, `timed` or `uuid` fails the record
   (`TRANSFORM_FAILED`, logged `transform.mapping_failed … refused=clock` or `refused=uuid`); `Debug()` isn't
   there, so it fails the record and logs nothing. The runtime finds a function when it is called, not when the
   set loads, so these can't stop the load; `wstl-set check` finds them with the set's cases (§4.3, step 4), before
   any record is taken. A set that needs a timestamp takes the record's own.
5. **Under every profile.** The sandbox isn't a setting: the US Core set meets it, and a set that doesn't is a set
   to fix.

Tests: `SetSandboxTest` in the transform stage. Each refusal is shown beside a control run with the runtime's
built-ins unlimited, so the test proves the WSTL it refuses works without the sandbox.

## 4. The tool

### 4.1 How it is run

From the kit's signed image (§11, question 2, built 2026-11-29), with no network, as yourself, and the workspace
the only thing mounted:

```sh
docker run --rm --network none --user "$(id -u):$(id -g)" -v "$PWD:/work" -w /work <wstl-set-kit image@digest> check
```

or from the kit archive (`bin/wstl-set`, Java 25 on the PATH). The image needs no Java on the laptop and is
verified with the release (the transform stage's README, "Verify what you received"); the guide gives a launcher
script for each, so that a delivery team types `wstl-set check`. `--user` matters: the image's own user (10001)
can't write a workspace the person owns. Mount the workspace's folder itself (`-v "$PWD:/work"`): an empty named
volume takes the image's `/work`, owned by 10001.

### 4.2 The workspace

```
my-set/
  wstl-set.json        name, version, reads, makes (as STAGES.md §17.10.2); facility and
                       patients, optional (§6; CSV-PRIVACY.md §8)
  main.wstl            the entry point, and any files it imports
  tables/              code tables, CSV (§5)
  cases/<name>/        one per case: input.json (record JSON, as add-case makes it), expected.json, source name
  kit.json             what check needs that isn't the set's: the profile packages, the least number of cases
  out/                 what check writes: outputs, report.txt, the packed set; never packed into the set
```

Only `wstl-set.json`, the `.wstl` files and `tables/` go into the set; `cases/`, `kit.json` and `out/` stay in the
workspace.

### 4.3 The commands

| Command | What it does |
|---|---|
| `new <folder> --input <kind> --makes <name>` | a workspace from a template for that input kind (`csv-row/2`, `parquet-row/1`, and the shapes of §8), with a starting manifest and one case |
| `add-case <source file> [--name n]` | converts a synthetic source file with the pipeline's own converter (`RecordConverter`, in the image through `connector-runtime`), with the intake's options (header, separator), into the record JSON the set reads, one case per record, and saves today's output as the expected result |
| `check` | everything, in one go, in the order below; ends PASSED or FAILED and writes `out/report.txt` |
| `accept [case …]` | takes the current outputs as the expected ones, after someone has looked at the differences `check` listed |
| `sign --key <pem>` | signs the digest line `check` printed (what the stage checks, `SetSignature`); a key in a KMS uses cosign, as the transform README says |
| `bundle` | `out/<name>-<version>.wstlset` (§7), once `check` has passed on the files as they are now |
| `verify <bundle> --signers <pem>` | for the deployer: the archive matches its digest, the signature is by one of the signers, the report says PASSED for this digest |
| `guide` | prints the guide |

`check`, in order, stopping at the first step that fails:

1. **The manifest:** strict JSON, the four fields, as the stage reads it (`WstlSet.readManifest`).
2. **The load:** the set loads as the stage loads it, inside the sandbox (§3). A WSTL error gives its file, line and
   column, in plain words, and a code the guide explains.
3. **The code tables** (§5): each well formed; each code in its target system, where the profile package has the
   value set.
4. **The cases:** every case maps; its output matches `expected.json`, or the difference is listed, by JSON path,
   with no values. At least the number of cases `kit.json` asks for (the template's default: ten).
5. **Determinism:** every case is mapped twice, by two engines; any difference fails it.
6. **Coverage:** every input field that no case's mapping read, by path (a CSV column by its header or position).
   Each must be read, or named in `kit.json`'s `unmapped`, with why: a dropped column is then a decision on the
   record, not an accident. A field only tested, in a condition or a comparison, passes with a note
   (`coverage.field_tested`) for the reviewer. How it is found, and its limits, is §11, question 1.
   First, every case's header must have its columns in the same places (`case.columns_differ`); the report then gives
   the split stage's `csv.columns` for the extract (built 2026-12-30, DESIGN.md (ls); CSV-PRIVACY.md P1).
7. **Privacy** (built 2026-12-30, DESIGN.md (lr); CSV-PRIVACY.md P2 to P5): `kit.json`'s `privacy` says which column
   holds the patient's identifier, each kind of label and the facility, or why none does, what an empty cell means,
   and who decided. The check tries it on the cases: every Patient has an identifier with its system; what each named
   column gives is gone from the output when its cell is emptied; and the row then fails, or not, as decided. The
   decisions are in the report. A new workspace names no one, so it fails until someone has decided.
8. **Validation:** every output validated against the profile the buyer chose, from the implementation guide
   packages `kit.json` names (`.tgz` files in the workspace, so no network: AU Core, an EU profile, US Core), with
   the HL7 validator. Errors fail the check, as US Core errors do in mapping's own build; warnings are listed.
9. **The pack:** the set packed reproducibly (entries sorted, times, owners and modes fixed, gzip with no time or
   name), so the same files always give the same bytes and the same digest; the digest line printed. Over 1 MiB is
   a warning: a ConfigMap holds no more (§10).

**Messages.** One line each: the file and line, what is wrong in plain words, what to do, and a code the guide's
table explains (`set.import_not_allowed`, `case.output_differs`, `coverage.field_unread` and so on). No message or
report quotes an input's or output's value, the same rule as the stage's issues: cases are synthetic, but the habit
is what is taught.

## 5. Code tables

Most changes in the field are local codes to standard ones, and they change more often than the mapping does. They
are CSV files in `tables/`, one per table, with a header naming its columns: the local code, and the system, code
and display it maps to. A set reads them through the helpers' lookup (§6), which loads each table once, at the
set's load, not per record. A code that isn't in its table is a failure the set raises, by code, quoting nothing;
never a guess or a pass-through, as no data may be replaced without notice.

A table edit is then a reviewed data change, which `check` tests row by row, and the mapping's logic doesn't
change.

## 6. The helper library and templates

Engineering owns and versions both, in mapping; the transform stage bundles a version of each, and `new` copies the
templates' files into a workspace. A set imports the helpers by name; they are on the sandbox's allow-list.

- **Dates and times:** parsing a local format into FHIR's, with the format named once in the set, and a failure
  for a value that doesn't parse.
- **Identifiers and references:** resource IDs as hashes of content (so a set is deterministic, as the US Core set
  is), and references between the resources a record makes (a row's Observation to its Patient, by the MRN).
- **Code-table lookup** (§5).
- **Failures:** raising a data check's failure with a code and the input's position, quoting no value (the
  runtime's `CheckPlugin`, which the stage already reads). Each check names a stable rule ID
  (`check::ruleError("LAB-1", ...)`; the helpers' own are `KIT-1` to `KIT-9`), which the set's `rules.json` lists
  with a summary; a pipeline keeps the rule ID, severity and position of an issue, never its message, and `check`
  fails a set whose checks and catalogue disagree (`rules.disagree`; built 2026-12-13, DESIGN.md (im)).

The templates are FHIR R4 sets, one per input kind, not tied to one country's profile: a working set with cases
that `check` passes, which a delivery team changes rather than starts from nothing.

**Facilities** (DS4P-TAGGING.md §5.2, built 2026-12-21, DESIGN.md (jy)): a buyer may give one facility of a feed
security labels of its own, such as a behavioural health clinic within a regional feed, told by its organization's
identifier. The transform stage reads that identifier from the set's output, never from the source, so a set that
can tell it says where in its manifest: `"facility": "managing-organization"` for a set with no Composition, such
as a CSV set, which maps the extract's facility column to the Patient's managing organization. With the field, the
stage reads the identifiers of that Organization; without it, an intake whose facilities are told by organization
doesn't start, as their records would go without their labels. For the template, with the column at position 10:

```
def FacilityId(row) kit::Field(row, 10)
def FacilityIdAt(row) kit::At(row, 10, "facility")
def FacilitySystem() "urn:oid:2.999.1.2"

entry: arrayOf(kit::Entry(Patient($root)), kit::Entry(Facility($root)), kit::Entry(Result($root)))

def Facility(row) {
  resourceType: "Organization"
  id: kit::Id("Organization", FacilityId(row))
  identifier[]: {
    system: FacilitySystem()
    value: kit::Required(FacilityId(row), FacilityIdAt(row))
  }
}
```

and, in `Patient`, `managingOrganization: kit::Ref("Organization", FacilityId(row))`. The column is then read, so
coverage passes, and the system and value are what the buyer's setting names (`sdh.labels.intakes.<intake>.
facilities[n].organization`). The template doesn't map a facility: its sample extract has no such column.

**A row's own labels** (DS4P-TAGGING.md T8, built 2026-12-21, DESIGN.md (ka)): an extract that marks its own rows,
such as a column holding `R` for a restricted result, or a sensitivity or policy code, keeps those markings. The
helpers `kit::Confidentiality`, `kit::Sensitivity` and `kit::Policy` each turn one column's code into an entry of
a resource's `meta.security`; an empty column gives none. Give every resource the row makes the same labels:

```
def LabelsOf(row) {
  security[]: kit::Confidentiality(kit::Field(row, 11), kit::At(row, 11, "confidentiality"))
  security[]: kit::Sensitivity(kit::Field(row, 12), kit::At(row, 12, "sensitivity"))
  security[]: kit::Policy(kit::Field(row, 13), kit::At(row, 13, "policy"))
}
```

and `meta: LabelsOf(row)` in `Patient` and in `Result`. A code outside the lists the stage checks against
(`hl7.terminology.r4#5.0.0`, DS4P-TAGGING.md T6) fails the row, quoting no value: `KIT-6` for confidentiality
(only `U`, `L`, `M`, `N`, `R`, `V`), `KIT-7` for sensitivity, `KIT-8` for policy, and `KIT-9` for
`kit::Handling`, which can block a row (CSV-PRIVACY.md P3); the template's `rules.json`
lists all three, so a set made from it needs no change to use them. One code a column; an extract with two
sensitivity codes a row maps two columns. The transform stage then applies the intake's floor over them (§5.3 of
DS4P-TAGGING.md): a row's codes are kept, and its confidentiality is raised to the floor's if lower, so a column
can add to what the buyer configured but never take away. A local code (`restricted`, `Y`) goes through a code
table (§5) to the HL7 code first. The template maps none: its sample extract has no such columns.

**Trying it.** Give the set a case of labelled rows (`add-case` on a synthetic extract with the columns filled, one
row with each code the sender uses and one with them empty), look at each `expected.json`'s `meta.security`, and
`accept` it; `check` then keeps the labels as they are. The sandbox's CSV pipeline runs a set made from the template
this way (`scripts/csv-labels-set.py`: the three columns after the template's ten, on the Patient and each
Observation), and `labels-check` follows its rows through split, convert and transform to gold, with a Part 2
facility told by the folder the files land from (SANDBOX.md, "Checked"). The columns are the sender's own
markings: a buyer who knows a whole sender, or one folder of its files, is a Part 2 program or a specialty source
declares that in the stages' settings instead (CONFIGURATION.md, "Setting security labels"), and every row from it
is labelled whether or not the extract has the columns.

## 7. The handover bundle

`bundle` writes one file, `<name>-<version>.wstlset`, a tar holding:

| File | What it is |
|---|---|
| `set.tar.gz` | the set, as `check` packed it |
| `set.digest` | the line `set-digest` prints for it, which the stage pins or checks the signature against |
| `set.sig` | the reviewer's signature over `set.digest`, when signed |
| `report.txt` | the cases, coverage and its `unmapped` reasons, validation, the kit's and the stage's versions, who checked |

It goes into the change ticket and to the deployer. The deployer runs `verify`, then `render.sh` with
`WSTL_BUNDLE=<file>`, which fills in what `WSTL_SET` and `WSTL_DIGEST` give today, and, with `WSTL_SIGNERS`, the
signature and the reviewers' public keys, so the pipeline itself refuses a set no reviewer signed (built
2026-11-29, DESIGN.md (gr)). Nobody copies a digest by hand.

## 8. Inputs a set can read

A set reads what the convert stage stores: today `csv-row/2`, `parquet-row/1`, `ccda/2`, `x12/1`, `edifact/1`.
Delimited, XML and FHIR are stored as split with no mapping (DESIGN.md §6.4), so a set can't read
a proprietary XML or JSON feed. Three shapes, built in `connector-core`, close that:

- **Delimited:** `csv-row/2` with the intake's separator, quote and escape, for pipe- or tab-delimited files.
- **Schemaless XML:** each element, attribute and text as JSON, with each element's line and column, as `ccda/2`
  has them, but bound to no schema.
- **JSON as it came:** a proprietary JSON record passed on as record JSON, checked as JSON only.

Each is a converter change, versioned (a new mapping name), with its own tests, before a template for it is
offered.

## 9. Standards sets

The release signs each standards set it ships with the vendor's set-signing key, a key of its own and never the
release key (`sign-release.sh`, `SDH_SET_SIGNING_KEY`; PROVENANCE-RUNBOOKS.md R2, R4), and gives its public key
with the release (`set-signers.pem`), beside each set, its statement and its signature. The key itself isn't
created yet (PROVENANCE-RUNBOOKS.md, Gaps 3): until it is, only a test run signs sets, with a throwaway key.
Each pipeline accepts the signer that fits it (`sdh.transform.wstl-signers`): a C-CDA pipeline only the vendor's
key; a pipeline of a customer's CSV only the buyer's reviewer's key. A set changed in the field then can't take a
standards set's place: its signature isn't the vendor's. `new` offers templates for custom inputs only.

**Provenance** (2026-12-05): a set maps authorship from its source and nothing of the transformation, which the
transform stage is to add (TRANSFORM-PROVENANCE.md §2.8). The guide's section 7.8 tells set authors, by profile
(US Core, AU Core, HL7 Europe, others), with a pointer from the CSV template; the mapping repository's README tells
engineers adding a standards set. What the vendor and a buyer maintain afterwards (keys, pages, definitions;
a buyer's reviewers' keys for its readers) is in PROVENANCE-MAINTENANCE.md.

## 10. Data safety

- **Synthetic or de-identified cases only.** The kit can't tell PHI from synthetic data; the guide says cases are
  made from synthetic files, and which machines the kit may be run on when a customer's de-identified data is used.
- **No network, one folder.** Run as §4.1, the container has no network and sees only the workspace; it writes
  only to `out/`.
- **The reviewer signs.** Whoever made the change doesn't sign it (the guide, and UPGRADES.md §3.4).

## 11. Open questions

1. **Coverage: answered 2026-11-29, it works with no runtime change** (DESIGN.md (go)). A trial in the transform
   stage's tests (`ReadTracking`, `ReadTrackingTest`) wraps a record's input so that each value is noted when the
   mapping takes its text, number or truth, compares it, or makes text of it (`strFmt` and `strJoin` do so through
   `toString`). A copy stays tracked, so a value copied into the output is read when the output is written. The
   runtime reads data only through its interfaces (`Container`, `Array`, `Primitive`), so the wrappers need no
   hook. Over the 17 synthetic C-CDA documents the US Core set maps, tracking changed no output, byte for byte,
   and cost nothing measurable (2.1 s against 2.4 s untracked). Of 30,914 values, 3,222 outside the converter's
   positions (`#line`, `#col`) were never read, under 793 paths: mostly the structure's own codes (`classCode`,
   `moodCode`, template extensions) and the narrative's layout (`width`, `border`), but also, for example, a
   concern act's own code and `effectiveTime`. Those are for the standards team to confirm as meant; the kit's
   report would list them the same way. Three limits, which the guide must say:
   - **A field only tested** (`if $root[1] then …`) is counted apart since 2026-12-08 (DEBUG-ACCESS.md §13.13):
     the kit passes it with a note, `coverage.field_tested`, as a code translated by conditions is only tested yet
     in the output. Until then it counted as read. A function that tests a value's text (`matchesRegex`) still
     reads it.
   - **A value used only as a key** (its hash, as `unique` uses it) is counted as keyed, not read.
   - **Converter metadata** (`#line`, `#col`) is left out of the report, and `unmapped` takes general paths, with
     `[*]` for every index, so a column or element is decided once, not per row.

   The trial is test code; `wstl-set check` takes it into the stage's code when it is built.
2. **The HL7 validator: decided 2026-11-29, a separate kit image** (DESIGN.md (gr)). The validator (Apache-2.0,
   about 150 MB) stays out of the stage's image, which every pipeline pod runs and which never uses it, so it
   adds neither size nor exposure there. The kit image is built `FROM` the stage's image by digest, in the same
   release, so `check` loads sets with the stage's own code; it adds the validator and sets `WSTL_SET_VALIDATOR`,
   and is signed, scanned and verified with the release like the stage. Its costs: one more image a release, and
   the validator's own vulnerabilities to patch in it. For machines without a container runtime, a kit archive
   holds `bin/wstl-set` and the validator beside the stage's distribution. **Built 2026-11-29** (DESIGN.md (gs)):
   - **Offline, always the same.** The validator, run with no network, still needs the FHIR base specification
     and terminology, and asks the package servers for the latest terminology and extensions, so on a networked
     machine its result could change as HL7 publishes. The kit pins the seven packages it needs (R4 core 4.0.1,
     `hl7.terminology` 7.5.0, R4 6.2.0 and R5 7.5.0, `hl7.fhir.uv.extensions` 5.4.1 and R4 5.2.0,
     `hl7.fhir.xver-extensions` 0.1.0; all CC0-1.0), each from packages.fhir.org by version and checked by SHA-256
     as the validator is, and runs the validator with `-no-http-access` and a package cache of its own
     (`PackageCache`, in `out/fhir`, about 300 MB a workspace, made again only when its packages change). The same
     result came with the network up or cut off.
   - **A profile's packages bring their dependencies.** US Core 6.1 alone needs nine others (VSAC and PHIN VADS
     among them). Every `.tgz` in the workspace's `packages/` goes into the cache, and `kit.json` names only the
     profiles' ones; `check` lists, before the validator runs, every dependency no package gives
     (`validation.package_missing`), and refuses an archive with a link or a path that leaves its folder.
   - **What ships.** `wstl-set-kit-<version>.tar.gz` (`-Pdist`; about 420 MB: the stage's JAR, the validator, the
     packages, the kit image's Dockerfile, notices in `legal/THIRD-PARTY-KIT.txt`), and the image
     `wstl-set-kit` (`build-image.sh <stage> kit`), the stage's image plus 236 MB, with `wstl-set` as its
     command. `sign-release.sh` builds the image from the stage's image by the digest it just pushed, then pushes,
     scans, signs and attests it and signs the tarball, as the others (untried: no release run since).
   - **Tried:** the image in the sdh-it VM with `--network none`, a read-only root, `--user 4321:4321` and a
     bind-mounted workspace: `new`, then `check`, passed all eight steps in 8 s, every file the user's; the archive
     the same, offline with an empty home. A full US Core 6.1 validation is untried: three of its dependencies
     weren't at hand.
3. **Sets over 1 MiB**, which a ConfigMap can't hold: published as an OCI artifact by digest and pulled by an init
   container, later; a row in KNOWN-GAPS until then.
4. **Laptops without a container runtime** (some delivery teams' Windows machines): the distribution needs Java 25;
   whether to ship one with a Java runtime inside.
5. **Editor support:** shipping the Whistle language server as an editor plugin, after the CSV path works.

## 12. Order of building

1. The sandbox (§3), with its tests; the US Core set still loads and maps as before. **Built 2026-11-29.**
2. Coverage, tried in the runtime (§11, question 1). **Done 2026-11-29:** it works with no runtime change.
3. The CSV path end to end: the helpers and the CSV template, `new`, `add-case`, `check` (with coverage and
   validation against a supplied package), `accept`, `sign`, `bundle`, `verify`, and `render.sh` taking a bundle.
   **Built 2026-11-29** (DESIGN.md (gp)); §14 says how it differs from the design above.
4. The kit image and archive (§11, question 2), the guide, and the changes to the transform README's "Your own
   sets", UPGRADES.md §3.4 and INSTALL-AWS.md. **Built 2026-11-29** (DESIGN.md (gs), (gt)).
5. Vendor-signed standards sets in the release.
6. The other input shapes (§8), each with its template.
7. Editor support.

## 13. Tests

- The sandbox (built): a set reading outside its folder, through a link, or importing a plugin not allowed, fails
  to load; one calling `currentTime`, `uuid`, a file built-in or `Debug()` fails the record; the US Core set loads
  and maps as before.
- Packing: the same files give the same bytes, whatever their times, owners or order on disk; the digest `check`
  prints is what `set-digest` prints for the packed set.
- `check`: each step's refusal, with its code; a set using a UUID fails determinism; a column no case reads fails
  coverage unless it is in `unmapped`; a case's difference is listed by path with no values.
- `verify`: a bundle whose archive, digest, signature or report doesn't match is refused.
- `render.sh` with a bundle renders what it renders today with `WSTL_SET` and `WSTL_DIGEST`
  (`ReferenceManifestsTest`).
- The CSV template passes `check` as shipped, in the build.

## 14. What step 3 built

**Built 2026-11-29** (DESIGN.md (gp)), across three repositories:

- **The Whistle runtime** (healthcare-data-harmonization): a code-table plugin, `TablesPlugin`
  (`class://com.sdh.healthcare.whistle.tables.TablesPlugin`). A set imports each table as a file
  (`import "./tables/sex.csv"`, after the plugin's import); the table is read once, at the load, and named by its
  file. `tables::lookup(table, code)` gives the coding or nothing; `tables::coding(table, code, where)` raises a
  data check's error naming the table, not the code. A table is UTF-8 CSV with the header `local,system,code,display`
  exactly; a repeated local code, an empty local code, system or code, or a malformed line stops the load, by line
  number, quoting nothing. The sandbox (§3) allows it beside `CheckPlugin`.
- **mapping**: the module `wstl-set-templates`, a jar of the templates as class-path resources, which the transform
  stage carries. Its one template, `csv-row`, is a laboratory results extract as a FHIR R4 collection Bundle of a
  Patient and an Observation, with three tables, a synthetic source of ten rows and its ten cases. Its own test
  checks that each template's `index.txt` lists its files and that each case maps as expected.
- **The transform stage**: `wstl-set`, as `bin/wstl-set` and the image's `wstl-set` argument, in
  `com.sdh.healthcare.transform.kit`. `ReadTracking` moved from the tests into it. `WstlSetToolTest` (6) runs the
  template through every command, with a stand-in for the validator.
- **The connectors**: `render.sh` takes `WSTL_BUNDLE=<file>`, refuses it beside `WSTL_SET` or `WSTL_DIGEST`, and
  refuses a bundle holding anything but its four files. With `WSTL_SIGNERS` (DESIGN.md (gr)) it puts the bundle's
  signature and the reviewers' public keys in the set's ConfigMap and gives them to the transform stage and its
  control API (`sdh.transform.wstl-signature`, `sdh.transform.wstl-signers`), so a pod refuses at start a set no
  reviewer signed; it refuses an unsigned bundle then, a signature with no signers, and a signers' file holding a
  private key. Without `WSTL_SIGNERS` the set is pinned by its digest only, and it says so
  (`ReferenceManifestsTest`, 11).

Where it differs from §4 to §7:

1. **The helpers are copied, not imported by name.** `new` copies the template's `lib/kit.wstl` (package `kit`:
   `Required`, `Date`, `DateTime` to UTC from a named offset, `Decimal`, which warns when trailing zeros would be
   lost, hash-based `Id`, `Ref`, `Entry`) into the workspace, and it is packed with the set. The set then needs
   nothing outside its own files, so the sandbox needed no exception, and the digest covers the helpers it was
   checked with. A fix to the helpers reaches a set only when its workspace takes the new copy.
2. **Code-table lookup is a runtime plugin**, not WSTL: reading CSV once at the load needs Java.
3. **The steps' order:** the manifest (and that it reads the intake's mapping), the code tables, the load, the cases,
   determinism, coverage, validation, the pack. A step that fails stops the check, except that every case is mapped
   and each difference listed, at most 20 a case. The values in the code tables aren't checked against the profile's
   value sets: validation of the outputs finds a code its value set doesn't hold.
4. **The workspace** also has `sources/`, the synthetic files cases are made from, and each case a `case.json`
   (its source, its record and the source's header), so coverage names a column `column N (header)`.
5. **Validation runs the HL7 validator's JAR** (`--validator <jar>`, or `WSTL_SET_VALIDATOR`; the kit's image and
   archive set it), offline (`-tx n/a`, `-no-http-access`, the kit's packages and the workspace's, §11 question
   2), its whole output in `out/validation.log` and its findings in the report by expression and message id, not
   its text, which can quote values. `check --no-validation` runs the rest; its report says `NOT VALIDATED`, and
   `sign` and `bundle` refuse it.
6. **The report isn't signed.** The signature is over the digest line, as the stage checks it; `verify` checks that
   the bundle's report passed for that digest, but text added to the report isn't caught. The digest and signature
   are what is trusted; the report is the reviewer's record.
7. **`extract`**, for `render.sh` and the deployer: writes one of the bundle's files out, after `verify`.
8. **Determinism is tested through a seam.** No WSTL found that the sandbox loads maps differently twice: the
   built-ins that could vary (clock, random IDs, files) are refused, and `hash`, `types` and `absPath` are stable.
   So `WstlSetToolTest` gives step 5 its second mapping, changed for one case, and checks the check fails there
   by code, quoting no value (DESIGN.md (gq)).
9. **The report names the kit's build:** `Kit: transform-stage <version>, built <time>`, from the stage's
   `META-INF/build-info.properties`, since the JAR's manifest can't give it (DESIGN.md (gq)).
10. **The guide** is `transform-stage/src/main/resources/wstl-set/GUIDE.md`: `wstl-set guide` prints it from the
    class path, and the kit archive carries it as `GUIDE.md`. It is written for delivery teams, with no links into
    the repositories: ground rules, running the kit, the process from ticket to DevOps' deployment, the workspace
    and `kit.json`, a Whistle primer around the template with a worked example (a new column through a new code
    table), the helpers, cases, coverage's limits, validation and packages, signing keys with OpenSSL, every code
    and what to do. Every command in it was run against the packaged archive, through `render.sh` with the bundle
    and signers; `WstlSetToolTest.theGuideExplainsEveryCode` fails if a code the kit's sources raise isn't in it
    (DESIGN.md (gt)).
11. **Not yet:** the template passing `check` with the real validator in the stage's build (it
    does by hand and in the kit image, in about 8 s: ten outputs, 40 warnings, no errors; the build's tests use a
    stand-in, as the validator and packages come only with `-Pdist`); a release run with the kit; a full US
    Core validation with all its dependencies; and a delivery team working from the guide, whose questions will
    say what it lacks.
