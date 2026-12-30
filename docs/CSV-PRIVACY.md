# Privacy for CSV feeds: the review

**Review, 2026-12-29. Choices P1 to P7 (§4) were decided as recommended the same day. CP1, the set kit's part (§6),
CP2, the header check (§7), CP3, the patient check in service (§8), and CP4, the guides and the sandbox run (§9), were
done 2026-12-30.** §3 describes the product before them. It is the review
[PRIVACY-OPTIONS.md](security/PRIVACY-OPTIONS.md) §7 promised once the labels, the lockbox and the data boundary were
done. A CSV row carries no privacy of its own, so its protection rests on how the buyer sets the feed up, and on the
WSTL set the buyer's delivery team makes.

1. [In short](#1-in-short)
2. [What works today](#2-what-works-today)
3. [What can go wrong without anyone being told](#3-what-can-go-wrong-without-anyone-being-told)
4. [The choices, decided as recommended](#4-the-choices-decided-as-recommended)
5. [Order of building](#5-order-of-building)
6. [CP1 as built](#6-cp1-as-built)
7. [CP2 as built](#7-cp2-as-built)
8. [CP3 as built](#8-cp3-as-built)
9. [CP4: tried end to end](#9-cp4-tried-end-to-end)

## 1. In short

The controls after mapping are sound: once a CSV record has the right labels and patient identifiers, it is treated as
a C-CDA record is. **The weakness is before that.** If the set or the extract is wrong, the record reaches gold looking
ordinary, no restriction finds it, and nothing says so. Four ways were found; three were shown on made-up rows with
the real set kit (§3).

The recommendation is to make those mistakes fail, first in the kit, then in the pipeline, and to add the one missing
helper, for a row blocked by its source.

## 2. What works today

| Need | For a CSV feed | Seen working |
|---|---|---|
| Labels on every row of a feed | intake labels, at split, convert and transform | sandbox, `labels-check` |
| Labels on one clinic's files | a folder of its own | sandbox, `labels-check` |
| Labels on one clinic's rows in a shared file | the set maps a facility column | unit tests |
| Labels row by row | `kit::Confidentiality`, `Sensitivity`, `Policy`; a wrong code fails the row | sandbox, `labels-check` |
| A person's restriction | found by the patient identifiers the set maps; readers and operator views then hold the record back, its source file and converted form included | the lockbox's sandbox and AWS runs used C-CDA; for CSV, the same code, not run |
| Whom an access was about | `sdh.stage.subject-columns` at split; under `ontario-phipa` and `eu-ehds` a CSV split without it is refused | unit tests |

## 3. What can go wrong without anyone being told

### 3.1 The sender changes its columns

A set reads columns by position. The convert stage checks only that a row has as many fields as the header; it then
drops the header, and nothing compares the header's names with those the set was made for.

**Shown:** a row labelled `42CFRPart2` in its policy column was mapped with the label on both its resources. With one
empty column added by the sender before the label columns, the same row mapped with no error and **no label at all**. A
Part 2 record would reach gold as an ordinary one. In the same way, a patient number read from the wrong column would
be stored as the person's identifier, and no restriction would find it.

A label code that lands in another label's column does fail the row (`KIT-6` to `KIT-8`), so many shifts are caught, but
by luck.

### 3.2 The patient has no usable identifier

A restriction names a person by identifier and issuer, and matches both exactly. A row whose Patient has no identifier,
or has one with no `system`, can't be matched by any restriction. The stage stores it and says nothing: a record with
no patient key skips the matching (`RecordStageProcessor.Matched.of`).

**Shown:** the template's set with the identifier's `system` removed passes the kit's check; so does one with no
patient identifier at all. (Both were run without the HL7 validator. Base FHIR R4 requires neither; US Core requires
both, so a set validated against it is refused.)

The value matters too. `1234-567-890` and `1234567890` are different people to the register. Nothing tells the delivery
team to agree the form with whoever sends the restrictions.

The stage behaves this way for every format; CSV is where it is likely, since each set is made by hand.

### 3.3 The set ignores a privacy column

The kit makes the team account for every column: read, or named in `unmapped` with a reason. But any reason will do.

**Shown:** an extract with a `blocked` column holding `Y`, named in `unmapped` as "not needed", passes the check. The
report prints the reason, so a careful reviewer can see it.

**The kit's guide, the one document the delivery team has, says nothing of privacy:** not the label helpers, not
facilities, not what a restriction needs. They are described only in the vendor's own design documents.

### 3.4 An empty label cell means "not sensitive"

An empty cell gives no label, as designed. But a sender whose system leaves the cell empty when it doesn't know gets
the same result as one saying the row is ordinary. The set can't yet say which is meant.

### 3.5 Known already, and still so

- **A row can't be blocked.** A block set at the source (`NOAUTH`, `NODSCLCD`, `NODSCLCDS`) can be given to a whole
  feed or folder only, as the kit has no `kit::Handling`. The transform stage already acts on a block in a record's
  labels, so only the helper is missing.
- **A row's own label isn't known before transform.** At split and convert, only the feed's or folder's labels are on
  the row, so a failed row's masked view isn't refused there. That view shows no values.
- **A restriction limited to one source** (one hospital's records) covers every CSV record of the person, since a row
  names no custodian. More is held back than asked, never less. A permit limited to a source opens none.

## 4. The choices, decided as recommended

| # | Question | Recommended | Why; what else was considered |
|---|---|---|---|
| P1 | **Changed columns** | **Refuse the whole file at split when its header isn't the one the set was made for.** The kit writes the expected names from the case extracts, and the buyer puts them in the split stage's settings. Required under the `hipaa` profile for a CSV with a header; waivable with a reason | Nothing of a wrong file is stored as records, and the sender is told once, not once a row. Checking at transform would fail each row separately. Reading columns by name would survive a reorder, but changes every set. A file with no header can't be checked this way: advise against them |
| P2 | **No usable patient identifier** | **The kit refuses a set** whose cases make a Patient without an identifier with a `system`, unless `kit.json` says why. **In service, the row fails** if the set says it makes patients. For the other formats, count such records and alert, without failing them | Failing C-CDA documents too would stop records that flow today: count them first, then decide |
| P3 | **A block on a row** | **Add `kit::Handling`** (rule `KIT-9`), taking every handling code of the pinned list | Without it, a buyer must split the extract into folders, or leave the rows out |
| P4 | **Who decided the privacy columns** | **`kit.json` gains a `privacy` part the check requires:** for confidentiality, sensitivity, policy, handling and facility, the column, or the reason there is none; and who decided. It is printed in the report the reviewer signs | Makes the decision once, in writing. Guessing from column names was considered: it would miss local names and give false comfort |
| P5 | **An empty label cell** | **The set must say what empty means,** for each label column: `ordinary`, or `fail` the row. No default | Only the sender knows. Defaulting to `fail` would stop senders who mark only the sensitive rows |
| P6 | **A row's label before transform** | **Don't build it.** A sensitive sender gets a pipeline or folder of its own, whose labels apply from split | It needs the label columns declared twice, in the set and at split, and guards only a view that shows no values |
| P7 | **A restriction limited to a source** | **Not yet:** document it. Later, the facility a set maps could be read as the source | It errs on the safe side now, and whether the managing organization is the custodian is a question for counsel |

**Whatever is decided, the kit's guide gains a privacy chapter:** the label helpers, facilities, what a restriction
needs, the identifier's form agreed with the consent system, and a trial with a made-up restriction before go-live.

**What stays the buyer's:** whether the sender marks its rows rightly. The product infers nothing from clinical codes
(PRIVACY-OPTIONS.md §6).

## 5. Order of building

| Step | What | Choices | Tests |
|---|---|---|---|
| CP1 (**built 2026-12-30**, §6) | The kit: `kit::Handling`, the `privacy` part, empty cells, the identifier check, the guide's chapter | P2 (kit), P3, P4, P5 | the four sets of §3 are refused; the template passes |
| CP2 (**built 2026-12-30**, §7) | The header check at split, its compliance check, and the kit writing the setting | P1 | §3.1's file is refused whole, quoting no header text, as a file without a header would show a patient's row |
| CP3 (**built 2026-12-30**, §8) | In service: the row that fails, the count and the alert for the other formats | P2 (stage) | each format; a set that says it makes no patients |
| CP4 (**done 2026-12-30**, §9) | PRIVACY-OPTIONS.md, INTAKE-ONBOARDING.md and the runbook revised; a sandbox run with a restriction on a CSV patient, a blocked row and a changed header | all | `labels-check` and a new `csv-privacy-check` |

CP1 to CP3 change no table. A set made with today's kit keeps running: the new `kit.json` parts are asked for when it is
next checked, and the row failure of P2 only when its manifest says it makes patients.

## 6. CP1 as built

Built 2026-12-30 (DESIGN.md (lr)), in the set kit's check and the CSV template:

- **`kit.json` has a `privacy` part** (P4), with six decisions: `patient`, `confidentiality`, `sensitivity`, `policy`,
  `handling`, `facility`. Each is a column, or `none` with why. `decidedBy` says who decided; a new workspace leaves it
  empty, so the check fails until someone has.
- **What an empty cell means** (P5) is asked for every column but the patient's, **the facility's included**, which P5
  didn't name: a row that names no clinic gets the feed's labels only, so it can look ordinary in the same way. An
  empty patient column must always fail the row, unless the Patient has another usable identifier.
- **The check tries the cases** (a new step, `7 privacy`), rather than trust the file. Each case that maps must make
  Patients that a restriction can find (P2). For each column named, the cell is emptied and the case mapped again: the
  label must go, and the row must fail or not as decided.
- **`kit::Handling`** (P3, rule `KIT-9`) takes the stage's handling codes, compared with its own list by a test.
- **The kit's guide has a privacy chapter** (its section 9).

**The four sets of §3 tried again:** the two whose patient can't be found are refused. The one that leaves out its
`blocked` column is refused until someone's decision on it is written down; with a reason in place of the column it
still passes, and the reviewer sees who decided and why. The set of §3.1 is not caught: a header changed later is
CP2's.

**What it can't tell:** whether a reason is true, whether a column was forgotten, or whether the sender marks its rows
rightly.

## 7. CP2 as built

Built 2026-12-30 (DESIGN.md (ls)):

- **The setting** is a split option, `csv.columns`: the names, in order, separated by commas whatever the file's own
  delimiter. As an environment variable it is `SDH_SPLIT_OPTIONS_CSV_COLUMNS`.
- **At split,** the header is compared before any row is read: same names, same order, capitals and spaces included.
  Quoting, the line ending and a byte order mark don't matter. Any other file fails whole with `PARSE_CSV_COLUMNS` and
  stores no record. The error quotes nothing, since the first line of a file with no header is a person's row.
- **A column added at the end is refused too,** though the set would still read the right places: only a person can say
  whether the new column holds something the record must be protected by.
- **The HIPAA profile requires it** for files with a header (`csv-columns`), waivable with a reason.
- **The kit gives the value,** from its cases' headers, in the check's report and again in `verify`, and refuses cases
  whose columns are in different places.

**What it doesn't cover:**

- **Rows already split when the sender changes its columns.** A record doesn't keep its header, so rows still in the
  queue, or reprocessed later, are read by the new set's places. UPGRADES.md §3.29 says how to change over safely;
  nothing enforces it.
- **A file with no header,** or one whose header is right over columns that aren't.

## 8. CP3 as built

Built 2026-12-30 (DESIGN.md (lt)). A record can be found if it has a Patient, and every Patient in it has an identifier
with both a `system` and a value. The transform stage checks this on what the set made:

| The set's manifest, `wstl-set.json` | A Patient that can't be found | No Patient at all |
|---|---|---|
| `"patients": "identified"` | the record fails, `TRANSFORM_PATIENT_UNIDENTIFIED` | the same |
| `"patients": "none"` | stored, with the warning `SDH-PATIENT` | stored, nothing said |
| nothing (the C-CDA set, and sets made before this) | stored, with the warning | stored, with the warning |

- **The kit** gives new CSV sets `identified`, and its check refuses a manifest that disagrees
  with `kit.json`.
- **The warning** is on the record's row, in the producer's report (`--warnings`), and counted in `sdh.records.issues`;
  `SdhPatientsUnfindable` alerts when any are stored. PRIVACY-RUNBOOK.md §8 says what to do.
- **For C-CDA** few are expected: the US Core set already fails a patient with no usable identifier, unless the
  document says why it has none (a nullFlavor).

**What it doesn't cover:**

- **Records stored before this release.** Reprocessing them checks them.
- **An identifier in another form** than the restrictions use, or under another system: it counts as findable.

## 9. CP4: tried end to end

Done 2026-12-30 (DESIGN.md (lu)) on the sandbox's CSV pipeline, with made-up people, by
`scripts/sandbox.sh csv-privacy-check`. The sandbox's set reads four label columns, the block's (`kit::Handling`) among
them, and split has `csv.columns` as the kit printed it.

| Tried | What happened |
|---|---|
| A restriction, signed, on a person in the file; then the same row sent again in a second file | Both rows refused to gold's reader. Both files refused to operators at split, convert and transform. Each file's other row was read |
| A row its source blocked (`NOAUTH`) | Refused to gold's reader; refused to operators at transform. The file's other row was read |
| A file with a column added before the labels | Refused whole at split (`PARSE_CSV_COLUMNS`); no row went further |
| A row with a blank patient number, and one with an empty one | Both failed at transform, the first with `TRANSFORM_PATIENT_UNIDENTIFIED`, the second by the set's own rule. The file's third row reached gold |
| On the C-CDA pipeline: a patient whose identifier is only a nullFlavor | Stored, with the warning, and the expression of `SdhPatientsUnfindable` gave it |

**The run found two faults in the lockbox, for every format, both fixed** (LOCKBOX.md §6.4): the second copy of a
restricted record wasn't held back from operators, and a purge of the first would have opened it to readers; and a
blocked record stopped operator commands that met one. A repeated row is ordinary in CSV extracts, which is how it was
seen. The checks run beside it on the C-CDA pipeline found two more, also fixed: a reader could refuse a whole record as
damaged if two copies of it differed in length, and an alert missed what a pod counted in its first minute (DESIGN.md
(lu)). UPGRADES.md §3.31 says what a pipeline already running must do.

**Still by hand or by agreement:** a blocked CSV row is shown to an operator with a debug grant at split and convert,
where its block isn't known yet (§3.5); a file with no header; the identifier's form; and whatever the sender marks
wrongly.
