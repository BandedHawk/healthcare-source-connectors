# Runbook: security labels and the lockbox

Status: **Written 2026-12-22**, for the product as built through DESIGN.md revision (kl): security labels DS1 to
DS6 ([DS4P-TAGGING.md](DS4P-TAGGING.md)) and the lockbox LB1 to LB8 ([LOCKBOX.md](LOCKBOX.md)) · For the buyer's
people who run a pipeline: the privacy official and their delegates, operators, the team that runs the
applications reading gold, and whoever looks after the consent system · Companion to
[security/PRIVACY-OPTIONS.md](security/PRIVACY-OPTIONS.md) (which options suit which source format),
[HIPAA-OPERATIONS.md](HIPAA-OPERATIONS.md) §2.5 (applications that read gold) and §7 (restoring the database), and
[security/CONFIGURATION.md](security/CONFIGURATION.md) (every setting named here).

Two features restrict who sees a record. **Security labels** say what a record is: its confidentiality, its
sensitivity, the privacy law that covers it, and how it may be handled. **The lockbox** holds what a person has
asked: that some or all of their records not be used or disclosed, to some or all recipients. This runbook is what
people do with them: set them up, take and withdraw a person's restriction, grant and review an override, act on
each alert, and recover after a failure.

**The regulatory readings are the vendor's,** made to design the product ([HIPAA.md](HIPAA.md) §9). They are not
legal advice. Your privacy official, and your counsel where LOCKBOX.md §8 and DS4P-TAGGING.md §7 ask, decide how the
rules apply to your organization.

## Contents

1. [Who does what](#1-who-does-what)
2. [How the pieces fit](#2-how-the-pieces-fit)
3. [Before real PHI: setting up](#3-before-real-phi-setting-up)
4. [The routine checks](#4-the-routine-checks)
5. [A person's restriction](#5-a-persons-restriction)
6. [Overrides](#6-overrides)
7. [Declaring a feed or a facility](#7-declaring-a-feed-or-a-facility)
8. [Alerts and warnings: what each means and what to do](#8-alerts-and-warnings-what-each-means-and-what-to-do)
9. [Recovery](#9-recovery)
10. [What to keep, and for how long](#10-what-to-keep-and-for-how-long)
11. [Quick reference](#11-quick-reference)

## 1. Who does what

| Role | Does | Permission (control API) |
|---|---|---|
| **Privacy official** | Decides which feeds and facilities are Part 2 or specialty, and gives the reason; decides how the custodian takes a lockbox; reviews overrides and `restriction.accessed` events; tells the person and the regulator what the law asks the custodian to tell them: the product sends no notices (in Canada, HIPAA-OPERATIONS.md §6.2) | `restriction.review` |
| **Consent desk** (the privacy official's delegates) | Takes a person's request the consent system can't send, adds and withdraws restrictions by hand, follows up a refused Consent or a feed file | `consent.manage` |
| **Clinician or authorised staff** asking to see a restricted record | Asks for an override on a ground the law gives, with the reason | `restriction.override` |
| **Pipeline operator** | Sets `sdh.labels` and the lockbox's settings, keeps the stages up, acts on the alerts, runs a restore | `pipeline.operate`, `pipeline.view`; `data.admin` for a restore |
| **Consent system owner** | Exports and signs the consent feed; rotates its signing key | none: writes to the feed's prefix |
| **Owners of applications that read gold** | Build each reader with the register, a purpose, its identifiers and its notice; stop it during a restore | none: a database login holding `restrictions_reader_<p>` |

The person who asks for an override is never the one who approves it (four eyes, §6) nor the one who reviews it.
Give `restriction.override` and `restriction.review` to different people where the organization's size allows.

## 2. How the pieces fit

```
consent system ──signed feed──▶ transform stage: restrictions register ◀── consent desk (restriction-add)
                                  │ matches each person's records, in two passes
sources ─▶ landing ─▶ split ─▶ convert ─▶ transform (labels applied, record matched) ─▶ gold
                                                                                    │
                    applications reading gold through connector-queue-reader ◀──────┘
                    (each record decided against its labels and the register before it is opened)
```

- **Labels** come from the sender's own markings, from `sdh.labels` for a whole intake or a facility within it, or
  from a row's own columns. They can only raise a record's labels, never lower them. Two travel in plain on the gold
  row: the confidentiality and the `policy` column (the privacy laws, and the three source blocks `NOAUTH`,
  `NODSCLCD`, `NODSCLCDS`).
- **Labels alone stop a reader only for Part 2** (once Part 2 handling is on) **and a source block.** Anything else
  (`R`, `V`, `HIV`) is carried to the reader, whose own system decides what to do with it.
- **A restriction** is a FHIR R4 Consent, named by its identifier (`system|value`). A new one starts `resolving`: it
  holds back every record it has found from every reader at once, and becomes `active` once two passes over stored
  records and a test have run, about one `sdh.maintenance.interval` (1 hour by default) later.
- **The register fails closed.** If it can't be read, no reader opens a record and no operator view shows one. That
  is an outage, never a disclosure.

## 3. Before real PHI: setting up

Do these before the first real document, in this order. Each names its setting in CONFIGURATION.md.

**The jurisdictions.** Set `sdh.compliance.jurisdictions` on the transform stage: any of `hipaa`, `ontario-phipa`,
`eu-gdpr`, `eu-ehds`. They decide which bases a Consent may name and which override grounds there are. With any set,
the transform stage needs the register (`restrictions-register`).

**The register.**

1. Give the pipeline a key of its own for the register (`sdh.crypto.keys.restrictions-kek`, alias
   `sdh-<p>-restrictions`), on the transform stage and its control API.
2. On split and convert, set `sdh.stage.restrictions-schema` to the transform stage's schema (`transform_<p>`), and
   grant their logins `restrictions_reader_<p>` (the reference `postgres-layout.sql` does), so they refuse a
   restricted record's earlier forms.
3. Leave `sdh.stage.consent-override-max` at `8h` unless the privacy official decides otherwise (at most `7d`).
4. Leave `sdh.stage.part2-counsel` unset until counsel has answered LOCKBOX.md §8 question 6; then set it to where
   the answer is kept (a ticket or a document reference). Readers can't turn Part 2 handling on until it is set.

**The consent feed,** if the consent system sends one:

1. Give it a bucket prefix of its own (`sdh.stage.consent-feed.location`) that only the consent system can write and
   the transform stage can read.
2. Have the consent system make a signing key pair (ECDSA P-256, RSA or Ed25519). Put the public key, and the next
   one when rotating, in a PEM file given to the stage from a secret (`.signers`).
3. Name it (`.name`, the name audited as the restriction's sender). Leave `.settle` at 5 minutes and `.delete` at
   `false`, so files stay in the prefix and can be read again after a restore (§9).

**The labels,** if any feed or facility needs them (§7): the same `sdh.labels` on split, convert and transform. Each
declared intake or facility needs its reason.

**The readers.** Each application that reads gold is built with the register, a declared purpose, its own
identifiers as Consents will name it, and its notice (`PHIPA`, the default, or `NONE` for EHDS). HIPAA-OPERATIONS.md
§2.5 shows the builder. A reader under both `ontario-phipa` and `eu-ehds` must set its notice, and one without the
pipeline's current `sdh.labels` won't build. Tell the consent system owner each reader's identifiers: a Consent
names a recipient by them.

**Then check:** start the stages and read each one's `compliance` operation. Every check is `ok` or waived with a
reason you can defend. Add one test restriction for a test patient, see it go `active`, and withdraw it.

## 4. The routine checks

| When | Who | What |
|---|---|---|
| **Daily** | consent desk | `GET /consent-feed`: every file `taken`; act on any `refused` (§8) and any count in `absent` (§5.6). `GET /restrictions`: none left `resolving` for more than about two hours |
| **Daily** | operator | The lockbox's alerts (§8) in the alert channel; none open |
| **Weekly** | privacy official | `GET /restriction-overrides?unreviewed=true`: review each grant that was in force (§6.4). The audit events `restriction.accessed` (a covered record read under an override or for a purpose the restriction doesn't cover) and `restriction.tested` with a failed result |
| **Quarterly** | privacy official | The access log (HIPAA-OPERATIONS.md §3.6) shows withheld reads and overrides about each person; spot-check a few. Check the reader list against who still reads gold, and each reader's purpose and notice |
| **At each change of `sdh.labels`** | operator | The three stages' `labels.configured` events show the same digest; no `labels.mismatch` warning |

None of these show a patient: restrictions are listed without their scope or Consent, events name no one. To see
what a restriction covers, read its Consent in the consent system, not the pipeline.

## 5. A person's restriction

The custodian decides whether and how to take a person's request, checks who is asking (a substitute
decision-maker, for example), helps reformulate one too vague to carry out, and confirms it to the person. The
pipeline carries out exactly what it is sent, or refuses it and says why (LOCKBOX.md §7).

### 5.1 Through the consent feed

The normal way. The consent system writes `<name>.json`, a FHIR R4 Bundle of Consents, to its prefix, with a
detached signature `<name>.json.sig` beside it:

```bash
openssl dgst -sha256 -sign consent-signer.key -out feed-0001.json.sig feed-0001.json
```

or `cosign sign-blob --key consent-signer.key --output-signature feed-0001.json.sig feed-0001.json`. Write the
signature first, or within `settle` of the file. A Bundle of type `collection` or `transaction` is a set of changes;
one of type `searchset` is the full set (§5.6). The transform stage reads the prefix every minute, takes each file
once, and runs each new restriction's first pass at once.

### 5.2 By hand

When the consent system can't send it, or for an urgent request. With `consent.manage`, through the transform
stage's control API:

```
POST /api/v1/restrictions   {"reason": "lockbox request TCK-1234", "consent": { ...the Consent... }}
```

Or the CLI's `restriction-add`, with the Consent on standard input (under the `hipaa` profile, with
`--break-glass "<reason>"`). The answer names the restriction, its version, what changed and whether its first pass
ran. A minimal Ontario lockbox, all of a person's records withheld from one clinic:

```json
{
  "resourceType": "Consent",
  "contained": [{
    "resourceType": "Patient", "id": "p",
    "identifier": [
      {"system": "https://fhir.infoway-inforoute.ca/NamingSystem/ca-on-patient-hcn", "value": "<health card>"},
      {"system": "urn:oid:<issuer of the MRN>", "value": "<MRN>"}
    ]
  }],
  "identifier": [{"system": "urn:ietf:rfc:3986", "value": "urn:uuid:<new UUID>"}],
  "status": "active",
  "scope": {"coding": [{"system": "http://terminology.hl7.org/CodeSystem/consentscope",
                        "code": "patient-privacy"}]},
  "category": [{"coding": [{"system": "http://loinc.org", "code": "59284-0"}]}],
  "patient": {"reference": "#p"},
  "policyRule": {"coding": [{"system": "https://www.smiledigitalhealth.com/fhir/sdh/CodeSystem/restriction-basis",
                             "code": "ontario-phipa"}]},
  "provision": {
    "type": "deny",
    "period": {"start": "2027-01-04"},
    "actor": [{"role": {"coding": [{"system": "http://terminology.hl7.org/CodeSystem/v3-ParticipationType",
                                    "code": "IRCP"}]},
               "reference": {"type": "Organization",
                             "identifier": {"system": "urn:oid:<issuer>", "value": "<clinic>"}}}]
  }
}
```

**Give every identifier the custodian knows for the person,** each with its issuer. Matching is exact, by identifier:
the pipeline has no master patient index, so a record carrying only an identifier the Consent left out isn't held
back. Under a contract, say whose duty complete identifiers are, and what follows a record missed for want of one
(security/VENDOR-COMMITMENTS.md §1.3). **For care paid in full** (`hipaa-self-pay`), list the purposes `HPAYMT` and
`HOPERAT`, and name the health plan as the recipient if you know its identifier: with no recipient, the restriction
holds the record back from every payment and operations reader, your own included, and nothing overrides it. What a
provision may also name (purposes, resource types, document types, a specific document, periods, labels, one level of
exceptions) is in LOCKBOX.md §6.2.

### 5.3 Seeing it take effect

1. `GET /restrictions`: the restriction is `resolving` at once. It already holds back every record its first pass
   found, from every reader.
2. Within minutes, once the batches running at the first pass have ended (at the latest one
   `sdh.maintenance.interval` later), the second pass and the test run: the audit events
   `restriction.matched` (twice, with how many records) and `restriction.tested`.
3. Passed, it is `active`: it now holds back only what it covers, from the readers it names. Put the test's result in
   the confirmation to the person if the custodian's process asks for one.
4. Still `resolving` after two intervals: see `SdhRestrictionResolvingTooLong` (§8).

### 5.4 Changing and withdrawing

- **To change one,** send the whole Consent again with the same identifier: it becomes a new version, and the old one
  is kept as superseded. A narrower restriction holds back less only once the new version is `active`.
- **To withdraw one,** send its Consent with `status` `inactive` (feed or by hand), or
  `POST /api/v1/restrictions/withdraw {"reason": "...", "restriction": "urn:ietf:rfc:3986|urn:uuid:..."}`
  (`restriction-withdraw --restriction <system|value>`). It is marked withdrawn, never deleted. Records it held come
  back to readers at once.
- A withdrawal the person makes informally, by phone or in a clinic, is the custodian's to recognise and send.

### 5.5 A refused Consent

A Consent the pipeline can't carry out exactly is refused, never applied loosely. By hand, the call fails with the
reason and where in the Consent, and the operation's audit event has `outcome` `refused` and the reason as its error
code. From the feed, the rest of the file is taken, and `consent_feed.taken` (a warning) and the file's `refused`
count say how many were refused. Neither ever shows a value. The commonest reasons:

| Reason | Fix |
|---|---|
| `no-identifier`, `identifier-without-system` | give the Consent an identifier with a system; give each patient identifier its issuer |
| `patient-not-contained`, `no-patient-identifier` | put the Patient inside the Consent (`contained`), with every identifier known |
| `unknown-basis`, `basis-jurisdiction` | `policyRule` names a basis the pipeline knows, and one its jurisdictions take (LOCKBOX.md §6.8) |
| `actor-role` | a recipient is `IRCP` or `PRCP`, a source `AUT` or `CST` |
| `nested-too-deep`, `nested-same-type` | one level of exceptions, of the opposite type |
| `code`, `class`, `purpose`, `security-label` | a LOINC document type, a FHIR resource type, a v3 ActReason purpose, a pinned label |
| `self-pay-purpose` | a paid-in-full restriction lists `HPAYMT`, `HOPERAT` or both as its purposes, and no other: it is about telling a health plan, never about treatment |
| `too-large`, `too-many` | at most 64 KiB, 32 patient identifiers, 64 entries in a list: split it into several Consents |

A provision on a clinical code (a diagnosis, a drug) is refused: it would need inference the product doesn't make.
Express it by document type, resource type or a specific document instead, or take it through the custodian's own
process.

### 5.6 The full set and absences

A `searchset` Bundle is the consent system's full set. A restriction the feed sent earlier that the full set leaves
out is **reported, never withdrawn**: `consent_feed.absent` and the file's `absent` count. A short or faulty export
must not lift a person's restriction without anyone deciding to. For each absence, ask the consent system owner
whether it was meant: if so, send the withdrawal; if not, fix the export. Until then the restriction stays in force.

### 5.7 Matching again

`POST /api/v1/restrictions/rematch {"reason": "...", "restriction": "<system|value>"}` (or `all` for every active
one; `consent.manage`) puts a restriction back to resolving, so its passes and test run again. It holds back what it
was found to cover meanwhile. Use it when what the passes found can't be trusted: the patient index was rebuilt,
identifiers were linked since, or a fault was found in matching (as UPGRADES.md §3.31 asks once). It is audited `restriction.rematched`.

## 6. Overrides

An override lets one named operator, or one reader of gold, see records a restriction holds back, on a ground the
restriction's basis gives, for a limited time. It is never the way to fix a wrong restriction: change or withdraw
that instead (§5.4). Overrides are control API operations only, never the CLI.

### 6.1 The grounds

| Basis | Grounds | Who decides |
|---|---|---|
| `ontario-phipa` | `express-consent` (from the person or their substitute decision-maker), `risk-of-harm-to-individual`, `risk-of-harm-to-others` | one person |
| `hipaa-164.522`, `part2-2.26` | `emergency-treatment` | one person |
| `part2-consent` | `medical-emergency` | one person |
| `gdpr-18` | `consent`, `legal-claims`, `rights-of-another`, `public-interest` | one person for `consent`; four eyes otherwise |
| `gdpr-21` | `legal-claims`, `compelling-legitimate-grounds` | four eyes |
| `eu-ehds-8`, `eu-ehds-10` | `vital-interests` | one person |

Lengths: at least 15 minutes; consent up to `sdh.stage.consent-override-max` (8 hours by default); the emergencies
and risk of harm at most 4 hours; other grounds at most 24 hours. **Never** on a health plan's paid-in-full
restriction (`hipaa-164.522-paid-in-full`), and never on a `permit`.

### 6.2 Asking

With `restriction.override`, signed in within the last five minutes (an OIDC sign-in, or a client certificate):

```
POST /api/v1/restriction-overrides
{"reason": "ED attending, unconscious patient, TCK-5678", "restriction": "<system|value>",
 "granteeKind": "operator", "grantee": "<their control API principal>",
 "ground": "emergency-treatment", "minutes": 120}
```

- For a reader, `"granteeKind": "reader"` and one of its identifiers as `system|value`.
- For records a reader can't open because of their labels (Part 2, a source block), give `records` (up to 100 gold
  record IDs) in place of `restriction`. Part 2 opens only on `medical-emergency`; a source block on consent or an
  emergency.
- For `express-consent`, say who gave it: `"consentFrom": "person"` or `"substitute-decision-maker"`. Keep the
  custodian's record of that consent.

On a one-person ground the grant is in force at once (`restriction.overridden`, a warning). A record returned under
`emergency-treatment` carries `NORDSCLCD`, asking the recipient not to use or disclose it further.

### 6.3 Approving, refusing, revoking

A four-eyes grant waits up to a day for someone with `restriction.review` who neither asked nor is the grantee:
`POST /api/v1/restriction-overrides/<id>/approve` or `/reject`, each with a reason. Anyone with
`restriction.review` ends a grant early with `/revoke` once it is no longer needed. A grant ends on its own at
`until` (`restriction.override_ended`).

### 6.4 Reviewing

Every grant that was in force goes on the review list until someone with `restriction.review`, who neither asked nor
is the grantee, reviews it: `POST /api/v1/restriction-overrides/<id>/review {"reason": "..."}`. For each, check:

- the ground was true, and the basis gives it;
- the length was no more than needed, and it was revoked when done;
- the custodian's notices were given where the law asks: PHIPA s. 55.7(7) and the IPC for risk of harm to others;
  PIPEDA s. 7(3)(e) for an emergency disclosure; Part 2 § 2.51(c) for a medical emergency; EHDS Art. 11(5), which
  the person sees through the access log.

The product sends none of these notices. In Canada the buyer tells the person (HIPAA-OPERATIONS.md §6.2).

Escalate a grant whose ground doesn't hold up as a privacy incident (HIPAA-OPERATIONS.md §6).

## 7. Declaring a feed or a facility

### 7.1 Declaring

The privacy official decides; the operator sets it, the same on split, convert and transform:

```yaml
sdh:
  labels:
    intakes:
      clinic-sud:                     # the intake, as the pipeline is named
        declared: part2               # part2 | specialty | none
        confidentiality: R
        sensitivity: [ETH]
        policy: [42CFRPart2]
        handling: [NORDSCLCD]
        reason: "Programme X is a Part 2 program (privacy officer, 2027-01-04)"
```

- `part2` needs `42CFRPart2`, `NORDSCLCD` (or `NORDSCLCDS`) and confidentiality at least `R` (`labels-part2`);
  `specialty` needs a sensitivity code and at least `R` (`labels-specialty`); every declaration needs a reason
  (`labels-reason`).
- **A facility within a feed** (DS4P-TAGGING.md §5.2): by its organization's identifier in the record, or by the
  landing folder its files arrive in. A folder tells a facility only as well as the store keeps other writers out of
  it: give each facility credentials that write to its folder alone. A pushed feed has no folders
  (`labels.prefix_not_applied`): use the organization, or an intake of its own.
- **Blocking a whole feed:** `handling` listing `NOAUTH`, `NODSCLCD` or `NODSCLCDS` blocks every record of the intake
  or facility from every reader, until a `consent-directive` permit or an override opens it for one. Coarse: use it
  only where every record needs the person's say.
- Restart the three stages, split and convert first, then transform. Check the three `labels.configured` events show
  the same digest. Rebuild each reader of gold with the new `sdh.labels` (it won't build with an old one).

### 7.2 Records already in gold

New records get the labels from the restart on. For records already in gold:

- **A whole intake or a folder facility declared `part2`** is covered at once: readers apply the declaration at the
  read.
- **An organization facility** isn't on the gold row, so its earlier records keep their earlier labels until
  reprocessed. Reprocess them (STAGES.md §15.8; a new generation, the old kept). Until done, treat them as
  HIPAA.md §4.5 advises.

### 7.3 Lowering or removing a declaration

Refused at start (`labels-lowering`), so a Part 2 record can't lose its labels unnoticed. If a declaration was a
mistake, the privacy official records why, and the operator waives the check with that reason
(`sdh.compliance.waive.labels-lowering: "<reason>"`), audited at every start. Remove the waiver once the stages have
started with the corrected setting.

### 7.4 Rotating the consent feed's signing key

1. The consent system owner makes a new key pair and gives the operator the public key.
2. The operator adds it to the signers' PEM file beside the old one, and restarts the transform stage.
3. The consent system signs with the new key. Check `GET /consent-feed`: the next files are `taken`, `signer` the new
   key.
4. Remove the old key from the PEM file, and restart. A key thought compromised is removed at once, and any file it
   signed since the compromise is checked against the consent system's own record.

## 8. Alerts and warnings: what each means and what to do

| Alert or event | Means | Do |
|---|---|---|
| **`SdhRestrictionsUnavailable`** (page) | The transform stage couldn't read or write the register. Its batches fail and are tried again; readers and operator views refuse every record. Nothing is disclosed | Check the database and the transform login's grants (HIPAA-OPERATIONS.md §7), then `restrictions-kek` in the key service. Tell reader owners that reads are refused until it clears. Their reads raise `RestrictionsUnavailableException`, which their own monitoring sees |
| **`SdhRestrictionResolvingTooLong`** (warn) | A restriction is still `resolving` past two maintenance intervals. It holds back everything it found, from every reader, so readers named by no restriction may be refused too | In the transform stage's logs, `restriction.passes_failed` (a pass failing: the patient index or the store) or `restriction.tested` failed (the test didn't hold back what it should). A pass failing: fix its cause, the duty retries. A test failing: don't make it active by hand. Open a support case with the restriction's name (DEBUG-ACCESS.md) |
| **`SdhConsentFeedRefused`** (warn) | A feed file was refused: `unsigned`, `bad_signature` (no trusted key made it), `too_large` (over 64 MiB), `not_a_bundle`. **The restrictions in it aren't in force** | `GET /consent-feed` for the file and its refusal. Unsigned: the signature may be on its way (it is tried again). A stranger's key: ask the consent system owner. Was it rotated (§7.4), or is the file not theirs? Too large: split the export. A restriction that can't wait: add it by hand (§5.2) |
| A CSV row fails at transform with `TRANSFORM_PATIENT_UNIDENTIFIED`, or a rule of the set's names the patient column | The row names no patient a restriction could find, so it was kept out of gold. Nothing is disclosed | Return it to the sender to correct (UPSTREAM-CORRECTIONS.md, D23). Many at once: the sender's extract changed. Don't change the set's `"patients"` to let them in |
| A CSV file fails whole at split with `PARSE_CSV_COLUMNS` | The sender's columns changed. No row was stored, so none could be read with its labels in the wrong place | Ask the sender what changed, and whether a new column says anything of privacy; the delivery team makes the set again, and the feed changes over as UPGRADES.md §3.29 says |
| **`SdhPatientsUnfindable`** (warn) | The transform stage stored records whose patient is missing or has no identifier with its system. **No person's restriction can hold them back,** whoever it names | List them: `producer-report --warnings` at the transform stage, rule `SDH-PATIENT`. Ask the sender to send them again with the identifier. If the sender can be a sensitive one, have the privacy official decide whether readers may go on getting its records meanwhile. A set for which this must never happen says `"patients": "identified"`, and such records then fail (CSV-PRIVACY.md §8) |
| `consent_feed.absent` | A full set left out a restriction the feed sent before | §5.6 |
| `consent_feed.taken` as a warning | Some of a file's Consents were refused, or a full set left restrictions out | §5.5, §5.6 |
| `restriction.accessed` | A covered record was read under an override, or for a purpose its restriction doesn't cover | The weekly review (§4) |
| `labels.mismatch` (convert, transform) | The stage before sent records under a different `sdh.labels` | Give the three stages the same setting and restart; until then a declared intake may be treated as ordinary before transform |
| `labels.facility_unknown` | A record named a facility digest the stage doesn't know: the setting changed while records were in flight | Usually passes once the stages share one setting. The record got its intake's labels alone; if it was from a Part 2 facility, reprocess it |
| `labels.prefix_not_applied` | A facility by folder on a feed with no folders (a push, a message batch) | §7.1 |
| A stage refuses to start: `labels-*`, `restrictions-*` | A check failed | The check's ID is in the log; CONFIGURATION.md §1 says what each needs. Waive only with a reason the privacy official signs |

## 9. Recovery

The lockbox recovers from most failures on its own:

- **A transform pod lost mid-batch:** the batch is done again and its records matched again. Nothing is stored
  unmatched.
- **A pass that failed:** the duty runs it again every minute. A restriction stays `resolving`, holding back what it
  found, until both passes and the test have run.
- **A feed file not taken** (a pod stopped part way): taken from its sealed copy at the next run.
- **The register out of reach:** fails closed and the stage retries. See `SdhRestrictionsUnavailable` (§8).
- **A worker lost:** shown on the sandbox to lose nothing (SOAK-TESTS.md §5).

**Restoring the database to an earlier point T** takes the register, its grants and the feed's ledger back to T.
Every change to them is also kept in the transform stage's control log, so the restore procedure puts them back
(HIPAA-OPERATIONS.md §7, "The lockbox after a restore"):

1. **Before the restore, stop every application that reads gold.** Start them again only after the transform stage's
   `restore-repair` reports it `whole`.
2. Restrictions added, changed or withdrawn since T come back, each one's first pass run. Grants revoked, expired or
   reviewed since T end or are reviewed again.
3. **Grants asked for or approved since T are not made again** (`not-regranted`): ask again for any still needed.
4. **A `diverged` restriction** (the database holds that version with another Consent): compare the two in the audit
   archive and add the right one again by hand.
5. **A label waiver given since T is gone:** give it again; the stage won't start without it.
6. If `.delete` was left `false`, the feed's files are still in the prefix and are matched to what the ledger holds.

**Matching that can't be trusted** after a patient index rebuild or a fault: rematch (§5.7).

**Care while the register can't be read:** every reader refuses, and an emergency override (§6) can't help, since
grants are kept in the same database. Send clinicians to the source system, which holds the record and has its own
override: the pipeline must not be the only copy a clinician can reach. Name that route, and who announces it, in the
contingency plan (§ 164.312(a)(2)(ii), emergency access). Never turn a reader to `unrestricted()` to get by: it is
refused, and it would disclose every locked record. Record the start, end and cause (HIPAA.md §4.6).

**The register's key lost:** the register can't be read, so every reader refuses. Restore the key from its backup
(HIPAA-OPERATIONS.md §7.3). A key destroyed on purpose at the end of a contract takes the register with it
(RETENTION.md §6).

## 10. What to keep, and for how long

| What | Where | How long |
|---|---|---|
| Each restriction and every version, withdrawn ones too | the register, and the control log | as long as any record it covers, and then as long as the audit journal |
| The consent feed's files, sealed | the transform stage's schema | as the register |
| Override grants, their decisions and reviews | beside the register; the audit journal | as the audit journal |
| Every event named here | the audit journal and its archive | six years (HIPAA-OPERATIONS.md §3.3) |
| The reason for each declaration and waiver | the audit journal (at every start) | as the audit journal |
| The custodian's record of a person's request, consent or notice | the custodian's own systems | as the custodian's policy and the law ask |

At the end of a contract, the transform stage's erasure deletes the register's rows, its grants and the consent
feed's files, counts them in its certificate and names `restrictions-kek` there: destroy that key with the rest
(HIPAA-OPERATIONS.md §8, step 4). A purge removes the register's rows for the purged item's records, once the item's
files are rewritten, and its `data.purged` counts them; the restriction itself stays, as it must.

## 11. Quick reference

| Task | Control API (transform stage) | CLI | Permission | Event |
|---|---|---|---|---|
| List restrictions | `GET /restrictions` | `restrictions` | `consent.manage` | |
| Add or change one | `POST /restrictions` | `restriction-add` | `consent.manage` | `restriction.received` |
| Withdraw one | `POST /restrictions/withdraw` | `restriction-withdraw` | `consent.manage` | `restriction.received` (`withdrawn`) |
| Match again | `POST /restrictions/rematch` | `restriction-rematch` | `consent.manage` | `restriction.rematched` |
| Feed files | `GET /consent-feed` | `consent-feed` | `consent.manage` | `consent_feed.taken`, `.refused`, `.absent` |
| Ask for an override | `POST /restriction-overrides` | none | `restriction.override` | `restriction.overridden` |
| Approve, refuse, revoke | `POST /restriction-overrides/<id>/approve`, `/reject`, `/revoke` | none | `restriction.review` | `restriction.overridden`, `restriction.override_ended` |
| Review a grant | `POST /restriction-overrides/<id>/review` | none | `restriction.review` | |
| The review list | `GET /restriction-overrides?unreviewed=true` | none | `restriction.review` | |
| After a restore | `GET /restore/check`, `POST /restore/repair` | `restore-check`, `restore-repair` | `data.admin` | |

Every call takes a `reason`, audited: letters, digits, spaces and `. , : _ # / -`, at most 200 characters. Name a
ticket, never a patient.
