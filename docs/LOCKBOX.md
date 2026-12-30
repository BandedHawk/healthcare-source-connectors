# The lockbox: a person's instruction not to use or disclose their data

Status: **Choices L1–L10 decided by the user 2026-12-21, as recommended, with the settings in L7 and L8 and the
condition in L9; not built** (DESIGN.md (jo)). Build LB1–LB8 after the access log's AL6. **Aligned 2026-12-22 with
the DS4P tagging as built** (DS1–DS6, DESIGN.md (jv)–(kc)): how a record is told to be Part 2 (L9, §6.4a), labels
against a person's restriction (§6.4a), a source block (§6.3), and records in gold from before a declaration
(§6.4a), after the user's "Align, then LB1". **LB1 built 2026-12-22** (DESIGN.md (kd)): the register's tables, its
KEK, its readers' role, the Consent profile and its refusals (§6.1, §6.2 as built). **LB3 built 2026-12-22**
(DESIGN.md (ke)): `QueueReader` applies restrictions and closed records (§6.4 as built), and a source block is one of
three HL7 refrain codes kept in plain on the row (§6.3, decided by the user as option 2). **LB2 built 2026-12-22**
(DESIGN.md (kf)): the transform stage matches each record it stores, and two passes over the patient index find
stored ones, before a restriction is tested and made active (§6.3 as built). **LB4 built 2026-12-22** (DESIGN.md
(kg)): every stage's operator views refuse a record a person's restriction holds back, at every form it takes, and
every command that reads PHI says how it stands to the lockbox (§6.4 as built). **LB5 built 2026-12-22** (DESIGN.md
(kh)): override grants for one operator or reader, on the grounds each basis gives, one person after signing in again
or four eyes, reviewed afterwards (§6.6 as built). **LB6 built 2026-12-22** (DESIGN.md (ki)): restrictions reach the
register from the custodian's signed feed, read by the transform stage, and from an operator under `consent.manage`,
each new one passed over at once (§6.2 as built). **LB7 built 2026-12-22** (DESIGN.md (kj)): the jurisdictions'
bases, the checks at start for the stage and for each reader, `restriction.accessed`, the counts and alerts, and the
`restriction-basis` code system in the FHIR package 0.2.0 (§6.8, §6.10 as built). **Recovery built 2026-12-22**
(DESIGN.md (kk), §6.11): the lockbox's changes are kept in the store's control log too, and a restore's repair puts
back what the restored database lacks; `restriction-rematch` matches a restriction again. **LB8, the sandbox, passed
2026-12-22** (DESIGN.md (kl); SOAK-TESTS.md §5): `scripts/sandbox.sh lockbox-check`, 59 checks, the feed, a kill at
transform, both passes, the operator views, an override, rematch, the reader's gold check and its failing closed, the
alert rules, and a restore of the register repaired from the control log; the harness and Testcontainers runs, a whole
restore and the AWS run are left (§9).
Written after the user's "Write the design doc", as item 4 of SOAK-TESTS.md §4 phase 2. It examines PHIPA's
lockbox and the US and EU rules that ask for the same kind of thing, and proposes one way of operating that meets
all of them. **Operating it:** [PRIVACY-RUNBOOK.md](PRIVACY-RUNBOOK.md).

**This is an engineering design, not legal advice:** counsel decides the readings in §2 and the questions in §8.
The statutes, the IPC's lockbox guidance, Ontario Health's consent directive policy and OLIS's interface
specification, the HHS guidance on restrictions and the 2024 Part 2 rule's preamble were read on 2026-12-20 (§10).

## Contents

1. [Why](#1-why)
2. [What the rules say](#2-what-the-rules-say)
3. [What they have in common, and where they differ](#3-what-they-have-in-common-and-where-they-differ)
4. [Where the pipeline stands](#4-where-the-pipeline-stands)
5. [Choices for the user](#5-choices-for-the-user)
6. [The design, as recommended](#6-the-design-as-recommended)
7. [What is not the product's](#7-what-is-not-the-products)
8. [Questions for counsel](#8-questions-for-counsel)
9. [Order of building and tests](#9-order-of-building-and-tests)
10. [Sources](#10-sources)

## 1. Why

Under Ontario's PHIPA, a person may tell a custodian not to use or disclose some or all of their personal health
information for health care: the "lockbox". KNOWN-GAPS.md §5 lists it as unexamined. The user's goal
(2026-12-17) is one way of operating that stays compliant in Ontario, the US and the EU, built on the DS4P labels
already applied (HIPAA.md P9, DESIGN.md (fe), (ff)). Three rules from that goal apply throughout:

- **Never a deletion:** no data is lost (the no-lost-data rule).
- **Never a change to what a US or EU buyer's records hold.**
- **Decided per jurisdiction setting:** `sdh.compliance.jurisdictions`, the setting the access log introduces
  (ACCESS-LOG.md §8).

It comes before the access log is built (SOAK-TESTS.md §4, item 5), because what is withheld or overridden is
itself an instance that log must show.

## 2. What the rules say

Read 2026-12-20 from e-Laws (current to 2026-12-09), the eCFR (up to date as of 2026-12-17) and EUR-Lex.

### 2.1 Ontario, PHIPA (S.O. 2004, c. 3, Sched. A) and O. Reg. 329/04

| Provision | What it says |
|---|---|
| s. 19(1) | Consent, express or implied, may be withdrawn by notice to the custodian. **The withdrawal isn't retroactive.** |
| s. 19(2) | A condition on consent has no effect where it would restrict recording required by law or by professional or institutional practice. **A lockbox can't stop a record being kept.** |
| s. 20(2) | A custodian receiving information for health care may assume implied consent, **unless it is aware** the person has expressly withheld or withdrawn it. |
| s. 20(3) | A custodian disclosing with consent, without consent for all it considers reasonably necessary for the care, **shall notify** the recipient of that fact. |
| s. 37(1)(a) | Use for the purpose of collection, but not where the information was collected with consent (or under s. 36(1)(b)) and the person expressly instructs otherwise. **Other uses in s. 37(1)** (planning, risk management, quality, and the rest) **aren't subject to the instruction.** |
| s. 38(1)(a), (2) | Disclosure to another custodian for health care when consent can't be had in time, but not against an express instruction. Where an instruction stops it disclosing all it considers reasonably necessary, the custodian **shall notify** the recipient. Payment (s. 38(1)(b)) isn't subject to the instruction. |
| s. 40(1) | Disclosure to reduce a significant risk of serious bodily harm to anyone. A lockbox doesn't block it. |
| s. 50(1)(e), (2) | Disclosure **outside Ontario** for health care, but not against an express instruction; the same duty to notify. |
| s. 17 | A custodian may put conditions or restrictions on what its agents do (s. 17(1.1)); **an agent must comply** (s. 17(4)(a)); the custodian takes reasonable steps to ensure that and stays responsible (s. 17(3)). |
| s. 71(1) | No action for damages for what is done in good faith and reasonably in the circumstances. |
| Part V.1, ss. 55.6–55.8 | The provincial EHR's **consent directives**: made once, to the prescribed organization, which must implement them. A custodian asking for directed data is told a directive exists and gets none of it. Overrides: the person's express consent, or a significant risk of serious bodily harm to the person (when consent can't be had in time) or to others. Every override is audited, the custodian is notified at once, it tells the person, and the IPC when others were at risk, with no one identified. Medication interaction alerts may use directed data without revealing it. |
| O. Reg. 329/04 ss. 18.2, 18.4, 18.6–18.8 | For the EHR's directives: a directive covers **all** the person's data unless applying it only to what they named is reasonably possible (s. 18.4(3)); identifying data elements (health number, MRN, name, birth date, administrative gender and others, s. 18.2) **can't be made subject to one** (s. 18.4(4)); data added later is covered as it arrives (s. 18.4(5)). The override notices must give the person's name, a general description of the type of data, the date and time, and the ground (ss. 18.6, 18.7). |
| O. Reg. 329/04 s. 6(1) | A service provider that isn't an agent may use the data only as the service needs, and **may not disclose it**. |
| O. Reg. 329/04 s. 6(3) | A health information network provider tells custodians of any unauthorized use or access, publishes a plain-language description of its services, and keeps on request a record of every access and transfer: who, when, to whom. |

**The IPC's guidance** (Lock-box Fact Sheet, No. 8, July 2005; Circle of Care, August 2015):

- **What may be locked** is the person's choice: a particular item (a diagnosis, for example), the whole record, or
  disclosure to, or use by, a particular custodian, **a particular agent, or a class of custodians or agents**
  (physicians, nurses or social workers). The Circle of Care example has a hospital limit an electronic record to
  the surgeon and physiotherapist treating the patient. The custodian may discuss with the person how a lock may
  affect their care.
- **How it is met** is the custodian's choice: policies, procedures or manual processes; electronic or
  technological means; or a combination. Custodians should **record** every instruction and limit on consent.
- **Once locked,** the custodian can't collect, use or disclose the information for health care unless the person
  changes their mind, or the law allows it without consent (s. 40(1), for example). The s. 20(3) notice exists so
  the receiving custodian can raise the lock with the person and ask for consent, which the disclosing custodian
  then needs before disclosing the locked information.

### 2.1a How Ontario runs it at scale

**Ontario Health's EHR Consent Directive and Consent Override Policy**, and the IPC's review of Ontario Health as
the prescribed organization (2021-10-01):

- **Arrival:** a request form, by mail, fax or an encrypted web form, naming the person by health card number, or by
  an MRN and the organisation that issued it. The privacy team checks the requester's authority, offers help where
  the request lacks detail, **implements it within 10 days, tests it** with its consent tool (re-implementing and
  re-testing if a disclosure that should be blocked isn't), and confirms to the person in writing within 7 days,
  stating the type of data covered (the EHR repository) and the specificity applied.
- **Specificity:** by repository (type of data), and down to specific information where reasonably possible
  (O. Reg. 329/04 s. 18.4(3)); identifying data elements can't be locked (s. 18.4(4), which the policy lists in full:
  numbers, names, birth date, gender, address, telephone, language, death).
- **Notice of a directive:** an electronic alert in the clinical viewer that some or all of the records sought are
  blocked by a consent directive. The IPC accepted that each alert isn't logged, given that every directive is
  tested.
- **Overrides:** the clinician selects the reason (express consent, saying whether from the person or their
  substitute decision-maker, or risk of harm), and the data is **available for a limited time**. Overrides are
  reported each business day; the custodian is notified at once; it confirms the purpose and notifies the person, and
  the IPC where others were at risk. Ontario Health reports overrides to the IPC yearly, without PHI.
- **The IPC's findings** (2021): not every custodian could override for every repository; two repositories (OLIS,
  DHDR) allowed overrides only on express consent, not risk of harm; one viewer couldn't tell risk of harm to the
  person (s. 55.7(2)) from risk to others (s. 55.7(3)), though the notices must give the ground; and people making
  directives hadn't been told of these limits. It recommended plans to fix each, and telling people meanwhile.

**OLIS** (Ontario Laboratories Information System, interface specification R01.33):

- **Patient-level blocks** (all lab data) and **record-level blocks** (specific tests). Blocked tests and their
  results are **removed from a query response**; the rest is returned.
- A record-level block can be set **in the incoming order or result message**, by the system creating it, and can't
  be turned off later. Patient-level blocks can't be set through the interface; the patient calls ServiceOntario.
- **OLIS warns the requester of a block whether or not anything is returned, and marks each returned record** with
  whether a block existed when it was disclosed.
- **Exemptions** set by the custodian of OLIS: practitioners and organisations named on the order or report (ordering,
  copied, attending, performing lab and others) get it despite a block; reports reportable to public health and
  Cancer Care Ontario go to them; non-nominal tests can't be blocked.
- **Overrides** are sent in the query, open all the patient's blocked data, and last **8 hours on express consent,
  4 hours for risk of harm** to the person or others. Every override and every consent change is logged.

### 2.1b What the IPC has decided

Read in full on 2026-12-20 (supplied by the user): PHIPA Decisions 38, 102, 118, 148, 168, 192 and 290. Decision 144
itself was read only through Decision 148, which quotes it, and a law firm's summary (§10). Decision 38 has nothing
on locks. Decision 84 is known only from a summary.

| Decision | What happened | What the IPC said |
|---|---|---|
| **144** (2021, The Ottawa Hospital), with its reconsideration **148** (2021) | A patient asked for restrictions. The hospital couldn't lock its electronic record, so it set a warning flag. Years later an audit showed staff had looked at her record | The hospital **contravened PHIPA by failing to take reasonable steps to implement the lock**, and caregivers used her information without authority as a result. The caregivers' accesses were **"more attributable to failures by the hospital to adequately inform its agents of the request and its impact"** than to the caregivers. Its first flag told staff to proceed if in the circle of care, the very consent she had withdrawn; its second didn't say a directive existed and **showed only when the record was searched by MRN or name, not opened from a roster** (from the summary). The later system was accepted: a flag requiring the user to record the consent or authorized purpose and re-enter a password, settable on **one encounter, a specific user or the whole record**, monitored, with a **seven-day window**. In 148, the IPC refused to reconsider the patient's argument that **"a definite technological barrier ... is required by PHIPA"**: it isn't |
| **102** (2019, three hospitals on a shared system; the network provider one of them) | A clerk viewed her ex-spouse's record. The shared system could seal a record from all users, but blocking one user meant manually listing every other user on every visit, so the hospital didn't offer a lock and only monitored; she looked again | **"Functional limitations in the technology ... [do] not relieve them from their obligation"**; where they exist, custodians **must explore other methods**. The hospital should at least have **raised the lockbox with the patient**. The group had **no system-wide lockbox policy**, nor one saying how to cope with the system's limits: **"a significant gap"**. It committed to a group-wide policy (how a lock is implemented in the shared system, how each hospital enforces it, discussing locks with patients with privacy concerns) and to **a pop-up when a particular patient's record is accessed** |
| **168** (2021, London Health Sciences Centre) | A patient withdrew consent to her records being used for **education**, which the hospital's own policy let patients refuse. The EHR **couldn't record the withdrawal**; the hospital told care teams and the privacy office instead. A doctor kept looking | Unauthorized uses, **attributed to the hospital's systemic failures**: a policy agents couldn't apply, no training, no recording in the system. A hospital's own restrictions beyond PHIPA bind its agents (s. 17(4)(a)). Once a flag in the EHR said her information could be used **only for patient care, not secondary purposes**, accesses dropped sharply and the doctor's stopped. No order; recommendations |
| **118** (2020, Women's College Hospital) | A complaint about how much information e-prescriptions carry | Disclosure allowed on assumed implied consent, **unless the hospital is aware of a withdrawal**. **"PHIPA does not prescribe the form or content of the notice"** under s. 20(3); the IPC recommended a **standard way of documenting every refusal of consent and every resulting notice**, and a standard form of notice |
| **192** (2022, Sinai Health System; interim) | A patient reported that a doctor had assaulted her and asked to be seen by another. The hospital **didn't read that as a withdrawal of consent** and left his access open; a consent directive was set later | Interim only: the substantive question, **whether the hospital implemented her withdrawal, "including by notifying its agents"**, is still before the IPC |
| **290** (2025, Maamwesying North Shore Community Health Services) | **27 lock requests in a few weeks**, all against **one nurse**, an agent supplied by a partner community. An audit found she had viewed 34 patients' charts outside her care | The custodian **implemented the locks, told the patients, and told the nurse of the limits**, removed her access, and was found to have responded adequately, though its safeguards at the time weren't reasonable. Section 12 requires **reasonableness, not perfection**. It now has a written lockbox policy and a confidentiality acknowledgment on sign-in |
| **84** (2019, summary only) | A hospital audited a patient's record at her request, gave her the results, and set the lock she asked for | Dismissed |
| **Orders HO-002, HO-010, HO-013** (summaries only) | Staff viewing records of people they weren't caring for | Flags available in **every system holding PHI**; every access auditable; the hosting provider's agreement to keep user logs available |

**What this means for the design:**

- **The test is reasonable steps, and failures land on the custodian's system, not its staff** (144, 148, 168).
  A hard block isn't required, but a buyer whose system can't record and carry out a lock has failed. The product's
  block with a recorded override goes further than required; a buyer can rely on it as its reasonable step.
- **"The system can't" is no defence** (102). The product must be able to carry out every lock a buyer receives,
  including **blocking a single named person while everyone else reads**: Decision 102's system could seal a record
  from all users but not from one. This applies to the pipeline's own operators (people, through the control API),
  whom a restriction can name; for gold's readers, which are systems, a named person within the reader is the
  reader's to enforce (L3).
- **Locks aren't only about health care.** Decision 168's was on education, a use the custodian's own policy let
  patients refuse. The register must accept a restriction on any purpose, with health care the default (L3).
- **Every path to the record** (144's roster, HO-010's "every system"): L1, tested by LB4.
- **The override records consent or purpose and re-authenticates** (144), keeping consent-requiring purposes apart
  from those that don't: §6.6.
- **Refusals and notices recorded in a standard way; the notice's form is not prescribed** (118): §6.7, §6.5.
- **A shared system needs one policy across its custodians, written for what the system can and can't do, and a
  flag when a locked patient's record is opened** (102). The pipeline serving several custodians is such a system:
  the product documents what it can carry out, for each buyer's policy to cite (§7), and emits
  `restriction.accessed` (§6.7).
- **Locks can come in bulk and against one person** (290): 27 in weeks, all naming one nurse. A restriction set
  that names one recipient for many patients must be cheap to load (the feed takes a Bundle of Consents, §6.2).
- **Telling the person, recognizing an informal withdrawal (192), raising the lock option with a worried patient
  (102), and telling the restricted agent (290)** are the custodian's (§7).
- **The withdrawal isn't retroactive and can't stop recording required by law** (s. 19, quoted in 148): gold, the
  record kept, is never rewritten (L1).

### 2.2 The US: HIPAA (45 CFR 164.522) and 42 CFR Part 2

| Provision | What it says |
|---|---|
| § 164.522(a)(1)(i)–(ii) | A person may ask a covered entity to restrict uses and disclosures for treatment, payment and operations. **The entity needn't agree**, with one exception. |
| § 164.522(a)(1)(iii)–(iv) | Once agreed, the restriction binds, except for **emergency treatment**. The provider given restricted data in an emergency must be asked not to use or disclose it further. |
| § 164.522(a)(1)(v) | A restriction doesn't stop uses or disclosures under § 164.502(a)(2)(ii) (to the Secretary), § 164.510(a) (facility directories) or § 164.512 (required by law, public health, oversight and the rest). It covers treatment, payment and operations and § 164.510(b) only, so not the person's own access (§ 164.524). |
| § 164.522(a)(1)(vi) | **The entity must agree** not to disclose to a health plan, for payment or operations, data about an item or service **paid for in full** by the person or someone other than the plan. |
| § 164.522(a)(2)–(3) | A restriction ends at the person's request, or when the entity tells them, but then only for data created or received after that, and never for a (vi) restriction. Restrictions are documented. |
| Part 2 § 2.26(a) | The same right against a Part 2 program, even where written consent exists, with the emergency exception, and with the same must-agree rule for paid-in-full services. Not effective against uses required by law or permitted by Part 2 for purposes other than treatment, payment and operations. |
| Part 2 § 2.31 | Written consent names the patient, the recipients (or a class), the information, and each purpose. A single consent for all future treatment, payment and operations is allowed. Intermediaries have rules of their own. |
| Part 2 § 2.32 | Each disclosure made with consent carries a written statement that limits further use. |
| Part 2 § 2.33 | What a recipient may disclose further, by consent and by the kind of recipient. |
| Part 2 § 2.51 | Disclosure to medical personnel in a bona fide medical emergency without consent, documented at once in the patient's records. |

**HHS's guidance** (FAQ on requesting restrictions) adds: a restriction may also cover disclosures to family and
others involved in care (§ 164.510(b)); a restriction the entity agrees to beyond what is enforceable doesn't stop a
disclosure under § 164.512, such as one for a serious and imminent threat (§ 164.512(j)(1)(i)).

**The 2024 Part 2 rule's preamble** (89 FR 12472, 2024-02-16; compliance by 2026-02-16):

- **An intermediary excludes business associates, covered entities and Part 2 programs** (§ 2.11). An HIE that is a
  business associate, or a qualified service organization that is one, isn't an intermediary, and the
  intermediary's consent and list-of-disclosures rules don't apply to it.
- With a single consent for all future treatment, payment and operations, Part 2 records may be used and redisclosed
  as HIPAA allows, except in proceedings against the patient. **Recipients aren't required to segregate or segment
  them.** Segmentation stays voluntary, and **DS4P, as adopted in ONC's certification criteria (45 CFR 170.315(b)),
  is named as an acceptable means** of protecting them from use in such proceedings.

Part 2 works the other way round from the rest: **its records are closed unless a consent opens them**, where a
lockbox closes records that are otherwise open. Since 2024, a single consent for treatment, payment and operations
opens them for those purposes to covered entities and business associates, leaving proceedings against the patient
closed.

### 2.3 The EU: the GDPR (2016/679) and the EHDS (2025/327)

| Provision | What it says |
|---|---|
| GDPR Art. 18(1)–(2) | Restriction of processing on four grounds (accuracy contested, unlawful processing, data kept for legal claims, an objection pending). **Once restricted, the data is only stored**, and processed only with consent, for legal claims, to protect another's rights, or for an important public interest. |
| GDPR Art. 18(3) | The person is told before a restriction is lifted. |
| GDPR Art. 19 | The controller tells each recipient of a restriction, unless that is impossible or disproportionate. |
| GDPR Art. 21(1) | The right to object to processing based on Art. 6(1)(e) or (f); processing stops unless there are compelling legitimate grounds. |
| GDPR Art. 28(3)(e) | A processor helps the controller answer data subjects' rights, by technical and organisational measures. |
| EHDS Art. 8 | A person may restrict health professionals' and providers' access to all or part of their data. **The fact of the restriction is not visible to providers.** Member States set the rules and safeguards. |
| EHDS Art. 10 | Member States may give a reversible opt-out from access through EHR services, with access still allowed to protect vital interests. |
| EHDS Art. 11(5) | Providers aren't told the restricted content. Access may be granted **to protect the person's vital interests**, and each such case is logged and easy for the person to see. |
| EHDS Art. 9 | A person may see each access: who, when, which data, for at least three years. |
| EHDS Art. 71 | Opt-out from secondary use, at any time and without reason, reversible. Permits issued before the opt-out aren't affected. |
| EHDS Art. 105 | Articles 3 to 15 apply from **26 March 2029** to patient summaries, e-prescriptions and e-dispensations, and from **26 March 2031** to medical imaging, test results and discharge reports. Chapter IV, which includes Art. 71, applies from 26 March 2029. |

## 3. What they have in common, and where they differ

**In common: keep, but don't let out.** Every rule leaves the data stored (PHIPA s. 19(2), GDPR Art. 18(2)) and
restricts who it goes to, for what purpose. Each allows a defined override, which is recorded. None asks for
deletion. So one mechanism fits all of them: a restriction is kept beside the data, checked wherever data leaves,
and overridden only on a stated ground, with a record of it.

**Where they differ:**

| | Ontario (PHIPA) | US (HIPAA) | US (Part 2) | EU (GDPR Art. 18) | EU (EHDS Art. 8) |
|---|---|---|---|---|---|
| Default | open; the person closes it | open; the person asks, the entity agrees (must for paid-in-full to a plan) | **closed**; consent opens it | open; restricted on four grounds | open; the person restricts it |
| Purposes restricted | health care uses and disclosures (ss. 37(1)(a), 38(1)(a), 50(1)(e)); not planning, quality, payment, risk of harm | treatment, payment, operations; not those of § 164.512 | treatment, payment, operations (§ 2.26) | all processing but storage | access by providers |
| Override | risk of serious harm (s. 40); in the EHR, consent or risk of harm (s. 55.7) | emergency treatment; ask the recipient not to pass it on | bona fide medical emergency (§ 2.51) | consent, legal claims, another's rights, public interest | vital interests (Art. 11(5)) |
| **The recipient told** | **yes, that the record is incomplete** (ss. 20(3), 38(2), 50(2)); in practice an alert and a mark on each record (OLIS, the EHR) | no duty | the § 2.32 statement on consented disclosures | each recipient told of the restriction (Art. 19) | **no: the fact isn't visible** (Art. 8) |
| The person told | of an EHR override (s. 55.7(7)) | before a termination takes effect on new data | in the patient's record (§ 2.51) | before it's lifted (Art. 18(3)) | of each override, in the log (Art. 11(5)) |

The notice to the recipient is the one real conflict: PHIPA requires it, and EHDS forbids even showing that a
restriction exists. So the notice can't be one fixed behaviour. It is decided for each recipient (§5, L6).

## 4. Where the pipeline stands

**Its role.** Under PHIPA the pipeline is the custodian's agent (s. 17), or a service provider that isn't an
agent (O. Reg. 329/04 s. 6(1)). Where it serves several custodians, it is a health information network provider
(s. 6(3)). It is a business associate under HIPAA, possibly a qualified service organization or intermediary
under Part 2 (security/CLEARINGHOUSE-PART2.md), and a processor under the GDPR. In every case **the decision is
the custodian's or controller's**. The product has to let them carry it out and show that it was carried out.
As an agent, it must follow a restriction the custodian imposes (s. 17(4)(a)). As a service provider that isn't an
agent, it may not disclose at all (s. 6(1)), so a disclosure through it is the custodian's.

**Who is a health information network provider** (O. Reg. 329/04 s. 6(2), read on e-Laws 2026-12-23): whoever
serves two or more custodians, primarily so they can disclose health information to one another electronically,
agent or not. The regulation doesn't use the term "electronic service provider"; s. 6(1) covers any supplier of
electronic services that isn't an agent. Sections 6.1 and 6.2 are revoked. What s. 6(3) asks of a provider, and what
the product gives it:

| s. 6(3) | Asks | From the product |
|---|---|---|
| 1 | Tell custodians at the first reasonable opportunity of an unauthorized access, use, disclosure or disposal | the audit journal and its alerts; the telling is the operator's |
| 2, 3 | A plain-language description of the services and safeguards, for custodians and the public, with the provider's policies | to be written by the operator |
| 4 | On request, a record of every access and transfer: who, when, to whom | the access log ([ACCESS-LOG.md](ACCESS-LOG.md)) |
| 5 | A written assessment of threats, risks and effects on privacy, given to each custodian | to be written by the operator; the security documents are its input |
| 6 | Subcontractors bound to the same restrictions | the operator's contracts |
| 7 | A written agreement with each custodian: the services, the safeguards, compliance with the Act | the operator's contracts |

The operator is the buyer, or the vendor under a managed service (security/KNOWN-GAPS.md §4).

**What it has:**

- **DS4P labels** from C-CDA at three levels, with handling codes on resources and the high-water confidentiality
  in plain on the gold row (DESIGN.md (fe), (ff)), and **labels a feed or facility must carry**, whatever the
  format (DS4P-TAGGING.md, built 2026-12-21): an intake or facility declared `part2` or `specialty` in
  `sdh.labels`, its labels put on every resource at transform, and every stage's rows carrying `confidentiality`
  and `policy` in plain (records table fields 33 and 38) and a landing-prefix facility's digest (field 39).
- **Restricted records refused** in the tier-0 views (`shape`, `coverage`, at convert and transform), audited as
  `outcome` `restricted`: a row is restricted by its labels (`CommittedRecords.Row.restricted()`: confidentiality
  `R` or `V`, or any policy code).
- **The patient index** (DESIGN.md (ha)): keyed hashes of each patient identifier, pointing to the records, and
  `find-items`, which lists a patient's records.
- **One way out of gold:** the transform stage seals `record.transformed` to the consumer key, and every consumer
  opens records through `QueueReader`, which audits each read with the reader's name and purpose of use
  (`reader.record_read`). No reader is built yet (STAGES.md §17, decision 4).
- **Operator views that show content:** `export`, `restore`, `patients`, `find-items`, `lineage`, `replay`,
  `audit-find`, and the tier-1 and tier-2 views of a debug case. The access log will be added to these.
- **Grants:** short, approved, audited grants for debug cases (DEBUG-ACCESS.md, DA5), and `phi.break-glass` with
  four eyes for a plaintext restore.

**What it lacks:** any notion of a person's instruction. Nothing records one, matches it to records, checks it
where data leaves, or tells anyone it was applied.

## 5. Choices, decided

**Decided 2026-12-21:** the user chose the recommendation for every choice (the "Recommended" column), with these
additions: L7, a buyer's lengthening of consent overrides is capped at 7 days and off by default; L8, an unreadable
register is an availability incident in the runbooks; L9, Part 2 handling is switched on only once counsel confirms
§8 question 6, and until then a Part 2 intake keeps a pipeline of its own (HIPAA.md §4.5). Counsel's other
questions (§8) don't block building.

| # | Choice | Recommended | Alternatives |
|---|---|---|---|
| L1 | **Where it is enforced** | **At the pipeline's exits:** gold's readers (through `QueueReader`) and every operator view that shows content, **every path tested** (Decision 144 found a flag that a roster bypassed). Restricted records are still stored and processed into gold (PHIPA s. 19(2); GDPR Art. 18(2) storage) | Hold restricted records out of gold (against no-lost-data and accounting, and a record restricted later would have to move); carry the restriction only, enforcing nothing |
| L2 | **How an instruction arrives** | **A FHIR R4 `Consent`** (§6.2), mainly **kept in step from the custodian's own consent system** (a signed feed of Consents, the source of truth), and also through a control operation for a custodian without one | Operator commands only (doesn't scale, and copies a decision the custodian has already recorded); a list file sent with an intake; reading consent documents in the feed |
| L3 | **How finely it is scoped** | **Patient**, and optionally **category** (FHIR resource type or document type), **a specific document** (by the source's document identifier), **an encounter** (Decision 144's accepted system scoped by encounter), **period of the data**, **source** (intake or facility, standing for the authoring organisation), **recipient** (a reader, or a named operator of the pipeline: Decisions 102 and 290 turned on one person), and **purpose**. Purpose defaults to health care, since that is all PHIPA's lockbox restricts, but any purpose is accepted (Decision 168's was education). These cover the IPC's forms of lock and FHIR's Canadian sample cases (§2.1, §6.2) except a particular agent or class of agents within a recipient (a person, or physicians or nurses): the pipeline's readers are systems, so that part is the recipient system's, and the restriction is passed to it (§6.5) where the reader's notice setting allows | Patient only; codes inferred from clinical content (a labelling service's job, §7) |
| L4 | **Where restrictions are kept, and records already in gold** | **A restrictions register** in Postgres (§6.1). Each restriction is resolved to the records it covers, through the patient index for records already stored and at transform for new ones. **Gold is never rewritten.** A withdrawal ends a restriction without removing it | Rewriting gold rows or labels when an instruction arrives (changes stored records); checking each record's patient at read time (the reader would need the pipeline's ID key) |
| L5 | **What a reader gets for a restricted record** | **The record without the restricted resources**, or nothing when the whole record is covered or the category can't be told, as OLIS removes blocked tests and as O. Reg. 329/04 s. 18.4(3) falls back to all the data. Values are never masked. What gold holds is unchanged | Always the whole record withheld (holds back too much: one restricted result blocks a whole summary); masking values (changes content) |
| L6 | **Telling the recipient** | **Decided per reader:** `phipa` marks what it gets as incomplete (ss. 20(3), 38(2), 50(2)), never saying what was left out; `none` gives no sign (EHDS Art. 8). The default comes from the jurisdiction setting. A pipeline under both `ontario-phipa` and `eu-ehds` must set it for each reader, or the stage refuses to start | One behaviour for all (breaks one rule or the other) |
| L7 | **Overrides** | **A break-glass grant on the DA5 machinery:** one reader or operator, a ground from the jurisdiction's list (§6.6), a short lifetime (OLIS's: 8 hours on express consent, 4 for risk of harm; a buyer may lengthen consent overrides to at most 7 days, off by default), audited. Express consent and emergencies are granted by one person, who **records the consent or purpose and re-authenticates** (as Decision 144 accepted), and are reviewed afterwards; other grounds need four eyes. **Every ground the law gives is always available** (the IPC's 2021 finding); risk of harm to the person and to others are separate grounds, since their notices differ. Each override emits a notice event for the custodian's privacy official | A reason only, with no grant; no override in the product, leaving it outside the pipeline |
| L8 | **When restrictions can't be read** | **Fail closed:** `QueueReader` refuses to open a record, operator views refuse, and an alert fires (O7). An unreadable register is handled as an availability incident in the runbooks: a leaked locked record can't be undone, a delayed read can | Fail open and log it |
| L9 | **Part 2 records** | **Closed by default:** a record labelled Part 2 (told from the gold row before decrypting, §6.4a) goes only to readers that a permitting `Consent` names. A single consent for treatment, payment and operations opens it to readers declaring those purposes; no reader declaring a legal-proceedings purpose gets it without a specific consent. Every record it opens carries the policy `42CFRPart2` and the refrain `NORDSCLCD`, so the reader attaches the § 2.32 statement; this is the DS4P labelling the 2024 preamble names as acceptable. **Switched on only once counsel confirms the pipeline is a business associate or qualified service organization (§8 Q6)**; until then, a pipeline of its own | Treated as any record, with Part 2 left to the reader; a pipeline of its own only (today's interim, HIPAA.md §4.5) |
| L10 | **Who may make or end one** | **A new permission, `consent.manage`**, for the control operation; the custodian's feed is signed by a key the pipeline trusts. Both are audited, and neither audit event names the patient | `phi.export`; no operator operation at all |

## 6. The design, as recommended

### 6.1 The restrictions register

Two tables in the transform stage's registry schema, because the transform stage already answers for the whole
pipeline (ACCESS-LOG.md §6.1). Built in LB1 as `sdh_restriction` and `sdh_restricted_record`
(`RestrictionRegister`, connector-core).

**`restriction`**: one row for each version of each instruction.

| Column | Holds |
|---|---|
| `restriction_id`, `version` | the Consent's identifier (`system|value`) and the version the register gives it: a Consent unlike the latest is a new version, the same one again changes nothing (told by a keyed digest, `consent_digest`). The Consent's `meta.versionId` isn't used |
| `status` | `resolving` (new, until matching has run: each record it is found to cover is held back whole from every reader meanwhile, L8), `active` (matched), `superseded` (a later version replaced it), `withdrawn` (an `inactive` Consent). Ended is told from `ended_at`, not stored |
| `kind` | `deny` (a lockbox, a § 164.522 or § 2.26 restriction, GDPR Art. 18, EHDS Art. 8) or `permit` (a Part 2 consent) |
| `basis` | `ontario-phipa`, `hipaa-164.522`, `hipaa-164.522-paid-in-full`, `part2-2.26`, `part2-consent`, `gdpr-18`, `gdpr-21`, `eu-ehds-8`, `eu-ehds-10`, each mapped to the Consent's `policyRule` (§6.2) |
| `subject_key` | the keyed hashes of each patient identifier, as the patient index keys them, so matching is a key equality |
| `scope` | categories, period of the data, sources, recipients, purposes, in plain: none of them is PHI by itself. A specific document is kept as the identity digests C-CDA and FHIR would give it, never its identifier |
| `consent` | the Consent resource in full, sealed under the register's own KEK (`sdh.crypto.keys.restrictions-kek`) with a data key of its own, since it names the patient |
| `source`, `received_by`, `received_at`, `effective_at`, `ended_at`, `withdrawn_at` | where it came from (`feed` or `operator`, and which intake or principal), and when |
| `passes`, `matched_at`, `tested_at` | added in LB2: the passes over stored records run, when the last started, and when the version was tested and made active |

**`restricted_record`**: the records each version covers, as found.

| Column | Holds |
|---|---|
| `restriction_id`, `version` | the restriction |
| `record_id`, `generation` | the gold record, as messages name it |
| `resources` | the entries covered within the record, or `all`. As built in LB3: `all`, or a JSON array of the Bundle entries covered, each its `fullUrl` or `Type/id`, as `QueueReader` reads it; anything else it reads as `all` (fail closed). Written by LB2's matching, after a data-scoped exception has taken out what it lets through |
| `found_at`, `found_by` | when, and whether it was found from the patient index (stored records) or at transform (new ones) |

Neither table holds content. `restricted_record` reveals that a record is restricted, so only `QueueReader`, the
transform stage and the control API read it. As built: the transform stage owns both tables, so its control API
reads them too; no other stage's role has them. Gold's readers get a role of their own,
`restrictions_reader_<pipeline>` (`postgres-layout.sql`, marked `sdh:restrictions-reader`), which the transform
stage grants, at each start, `SELECT` on `sdh_restricted_record` and on `sdh_restriction`'s plain columns, never
`subject_key`, the sealed Consent or who sent it. The buyer gives that role to each reader's login.

### 6.2 How an instruction arrives

A FHIR R4 `Consent` (§10), validated before it is taken:

- `status` `active` or `inactive` (a withdrawal);
- `scope` `patient-privacy`; the R4 rule ppc-2 then requires a patient;
- `patient`: a reference to a **contained `Patient`** holding every identifier the custodian knows for the person.
  A `Reference` carries only one logical identifier, and matching is by identifier (§6.3);
- `policyRule` (R4 rule ppc-1 needs it or a `policy`): the basis. Where HL7 has a code, it is used: `hipaa-self-pay`
  (consentpolicycodes; `HIPAASelfPay` from v3 ActCode too) for the paid-in-full restriction, which must list
  `HPAYMT`, `HOPERAT` or both as its purposes and no other (`self-pay-purpose`; DESIGN.md (ku)), and from v3
  ActPrivacyLaw `HIPAAConsent` (§ 164.522) and `42CFRPart2` (a deny is § 2.26, a permit a § 2.31 consent).
  `GDPRCONSENT` names consent as the lawful basis, not a restriction, so it names no basis here (corrected in LB1).
  HL7 has no code for PHIPA, GDPR Art. 18 or 21, or EHDS, so those come from a code
  system of the product's own, published with its FHIR package (TRANSFORM-PROVENANCE.md). The extensible binding
  allows it. Note that R4's `hipaa-restrictions` means § 164.510, not § 164.522;
- `provision.type`: `deny`, or `permit` for Part 2;
- optionally, in the provision:
  - `period`;
  - `actor`: a `role` and a `reference`, by identifier, to an `Organization`, or a `Device` for one of the
    pipeline's registered readers. As built, the role is from v3 ParticipationType: `IRCP` or `PRCP` names a
    recipient, `AUT` or `CST` a source (L3); any other is refused, since the register couldn't tell which it is;
  - `purpose` (v3 PurposeOfUse, such as `TREAT`, `HPAYMT`, `HOPERAT`). R4 says an operation must have all the
    purposes listed, so a Consent naming several purposes means all at once. A Consent meant as "any of these" is
    sent as one provision for each purpose;
  - `class` (resource types), `code` (document types), `dataPeriod`, and `securityLabel`;
  - `data`, with `meaning` `instance`: a specific document, by the source's own document identifier, matched through
    the identity digest the record stages already keep (DESIGN.md (is));
- **one level of nested provisions** of the opposite type, for "opt-out with exceptions", such as deny all except to
  one recipient. Deeper nesting is refused.

**As built in LB1** (`ConsentProfile`, connector-core): also `action` limited to `access`, `use` and `disclose`
(consentaction; `collect` and `correct` aren't the product's to limit), `code` to LOINC document types, a
`securityLabel` to the pinned lists (DS4P-TAGGING.md T6), a `category` required (R4), a modifier extension refused
(its meaning can't be known), and bounds: 64 KiB, 32 identifiers of the person, 64 entries in a list. A date with no
time is read in UTC, an end up to the start of the next day, month or year. Each refusal names its reason
(`ConsentRefusal`: 28 of them) and where, never a value. LB3 adds a `permit` basis of the product's own,
`consent-directive`, for a consent that opens a record its source blocked (§6.3).

FHIR's Canadian sample cases for withholding or withdrawing consent are a domain (lab, imaging), a specific record, a
provider organisation, an individual within one, and records authored by an organisation. The register carries all
of them except the individual (L3).

A Consent the pipeline can't carry out exactly is refused, and the reason is returned, never applied loosely. For
example, a provision on a clinical code would need inference (§7).

**From the custodian's consent system:** a signed feed (a FHIR Bundle of Consents, a full set or changes) through
an intake of its own kind, `consent`. It is stored and processed like any intake, but goes to the register rather
than to gold. **By an operator:** `restrictions add|withdraw|list` and `POST /restrictions`, under `consent.manage`
(L10), with the Consent on standard input.

**As built in LB6** (DESIGN.md (ki); the user's choices of 2026-12-22). **Not an intake:** a pipeline serves one
intake and keeps its register in its own database, so a consent intake would be a second pipeline. Instead **the
transform stage reads the feed itself**, `sdh.stage.consent-feed`, in its restriction duty (one pod, under the lease):
each `<name>.json` under the custodian's prefix, with a **detached signature** `<name>.json.sig` beside it (as WSTL
sets are signed: `cosign sign-blob` or `openssl dgst -sha256 -sign`; ECDSA P-256, RSA or Ed25519; base64 or DER),
checked against a PEM file of trusted keys. A file is read whole (64 MiB at most), known by its SHA-256 and taken
once: **kept sealed** under `restrictions-kek` in the stage's own schema (`sdh_consent_feed`, chunked) before any of
it is taken, so what the register holds can always be traced to the file, and a stage stopped part way finishes from
its copy. Each entry is checked against the profile and taken with source `feed`; one refused is counted by its reason
and the rest taken. A file unsigned after `settle`, signed by no trusted key, too large or not a Bundle is refused,
noted and left where it is; a signature sent later is tried. A Bundle of type `searchset` is a **full set**: the
feed's restrictions in force it leaves out are **reported** (`consent_feed.absent`, and a count on the file), **never
withdrawn**: a short or faulty export must not lift a person's restriction without anyone deciding to. A withdrawal is
an `inactive` Consent, from the feed or an operator. **By an operator** (`ConsentCommands`; CLI and control API):
`restrictions`, `restriction-add` (the Consent on standard input, or as `consent` in the body of `POST
/restrictions`), `restriction-withdraw` (`POST /restrictions/withdraw`; takes the latest Consent as `inactive`) and
`consent-feed` (the files read), all under `consent.manage`. **Each new restriction's first pass runs as it is
received**, by the feed or the operation, so the second follows one interval later rather than two; a guarded count
keeps a pass run at once and the duty's from both counting. Limits: a full set must be one file, and the feed is read
from an object store only (no push or SFTP yet; KNOWN-GAPS.md).

### 6.3 Matching records

- **Records already in gold:** when a version is made active, the transform stage finds its records through the
  patient index (as `find-items` does), reads each to resolve the resources in scope, and writes
  `restricted_record`. It covers every record gold holds, whatever its age: the instruction isn't retroactive for
  past disclosures (s. 19(1)), but it governs every read from then on.
- **New records:** the transform stage already reads each output's patient identifiers for the index. In the same
  pass it matches them against active restrictions and writes `restricted_record` in the batch's commit, before the
  message is sent.
- **The gap between them:** a restriction made while a batch is in flight is resolved again after one maintenance
  interval, from its `effective_at`. Until both passes have run, the restriction's status is `resolving` and readers
  treat each record it has been found to cover as wholly restricted (fail closed, L8; "Meanwhile", below).
- **Identifiers are matched exactly.** The pipeline has no master patient index (ACCESS-LOG.md §9). The custodian
  sends every identifier it knows for the person, each with its issuer (Ontario Health's form takes a health card
  number, or an MRN with the organisation that issued it), and the documents say so.
- **Each restriction is tested once resolved,** as Ontario Health's policy tests each directive: the transform stage
  opens a sample of the covered records as a reader the restriction covers, and one record it doesn't cover as a
  reader it does, and records the result (`restriction.tested`). A failure leaves the restriction `resolving` (fail
  closed) and alerts.
- **As built in LB2** (DESIGN.md (kf)), on a transform stage given `sdh.crypto.keys.restrictions-kek`:
  - **What a restriction covers of a record** (`RecordCoverage`, connector-core): the document's type (`codes`, its
    Composition's `type`), the document itself (`documents`: the Bundle's identifier, the C-CDA its Composition's
    `relatesTo` names, or, at transform, the identity of the document it was made from) and its sources (the
    identifiers of the Organizations its Composition's `custodian` and `author` name) decide whether it is covered at
    all; resource types (`classes`), labels on a resource or on the Bundle (`labels`) and the time of the data decide
    which entries. A resource's time is the first of its effective, onset, occurrence, performed, authored, recorded,
    period, date, issued or created times, else its document's, a partial date standing for its whole year, month or
    day. Where a record doesn't say what a list asks, a deny covers it and a permit doesn't. An exception naming no
    reader is taken out; one naming a reader is the reader's (above). Covering every entry is written as `all`; a
    record that isn't a Bundle, or an entry with no `fullUrl` or `id`, is all a deny's and none of a permit's.
  - **New records** (`RestrictionMatching`, connector-record-stage): for each FHIR record the batch stores whose
    patient keys a resolving or active restriction holds, read in the pass that writes the patient index; the rows
    are written before the patient index and the records. A register that can't be read fails the batch, which is
    tried again: nothing is stored unmatched.
  - **Stored records** (`RestrictionPasses`, a duty of the transform stage, every minute on one pod): a first pass as
    soon as the restriction is seen, a second once every batch running at the first has ended, by the stage's claims
    (at the soonest a minute after the first started, at the latest `sdh.maintenance.interval`, 1 hour), each
    through the patient index (every day it holds), reading each record found. A record found twice is written once.
    Each pass is audited (`restriction.matched`, with how many records, never which).
  - **The test** (`RestrictionCheck`, connector-queue-reader): after the second pass, up to three covered records and
    one record the restriction doesn't list are decided as `QueueReader` decides them, the version taken as active,
    for a reader it covers (its first recipient and purpose, or `TREAT`). A deny must hold back each sampled record
    and not the other; a permit must open each, closed as its basis closes records, and not the other. Passed, it is
    made active; failed, it stays resolving, is audited as a warning (`restriction.tested`) and is tested again at the
    next run. A restriction whose period is over is made active untested. The test decides from the register;
    `BundleFilter`'s leaving out is tested apart.
  - **Meanwhile:** a resolving version holds back from every reader each record it has been found to cover. A record
    not yet found, between a restriction's receipt and its first pass (a minute at most), isn't held back: LB6 runs
    the first pass as each restriction is received, so a custodian's instruction is matched before the operation
    returns.
  - **Limits:** matching is by identifier, exactly (above); a specific document named by its C-CDA `setId` is found
    only in records stored after the restriction (gold keeps the C-CDA's `id`, in `relatesTo`, not its `setId`);
    a restriction's scope that can't be read covers all of a record, and a permit's then opens nothing (§6.4).
- **A block set in the source,** as OLIS's record-level block is set in the order or result message, arrives as a
  label on the record, not as a Consent: one of HL7's three refrains against disclosure, `NOAUTH` (not without the
  person's authorization), `NODSCLCD` and `NODSCLCDS` (not without their consent directive). **Decided by the user
  2026-12-22 as option 2** (DESIGN.md (ke)), replacing the buyer-named policy codes the alignment had proposed
  (`sdh.restrictions.block-policies`, never built): those are handling codes, which DS4P-TAGGING.md T1 keeps inside
  the record, so T1 is amended to keep these three, and only these, in plain in the gold row's `policy` column
  beside the policy codes. A blocked record is closed as a Part 2 record is: held back from every reader, opened
  only by a `permit` that names the reader, of the basis `consent-directive` (the product's own code, added for
  it) or a Part 2 consent, or by an override (§6.6). No withdrawal removes the block itself. Confidentiality `V` was
  rejected as the signal (the floor raises a Bundle to its resources' highest, so it would hold back far too much),
  and so was a whole source declared blocked (OLIS blocks a record, not a source). HL7 v2, which carries OLIS's own
  flag, is future work; a C-CDA sender's DS4P refrains block today, as do an intake's or facility's `handling`.
  **Reading the flag is the product's job, not a later system's** (2026-12-23): once dropped it can't be recovered.
  OLIS isn't supported in either format until its flag is read and tested (DEPLOYMENT.md, "Formats").

### 6.4 The exits

| Exit | What happens to a restricted record |
|---|---|
| **`QueueReader.openRecord`** | Reads `restricted_record` for the record. If a restriction covers this reader (by name and declared purpose), it returns the record without the covered resources, or `RecordRestrictedException` when all are covered. A `permit` (Part 2) opens a record only to a reader the consent names. Audited as `reader.record_read` with `outcome` `restricted` or `partial` |
| **The transform stage's message** | Unchanged: the message names the record, never its content. The check is at the read, so a record restricted after its message was sent is still held back |
| **Operator views** (`export`, `restore`, `lineage`, `replay`, debug tiers 1 and 2, `find-items` results) | Refused for a restricted record, as restricted records are for tier 0, unless a grant covers it (§6.6) |
| **The person's own request** (`patients` and the access log, run for the person) | Not restricted: a lockbox limits use and disclosure by others, not the person's own access (PHIPA Part V; HIPAA § 164.524, outside what § 164.522(a)(1)(i) restricts) |

**As built in LB4** (DESIGN.md (kg)). An operator is refused a record if a deny covers it that is resolving, or active
and in force, whatever recipient or purpose the deny names and whatever of the record it covers: an operator is no
reader a restriction names, and a view shows the record whole. A permit opens nothing to an operator. The register
keeps each covered record's item and number in the item (`item_id`, `seq` on `sdh_restricted_record`), which its
earlier forms share, so the split and convert stages refuse its source file and its converted form too; a view of a
whole item (`restore`, `lineage` without a record) is refused if any of its records is held back. The transform stage
reads its own register; split and convert read it through `restrictions_reader_<p>`, named by
`sdh.stage.restrictions-schema` (CONFIGURATION.md). A register that can't be read refuses the view (L8).

| View | As built |
|---|---|
| `export` (a failure), `shape`, `coverage` (one record) | refused before the record is read; audited `outcome` `lockboxed` |
| `shape`, `coverage` over a span | held records left out unread and counted with the refused (`refused_count`) |
| `lineage`, `replay` (debug tiers 1 and 2) | refused, even under a debug grant; opened to an operator by an override grant over every restriction covering the record (§6.6) |
| `find-items` | held records left out unread and unlisted, counted in `refused_count` |
| `restore` (split: the source file) | refused if any record split from the file is held back |
| `patients`, `access-log` | let through: the person's own request |
| `audit-export`, `audit-find` | not asked: the journal holds no record's content |
| `retry`, `retry-run`, `producer-report` | not views: a retry sends the record back through the pipeline, and the producer report never quotes a value |

**Every path is listed.** `Operation.lockbox()` says how each operation stands (`ASKS`, `OWN_REQUEST`,
`NO_RECORD_CONTENT`), and `OperatorViewsTest`, in each stage's module, fails for any command that reads PHI (by its
permission, `data.shape` or `phi.*`, or its kind, `SEALED`) and says nothing. The control API runs the same
operations, so its routes are covered with the CLI's. **Limits:** a record that failed at transform has no gold record
and so no row in the register, so its earlier forms aren't held back by a restriction (the failure's own labels still
restrict its tier 0 view); a record matched only by a document `setId` (§6.3) is held back once it is matched.

**Two faults found 2026-12-30** by the sandbox's `csv-privacy-check`, both fixed (DESIGN.md (lu)):

- **A record that came twice was held back once.** Two items can hold the same record: a CSV row in two extracts that
  overlap, or a document sent again. Both have one record ID, and the register kept one row for it, naming the first
  item. Gold's readers look records up by ID, so they were refused both. The operator views look them up by item, so
  they showed the second copy. And a purge of the first item took the only row, after which readers would have been
  given the second copy too. The register now keeps a row for each copy.
- **A record its source blocked stopped the operator commands that met it.** The operators' own reader refused it, and
  nothing expected that: `lineage` answered `500`, and `patients`, the person's own request, would have failed for
  anyone with a blocked record. Now `sourceBlocked` is asked first: a view that shows content is refused (`409`,
  `lockboxed`) whatever grant the operator holds, `find-items` leaves the record out and counts it, and the person's
  own request, a retry and the producer's report read it.

**Reading gold's tables directly, bypassing `QueueReader`, defeats this,** and only an approved reader could: gold is
encrypted, and only the transform stage and the readers the privacy official approves may unwrap the FHIR KEK
(security/KEYS.md §4.1). In the reference setup the gold bucket's policy also refuses everyone else its objects, and
row security keeps gold's catalog rows from other logins (DESIGN.md (jl)). An approved application that leaves the
library out isn't stopped, since the library runs inside it; the documents require it, and the store's own access log
shows reads the audit journal lacks.

**A reader can't opt out where a register is kept** (DESIGN.md (kv)): the transform stage marks gold's table, and a
reader built `unrestricted()` is refused at its first read of it. `operatorView()` is for the product's own tools
alone.

### 6.4a Labels and a person's restriction

Two things restrict a record, and the exits treat them apart:

- **Its labels** (DS4P-TAGGING.md): what the record is. They make the tier-0 views refuse it, and they travel to
  every reader inside the record. **They don't by themselves stop a reader**, except a Part 2 label (L9) and a
  source block (§6.3). A reader that should not see specialty records at all says so by its purposes and the
  custodian's Consents, not by the product reading `R` as "deny".
- **A person's restriction** (the register): who may not see it. It stops readers and operator views, as §6.4 says.

**How a reader tells a Part 2 record, before decrypting:** `QueueReader` reads the gold row and treats the record
as Part 2 if any of these hold:

1. its `policy` names `42CFRPart2` (every record transformed under a `part2` declaration, and any whose sender
   labelled it so);
2. the pipeline's intake is declared `part2` in the reader's copy of `sdh.labels` (a gold table is one pipeline's,
   and a pipeline is one intake);
3. its `facility` is the digest of a prefix facility declared `part2` there.

Items 2 and 3 cover **records already in gold from before a declaration** (DS4P-TAGGING.md §5.8), which carry no
Part 2 policy: the declaration applies at the read, so gold isn't rewritten and no restriction without a patient
is needed. A register restriction always names a person (ppc-2), so "a restriction scoped to the source" alone
isn't one. **An organization facility** (told from the record's content) declared `part2` after its records
reached gold isn't on the row; those records need the reprocess DS4P-TAGGING.md §5.8 describes, and until then the
interim in HIPAA.md §4.5. A reader without the current `sdh.labels` refuses to start (`restrictions-part2`,
§6.8), so it can't miss a declaration. A record's Part 2 status can only be added this way, never removed: a
lowered declaration is refused at start under the profile (`labels-lowering`).

### 6.5 The notice to the recipient

For a reader set to `phipa` (L6), a record returned with resources left out carries `REDACTED`
(v3-ObservationValue) in its Bundle's `meta.security`. HL7 defines that code as a flag, used per applicable policy,
telling a receiver that some portion was filtered out (§10), so no code of the product's own is needed. It is also
flagged in `QueueReader`'s result, so the reader's system can show it in whatever form the custodian decides. It
never says what was left out or why. A record withheld whole raises `RecordRestrictedException`, which is the
notice in that case: as OLIS warns of a block whether or not anything is returned. For `none`, `REDACTED` is not
added, a withheld record is reported as not found, and the returned Bundle is indistinguishable from one that never
held those resources.

A record a Part 2 `permit` opens carries the refrain `NORDSCLCD` (no redisclosure without a consent directive) and
the policy `42CFRPart2`. `QueueReader` tells the application it is one (`Opened.part2`); **the application attaches
the § 2.32 statement, and the copy of the consent or explanation of its scope that § 2.32(b) asks for.** The reader
gives it neither text yet, and a Part 2 consent opens SUD counseling notes with the rest of the record, though §
2.31(b) asks for a consent of their own: both are to be closed before Part 2 handling is switched on (KNOWN-GAPS.md).

**As built in LB3** (DESIGN.md (ke); `Lockbox`, `BundleFilter` and `QueueReader` in connector-queue-reader):

- **Every reader outside the stages says whether the lockbox applies:** `restrictions(dataSource, schema)`, as a login
  holding `restrictions_reader_<p>`, with a declared `purpose` (else it doesn't build), or `unrestricted()`. The
  reader's own identifiers (`identifier(system, value)`) are what a Consent's recipients are matched against; a
  reader with none is held to every restriction that names any recipient and opened by no consent that does.
- **Before anything is decrypted,** the reader reads the row's `policy` and `facility` and the register's rows for
  the record (resolving and active versions), and decides:
  - a `deny` in force applies to a reader it names (or any, if it names none) for a purpose it lists (or any). A
    nested `permit` naming the reader by recipient or purpose, with no data scope, lifts it; one scoped by data as
    well isn't applied by the reader, so it holds back more, never less. R4's "all purposes at once" reading is not
    used for a deny: a deny listing several purposes applies to a reader declaring any of them (fail closed);
  - a version still `resolving` holds back the whole record from every reader;
  - a closed record (Part 2 once `part2(true)`, or blocked at its source) needs a `permit` that lists the reader's
    purpose (a permit listing none opens nothing, so no legal-proceedings reader gets one without a specific
    consent) and names the reader or no recipient; for Part 2, a Part 2 consent. Its `resources` limit what it
    opens.
- **What the reader gets:** the record as stored, streamed, if nothing applies; otherwise, in memory, without the
  entries held back, every reference to them (by `fullUrl`, `Type/id` or absolute URL), the narrative of whatever
  referred to one, a Composition section left empty, a Provenance left with no target, and the Bundle's signature.
  A record that isn't a Bundle, has nothing left, carries a document (`Binary`, `Media`, an attachment with data or
  a URL) or is over 256 MiB is held back whole. `open(location, maxBytes)` returns it with `partial` and `part2`.
- **The notice:** `notice(PHIPA)` (the default) adds `REDACTED` and raises `RecordRestrictedException` for a record
  held back whole; `notice(NONE)` adds nothing and raises `RecordNotFoundException`. The Bundle's own
  confidentiality is left as stored, the highest of what it held.
- **The register unreadable:** `RestrictionsUnavailableException`, and no read audited.
- **The audit:** `reader.record_read` gains `outcome` (`read`, `partial`, `restricted`) and `restrictions` (each
  `<id>/<version>` that held some of it back), for a partial or a refusal.
- **A reader without the register** gets no closed record, and others as stored. Operator views are built
  `unrestricted()` until LB4 applies the register to them.

This is sender-side enforcement in the terms of HL7's FHIR DS4P guide (§10): the sender filters, and labels what it
sends. That guide has the sender decline a receiver whose labelling capabilities don't match. Here the equivalent is
the reader's registration (§6.8), which states its purpose and its notice setting.

### 6.6 Overrides

`restrictions override --reader <name> | --operator <id> --ground <ground> --for <duration>` makes a grant on the
DA5 machinery (DEBUG-ACCESS.md §7). The grounds for each basis:

| Basis | Grounds |
|---|---|
| `ontario-phipa` | `express-consent` (from the person or their substitute decision-maker, which the grant records, as Ontario Health's override does); `risk-of-harm-to-individual` and `risk-of-harm-to-others` (s. 40(1); in the EHR s. 55.7(2), (3), with the IPC notified for the second) |
| `hipaa-164.522`, `part2-2.26` | `emergency-treatment`; the returned record carries the refrain `NORDSCLCD`, the computable form of asking the provider not to use or disclose it further (§ 164.522(a)(1)(iv), § 2.26(a)(4)) |
| `part2-consent` | `medical-emergency` (§ 2.51) |
| `gdpr-18` | `consent`, `legal-claims`, `rights-of-another`, `public-interest` |
| `eu-ehds-8`, `eu-ehds-10` | `vital-interests` |

The grant records who gave the consent (the person or their substitute decision-maker) or the purpose, and the
granter signs in again to make it. `express-consent` is granted by one person for at most 8 hours by default; a buyer
may lengthen it to at most 7 days (a setting, off by default), the window the IPC accepted in Decision 144;
`emergency-treatment`, `medical-emergency`, both risk-of-harm grounds and `vital-interests` by one person for at most
4 hours, as OLIS's overrides last. Each is reviewed afterwards. Every other ground needs four eyes. A buyer can't
switch a ground off: the IPC's 2021 review found overrides that weren't possible on every ground the law gives, and
recommended people be told while they weren't. A grant can never override a `hipaa-164.522-paid-in-full` restriction
to a health plan: § 164.522(a)(1)(iii)'s emergency exception is for restrictions the entity agreed to, and since (ku)
a paid-in-full one reaches only payment and operations, never treatment. The person may withdraw it. Each grant emits
`restriction.overridden` (no patient named) and puts the case on the custodian's review list, so the custodian can
give the notices the law gives it (s. 55.7(7), § 2.51(c), Art. 11(5)).

**As built in LB5** (DESIGN.md (kh)). Grants are the transform stage's control API operations, not a CLI command:
`override-request` (permission `restriction.override`), then `override-approve` or `override-reject`,
`override-revoke`, `override-review` and `overrides` (`?unreviewed=true` for the review list), all
`restriction.review`. They are kept beside the register, where readers of gold can find the ones naming them; a
debug grant stays no override.

| Asked | As built |
|---|---|
| Grantee | an operator (control API principal) or a reader (one of its identifiers, `system|value`) |
| Over | one restriction (a deny), or, for a reader only, up to 100 gold records closed by their labels |
| Grounds per basis | as the table above; `gdpr-21` also takes `legal-claims` and `compelling-legitimate-grounds` (Art. 21(1)) |
| A closed record | Part 2 opens on `medical-emergency`; a source's block on consent or an emergency |
| One person | consent and the emergencies, in force at once if the caller signed in within five minutes (OIDC `auth_time`) or used a client certificate; never the CLI |
| Four eyes | every other ground: waits up to a day for someone with `restriction.review` who neither asked nor is the grantee |
| Lengths | 15 minutes at least; consent up to `sdh.stage.consent-override-max` (8 h, at most 7 days); emergencies 4 h; other grounds 24 h |
| Refused | a permit, a ground the basis doesn't give, any ground on `hipaa-164.522-paid-in-full` |
| A reader | a deny its grant overrides holds nothing back; a closed record opens; `emergency-treatment` adds `NORDSCLCD`; audited `outcome` `overridden` |
| An operator | a held record opens if every deny covering it is overridden for them; spans and `find-items` stay held |
| Audit | `restriction.overridden` (W) when in force, `restriction.override_ended` when revoked or expired; no patient named |
| Review list | grants that were in force and aren't reviewed, until reviewed by neither who asked nor the grantee |

### 6.7 Audit events and the access log

New events, with no patient named in any of them (AUDIT-EVENTS.md §1):

- `restriction.received`, `restriction.refused` (with the reason), `restriction.resolved` (records and resources
  found), `restriction.tested` (passed or failed), `restriction.withdrawn`;
- `restriction.overridden`, `restriction.override_ended`;
- `restriction.accessed`: a covered record read under an override or by a purpose the restriction doesn't cover, so
  a privacy official is told when a locked patient's record is opened (Decision 102); counted, never naming the
  patient;
- `reader.record_read` gains `outcome` `restricted` or `partial`, and the restriction ID.

The access log (ACCESS-LOG.md) shows a withheld read and an override as instances about the person, with the
ground. For EHDS Art. 11(5), the log is how the person sees an override.

### 6.8 The jurisdiction setting and checks

`sdh.compliance.jurisdictions` (ACCESS-LOG.md §8) gains a `hipaa` entry and `eu-gdpr`, beside `ontario-phipa` and
`eu-ehds`. Each sets the bases the register accepts, the override grounds, and the readers' default notice. Checks
at start:

| Check | Fails when |
|---|---|
| `restrictions-register` | the register or `restrictions-kek` can't be reached |
| `restrictions-notice` | a pipeline under both `ontario-phipa` and `eu-ehds` has a reader with no `notice` set |
| `restrictions-readers` | a reader has no declared purpose (a restriction can't be applied without one) |
| `restrictions-part2` | a reader is started without the pipeline's `sdh.labels` (it couldn't tell Part 2 records, §6.4a), or with a digest other than the transform stage's (the label ledger's), or Part 2 handling is switched on before counsel's answer is recorded (L9). An intake declared Part 2 with no Part 2 label is already `labels-part2` ([DS4P-TAGGING.md](DS4P-TAGGING.md) §5.6) |

The register works with no jurisdiction set. A US buyer under the `hipaa` profile alone uses it for agreed
restrictions, and nothing else changes for them.

**As built in LB7** (DESIGN.md (kj)). `hipaa` and `eu-gdpr` join `ontario-phipa` and `eu-ehds`; only the last two
turn the access log on. The bases each takes: `ontario-phipa` its own; `hipaa` the two § 164.522 bases and both Part 2
bases; `eu-gdpr` Art. 18 and 21; `eu-ehds` Art. 8 and 10; any of them the `consent-directive` permit. A Consent on
another basis is refused (`basis-jurisdiction`), a withdrawal never. Override grounds follow from the bases (§6.6).
**The transform stage records the pipeline's policy** at each start (`sdh_restriction_policy`, one row beside the
register, readable by `restrictions_reader_<p>`): its jurisdictions, what its `sdh.labels` declare Part 2, and
counsel's answer (`sdh.stage.part2-counsel`, new). The checks, as built:

- `restrictions-register` is a check of the settings (`ComplianceCheck`): a transform stage under any jurisdiction
  without `restrictions-kek`. That the register and key can be reached is the start itself: the stage doesn't start
  without them.
- `restrictions-notice`, `restrictions-part2` are the reader's own (`QueueReader` builds only if it fits the policy),
  since readers are the buyer's applications, not stages: notice unset under both `ontario-phipa` and `eu-ehds`;
  `part2(true)` before counsel's answer, or with `part2Sources` other than the transform stage's. The reader's
  `sdh.labels` digest isn't compared: what it declares Part 2 is.
- `restrictions-readers` was built in LB3: a reader with the register and no purpose doesn't build.
- The default notice per jurisdiction isn't set by the product: `PHIPA` stays the reader's default, and a reader under
  both must choose.

### 6.9 Retention and erasure

- A restriction is kept for as long as any record it covers, and then for as long as the audit journal, since
  it explains why reads were refused.
- A withdrawn restriction is kept, marked `withdrawn`, never deleted (§ 164.522(a)(3) documentation).
- A purge of records removes their `restricted_record` rows, once the item's files are rewritten (DESIGN.md (km)).
- The transform stage's `erase` deletes every row of the register, its grants, the consent feed's files and the
  policy, counts them in its certificate, and names `restrictions-kek` there; the key is then destroyed with the rest
  (RETENTION.md §6).
- **Moving to another key:** set `restrictions-kek` to the new KEK on the transform stage and its control API, with
  the old one still able to unwrap. Within one `sdh.maintenance.interval` the restriction duty moves every Consent
  and kept feed file to the new key (audited `restriction.rekeyed`) and keeps each version moved in the store's
  control log again, so a restore no longer needs the old key; disable the old one once no database backup from
  before the move is kept (KEYS.md §5). A restore puts back each version's copy under the key set, or else its
  newest: so set the key to be used before `restore-repair` (DESIGN.md (kn)).

### 6.10 Telemetry

O7 (OBSERVABILITY.md §9.1) is covered by these counts and alerts:

- counts of reads withheld and partial, by basis;
- restrictions received, refused and withdrawn;
- overrides by ground;
- the age of the oldest restriction still `resolving`;
- an alert when the register can't be read, or a restriction stays `resolving` past two maintenance intervals.

**As built in LB7:** the metrics and alerts in OBSERVABILITY.md O7 and §6.1. Withheld and partial reads are counted
by outcome, not yet by basis. "The register can't be read" is counted where the transform stage reads it (matching,
the passes); a buyer's reader that can't reach it throws `RestrictionsUnavailableException`, which the buyer's own
monitoring sees. The rules' tests (`prometheus-rules.test.yaml`) are written, to be run with `promtool` on the
sandbox (LB8).

### 6.11 Recovery (built 2026-12-22, DESIGN.md (kk))

Found after LB6 (the user's question on recovery, 2026-12-22): the register, its grants and the feed's ledger are in
the pipeline's database, so a restore of it to a point T took them back with it, and nothing put back what changed
since. Built before LB8, at the user's direction, so the runs can include it.

**Kept in the store as well as the database.** Each version of a restriction the register takes (a new one, a
change, a withdrawal), its Consent still sealed under `restrictions-kek`, and each state of an override grant
(asked, approved, rejected, revoked, expired, reviewed) is written to the transform stage's control log, the
`_control/` objects beside its tables that a restore of the database doesn't reach and that already keep purges and
erasures (DESIGN.md §18.6). It is written as soon as the change is made; the register marks each one kept, and the
restriction duty writes any that weren't (a store out of reach, a pod stopped between the two), so none is missed
or written twice. The first start after the upgrade writes every version already held. The log's objects name a
restriction by a digest of its name; inside, they hold what the register's plain columns hold, and the Consent
sealed.

**Put back at a restore.** `restore-check` on the transform stage reports each kept change the database lacks
(`to-replay`), and `restore-repair` puts it back:

| Kept change | What the repair does |
|---|---|
| A restriction's version the database doesn't hold | written again as received (same version, Consent, times, source and sender), resolving or withdrawn; the versions before it superseded; its first pass run, or left to the duty |
| A version the database holds with another Consent | nothing: `diverged`, for an operator to settle; the stage isn't `whole` until they do |
| A grant ended (rejected, revoked, expired) since | ended again, if the database has it asked for or in force |
| A grant reviewed since | reviewed again |
| A grant asked for or approved since | **not made again** (`not-regranted`): asked for again as a new grant if still needed. Fail closed: a restore never opens a record |

The check also tries `restrictions-kek` and every KEK the register's Consents are sealed under, and the access
log's subject register KEK. A register lost whole (dropped, or a new database) is rebuilt from the log the same
way, and its passes find the records again.

**`restriction-rematch`** (`consent.manage`; `POST /restrictions/rematch`): a restriction, or `all` active ones,
back to resolving with no passes, so the duty matches and tests it again; it holds back what it was found to cover
meanwhile, as any resolving deny does, and a permit opens nothing until it is active again. For when what the
passes found can't be trusted: a patient index rebuilt, identifiers linked since, a fault found in matching. Audited
`restriction.rematched`.

**Other failures, and why they need nothing new:** a record transformed again (a reprocess, a replay, a retry, the
redo of work after T) is matched in its batch at transform (§6.3); a pass that failed is run again by the duty; a
register out of reach fails closed (L8) and the stage retries its batches; a feed file not taken is taken at the
next run. **Not covered:** readers of gold between the database's restore and the repair see the register as at T,
so the procedure stops them first (HIPAA-OPERATIONS.md); a label waiver given since T is given again, as the stage
won't start without it; the harness's `restore` scenario covers the lockbox at LB8.

## 7. What is not the product's

- **Deciding whether to agree:** a covered entity decides whether to agree to a § 164.522 request; the custodian
  decides how to take a lockbox. The pipeline carries out what it is sent.
- **The notice's wording, and telling the person:** these are the custodian's (s. 55.7(7), § 2.51, Art. 18(3);
  in Canada, HIPAA-OPERATIONS.md §6.2 lists the buyer's notices),
  as are confirming a restriction to the person, checking the requester's authority (a substitute decision-maker,
  for example), helping reformulate one too vague to carry out, recognizing a withdrawal made informally (Decision
  192), raising the lock option with a patient worried about access (Decision 102), training its staff on locks, and
  telling a restricted person of the limits (Decision 290). The product gives the signal, the review list,
  and the result of each restriction's test to put in the confirmation.
- **Exemptions a custodian sets for its own data,** such as OLIS's release to those named on an order: a buyer may
  express them as `permit` provisions within a Consent (§6.2), but the product sets none itself.
- **Inferring sensitivity from clinical codes:** a security labelling service's job (KNOWN-GAPS.md §5, item 9's
  out of scope).
- **Patient matching across identifiers:** a master patient index's job, or an MDM product's, which the vendor may
  offer separately (DESIGN.md §17).
- **Secondary use opt-out (EHDS Art. 71):** health data access bodies apply it to permits. A pipeline that supplies
  datasets for secondary use would add a `purpose` of `secondary` with a `deny` from the opt-out, with no other
  change. Not built until a buyer needs it.

## 8. Questions for counsel

1. Is the pipeline the custodian's agent (s. 17) or a service provider that isn't one (O. Reg. 329/04 s. 6(1)), for
   the buyers it is sold to? It decides whether s. 17(4)(a) binds the product's operator directly.
2. Is the pipeline's own processing into gold a "use" that s. 37(1)(a) reaches, or is it the recording that
   s. 19(2) protects? The design keeps processing either way.
3. Does a returned Bundle marked incomplete meet the notice of ss. 20(3), 38(2) and 50(2), given by the custodian
   through its reader's system?
4. Under EHDS Art. 8, may a reader's operator (not a health professional) know a record is restricted, as
   `QueueReader`'s result shows its system?
5. Does the product's override for `express-consent` under PHIPA need the custodian's record of that consent
   first, or is the grant's reason enough?
6. For Part 2: the 2024 preamble excludes business associates and qualified service organizations from
   "intermediary". Counsel confirms that the pipeline, as operated for each kind of buyer, is one of those, so the
   intermediary rules don't reach it.
7. Decisions 144 and 148 say PHIPA doesn't require a technological barrier. Is the product's hard block, which goes
   further, ever a problem: for example where a buyer's clinicians need a record and the override is slower than a
   flag would be?
8. Is holding back more than was asked, for a time or for want of a way to separate it, within the information
   blocking exceptions (HIPAA.md §4.6)?
9. Decision 144 was read only through Decision 148 and a summary, and Decision 192's outcome is pending. Counsel
   reads 144 in full, and watches for 192's final decision on notifying agents of a withdrawal.

## 9. Order of building and tests

Estimated at **4 to 5 weeks**, after the access log's jurisdiction setting (AL6), which it shares. Part 2's
default (L9) needed phase 2 item 9's labels, built 2026-12-21 (DS4P-TAGGING.md).

| Step | What | Tests |
|---|---|---|
| LB1 | The register's tables, `restrictions-kek`, row security; the Consent profile and its validation. **Built 2026-12-22** (DESIGN.md (kd)) | refused Consents, one for each reason; versions and withdrawal. `ConsentProfileTest` (9), `RestrictionRegisterTest` (7) |
| LB2 | Matching: through the patient index for stored records, at transform for new ones, `resolving` and its second pass; each restriction's test. **Built 2026-12-22** (DESIGN.md (kf)): `RecordCoverageTest` 6, `RestrictionPassesTest` 3, `RestrictionCheckTest` 3, `RestrictionRegisterTest` +1 | a restriction made mid-batch; a record found by both passes once; a test that fails keeps it `resolving` |
| LB3 | `QueueReader`: refusal, resources left out, the notice per reader, `permit`, fail closed; Part 2 told from the row and the reader's `sdh.labels` (§6.4a); source blocks. **Built 2026-12-22** (DESIGN.md (ke)): `LockboxTest` 13, `BundleFilterTest` 6, `QueueReaderLockboxTest` 5 | each basis against each reader setting; the register down; a Part 2 record by policy, by intake, by prefix facility, and one from before its declaration |
| LB4 | Operator views refused; the person's own request let through. **Built 2026-12-22** (DESIGN.md (kg)): `OperatorViewsTest` 4 (connector-stage) and 1 in each of the record stages, split and landing; `RestrictionRegisterTest` +1 | each view and every other path to a record (a test that lists them, failing when a new command or route is added uncovered), with and without a grant (with a grant at LB5) |
| LB5 | Overrides on DA5 grants, grounds per basis, `restriction.overridden`, the review list. **Built 2026-12-22** (DESIGN.md (kh)): `RestrictionOverridesTest` 7, `LockboxTest` +1, `CallerTest` 2, `OperatorViewsTest` +1 | single-person and four-eyes grounds; the paid-in-full refusal |
| LB6 | The consent intake and the control operation under `consent.manage`. **Built 2026-12-22** (DESIGN.md (ki)), as the transform stage's own read of the feed: `ConsentFeedTest` 4, `ConsentFeedLedgerTest` 2, `DetachedSignatureTest` 3, `RestrictionPassesTest` +1, `OperatorViewsTest` +1 | a signed feed, an unsigned one refused; full set and changes |
| LB7 | Jurisdiction checks, audit events, telemetry (O7); AUDIT-EVENTS.md, CONFIGURATION.md, IDENTITY.md, HIPAA-OPERATIONS.md, HIPAA.md §8.1, KNOWN-GAPS.md; the `restriction-basis` CodeSystem published in the FHIR package (a new package version, signed and hosted as TRANSFORM-PROVENANCE.md says). **Built 2026-12-22** (DESIGN.md (kj)): `ComplianceRulesTest` +1, `QueueReaderLockboxTest` +2, `LockboxTest` +1, `RestrictionRegisterTest` +1, `ConsentFeedTest` +1; package 0.2.0, its compatibility test; hosting and signing at the next release | `ComplianceRulesTest` per check; the package's compatibility test |
| LB7a | Recovery (§6.11), at the user's direction before LB8. **Built 2026-12-22** (DESIGN.md (kk)) | `LockboxJournalTest` 2 (kept and put back; a lost register rebuilt), `RestrictionRegisterTest` +2, `RestrictionOverridesTest` +1, `OperatorViewsTest` (record stage) updated |
| LB8 | Runs: Testcontainers, a harness scenario `lockbox`, the sandbox at its usual load with restrictions made and withdrawn mid-load. **Sandbox passed 2026-12-22** (DESIGN.md (kl)): `lockbox-check`, 59 checks, 0 failed, the register restored and repaired (with the pipeline stopped, not mid-load); the harness scenario, Testcontainers and the restore mid-load left, and the AWS session's item (8) | a restore mid-load with restrictions and grants changed after T put back (the harness's `restore` scenario); nothing read that a restriction covered; no record lost; accounting balanced |

## 10. Sources

Read 2026-12-20, in the built-in browser where automated fetching was refused:

- **PHIPA**, e-Laws, current to 2026-12-09: ss. 10(4), 10.1, 17, 18–20, 37, 38, 40, 50, 55.6–55.8, 71.
- **O. Reg. 329/04**, e-Laws, current to 2026-12-09: ss. 6, 18.2, 18.4, 18.6–18.8.
- **45 CFR 164.522**, eCFR, up to date as of 2026-12-17.
- **42 CFR Part 2**, eCFR, up to date as of 2026-12-17: §§ 2.12, 2.26, 2.31–2.33, 2.51.
- **GDPR**, EUR-Lex: Arts. 18, 19, 21, 28(3).
- **EHDS** (Regulation (EU) 2025/327), EUR-Lex: Arts. 8–11, 71, 105, Annex II.
- **FHIR R4 `Consent`** (v4.0.1, hl7.org/fhir/R4/consent.html), and its `ConsentPolicyRuleCodes` value set.
- **HL7 Terminology:** v3 ActCode 11.0.0 (ObligationPolicy, RefrainPolicy, ActPrivacyLaw, ActConsentDirective) and
  v3 ObservationValue 6.0.0 (`REDACTED`).
- **HL7 FHIR Data Segmentation for Privacy** (DS4P) 1.0.0, STU 1: home page (trust and enforcement) and use cases.

Retrieved by the user 2026-12-20 (the IPC's site asks automated readers for a CAPTCHA), and read the same day:

- **IPC Ontario:** Lock-box Fact Sheet (No. 8, July 2005); Circle of Care (August 2015); the "Cases of Note" page
  (2026-12-20), which lists no lockbox case; Review of Ontario Health: the Prescribed Organization under PHIPA
  (2021-10-01), its consent directive and override findings.
- **Ontario Health:** EHR Consent Directive and Consent Override Policy (as published 2026-12-20); OLIS Interface
  Specification R01.33, §7.1 (patient consent management).
- **HHS:** FAQ "Under HIPAA, may an individual request that a covered entity restrict how it uses or discloses that
  individual's PHI?" (as published 2026-12-20).
- **Federal Register:** 89 FR 12472 (2024-02-16), the Part 2 final rule: the definition of intermediary, and data
  segmentation.

- **Kate Dewhirst Health Law, "Summary of IPC/O's PHIPA Decisions"** (current to 2021-06-17), as published by the
  College of Massage Therapists of Ontario: Orders HO-002, HO-010, HO-013, Decisions 84, 102, 118, 144, 148. Index
  pages for Decisions 35, 102, 144 and 148 were supplied by the user; Decision 35 isn't about a lock.
- **IPC Ontario decisions, full text** (supplied by the user 2026-12-20): PHIPA Decisions 38 (2016), 102 (2019),
  118 (2020), 148 (2021), 168 (2021), 192 (2022, interim) and 290 (2025). Decision 38 isn't about a lock.

**Not read:** Decision 144's full text (the IPC's decisions site refuses automated readers; 148 quotes its key
paragraphs); Decision 192's final decision, if issued; and how often people ask for a lock.
