# Schedule DS: access-based debugging support (DRAFT)

> **Draft for counsel, 2026-12-08. Not legal advice, and not a form the delivery team gives a buyer as it stands.**
> It shows the terms a buyer should be asked to sign before the vendor's engineers help debug a pipeline the buyer
> operates, each matched to what the product and its runbooks already do. Counsel decides the wording, the blanks
> (`[●]`), and whether the vendor offers this at all ([VENDOR-COMMITMENTS.md](../security/VENDOR-COMMITMENTS.md)
> V1a). Notes in this kind of box are for the drafter and come out of the signed copy.

**Schedule DS to** [the business associate agreement | the support agreement] **dated** `[●]` **between**
`[buyer]` ("the Customer") **and** `[vendor]` ("the Vendor").

Buyer's reference for this schedule: `[●]` (recorded in the Customer's agreements register, kind **DS**).

---

## DS-1. Purpose, and what governs

1.1 This schedule sets the terms on which the Vendor's named engineers may help diagnose a fault in the data passing
through the Customer's deployment of `[product]` ("the Pipeline"), which the Customer operates on infrastructure it
controls.

1.2 Where the Vendor receives, sees or holds protected health information ("PHI") under this schedule, it does so as
the Customer's business associate under the business associate agreement `[reference]` ("the BAA"). Where this
schedule and the BAA differ on PHI, the stricter term applies.

1.3 This schedule gives the Vendor no right to operate the Pipeline, to hold its keys, or to reach the Customer's
infrastructure. A managed service, where the Vendor operates the Pipeline, is under its own agreement, not this one.

## DS-2. Definitions

- **Debug case:** a record the Pipeline keeps of one fault being diagnosed: its ticket, reason, stages and items,
  opened by a debugger and approved by the Customer ([DEBUG-ACCESS.md](../DEBUG-ACCESS.md) §6).
- **Grant:** permission, given in a debug case, for one person to read at one tier, in one phase, for a limited time
  (DEBUG-ACCESS.md §7).
- **Tier 0, 0x, 1, 2:** the levels of what a read shows, as the Pipeline's documentation defines them
  (DEBUG-ACCESS.md §5): tier 0, structure and masked forms; tier 0x, tier 0 in its export form; tier 1, codes and
  units; tier 2, every value.
- **Named Engineer:** a Vendor employee listed in Annex A, with the Customer's agreement.
- **Case Summary:** the record the Pipeline gives when a debug case closes, listing each grant, each read and each
  attestation.
- **Synthetic copy:** a document made by hand or by tool, with made-up values, that reproduces a fault.

## DS-3. Scope

3.1 **In scope:** diagnosing a fault in how the Pipeline handles data (a record it fails, or one it passes with the
wrong result) where tier 0 and tier 0x haven't explained it; checking a proposed fix against the real records under
a grant; delivering the fix as a signed release of the affected mapping set.

3.2 **Out of scope:** operating the Pipeline; any access outside a debug case; cluster, database, storage or shell
access (`kubectl exec` or alike); the break-glass restore of plaintext items; verifying a fix (the Customer's own
staff verify, DEBUG-ACCESS.md §7.3); approving any case or grant.

3.3 The Vendor may decline a request whose fault tier 0, tier 0x or a synthetic copy can resolve, and say so.

> Drafting note: 3.3 keeps PHI from reaching the Vendor where the masked views would do (minimum necessary,
> § 164.502(b)).

## DS-4. Before any access

4.1 **Named Engineers only.** Only a Named Engineer may be a grantee. The Vendor proposes each in writing; the
Customer accepts or refuses, and Annex A is updated. The Vendor removes an engineer from Annex A, and tells the
Customer within `[1 business day]`, when they leave the Vendor or this work.

4.2 **Their own identity.** The Customer issues each Named Engineer a personal account in its identity provider,
with its multi-factor authentication; never a shared account. The account is enabled only while the engineer has a
role in an open debug case (DS-5.2).

4.3 **Training and undertakings.** Each Named Engineer has completed the Vendor's HIPAA training within the last
`[12]` months, and has signed the Vendor's confidentiality undertaking, before their first grant.

4.4 **Their own sealing key.** Each Named Engineer generates a key pair on a Vendor-managed device meeting DS-6.3;
the Customer's key administrator registers the public key, for no longer than the case needs. The private key never
leaves that device.

4.5 **Where they work from.** A Named Engineer reads what a grant gives, or a tier 0x export, only from the countries
Annex A gives for them, and not while elsewhere. Where the Customer's Pipeline has a data boundary, each grant and
export states the location, and, if it is outside the boundary, the Customer's reference for what allows it
([DATA-BOUNDARY-GUIDE.md](../security/DATA-BOUNDARY-GUIDE.md) §8).

> Drafting note: the Pipeline records the location as stated and doesn't prove it. The Customer's identity provider
> may enforce it by conditional access. Which countries the Vendor offers is open (VENDOR-COMMITMENTS.md V15).

## DS-5. In each debug case

5.1 **The Customer decides.** The Customer opens or accepts each debug case, and its security official (or a
delegate the Customer names) approves the case and each grant. The Vendor never holds the approver's role.

5.2 **For the case only.** The Customer adds a Named Engineer to the Pipeline's data-shape and vendor-debugger
groups when a case is approved, and removes them, revokes their sealing key and disables their account when it
closes ([SUPPORT-AND-DEBUG-ROLES.md](../security/SUPPORT-AND-DEBUG-ROLES.md) §4).

5.3 **Minimum necessary.** A Named Engineer asks only for the tier, items and time the diagnosis needs, starting
from tier 0, and says why in the grant's reason. A grant lasts `[8]` hours unless asked, `[24]` at most.

5.4 **What the Named Engineer does with what they read.** Uses it only to diagnose the fault in the case and check
its fix; writes in the ticket only what holds no value (paths, forms, codes, counts, IDs of items and records); never
copies values into tickets, chat, email, source code, tests, or any AI service.

5.5 **The case's ticket** cites this schedule and the BAA by the Customer's references, and the clauses relied on.

## DS-6. Safeguards for what the Vendor receives

6.1 What a grant gives arrives sealed to the Named Engineer's key. It is opened only on the device of DS-4.4, and
kept only there, until DS-7.

6.2 No onward disclosure: not to another Vendor employee who isn't a Named Engineer in the same case, not to a
subcontractor (DS-11), not outside `[jurisdiction]`.

6.3 The device: full-disk encryption, screen lock, managed patching and malware protection, no synchronization of
the working folder to any cloud storage, `[other Vendor controls]`.

6.4 No use for any purpose but the case: not for product development, analytics, or training any model.

## DS-7. Deletion and attestation

7.1 At the end of each grant that returned values (tier 1 or 2), the Named Engineer deletes every copy: the opened
results, files made from them, and any scratch output.

7.2 Within `[24 hours]` of the grant's end, the Named Engineer attests the deletion to the Customer's security
official, who records it against the grant in the Pipeline (DEBUG-ACCESS.md §9). The Customer may ask the Vendor to
show how it was done.

7.3 A grant that wasn't attested within the time is a security incident under DS-10 until the Customer is
satisfied.

## DS-8. Reproducing and fixing

8.1 The Vendor reproduces the fault on a synthetic copy in its own environment; no PHI enters it.

8.2 The Vendor delivers the fix as a signed release of the mapping set, with the synthetic copy as its regression
case. A fix checked against the real records is checked under a fix-check grant only (DEBUG-ACCESS.md §7.1).

8.3 The Customer's staff, not the Vendor, deploy the fix, apply it to the data, and verify it.

## DS-9. Tier 0x exports

9.1 The Vendor receives tier 0 views outside a debug case only in their tier 0x export form, and only while a
privacy official's sign-off of that form (kind **0X** in the Customer's register) is in force. Each export names
the sign-off's reference.

9.2 The Vendor handles a tier 0x export as that sign-off says: as PHI under the BAA unless the sign-off records
another determination. It is received only by Named Engineers, through the support channel named in Annex B, and
deleted within `[30 days]` of the fault's ticket closing.

9.3 The Vendor tells the Customer, in the release notes, of any release that changes what tier 0 or tier 0x shows,
so the Customer's privacy official can review the sign-off before deploying it.

## DS-10. Security incidents and breaches

10.1 The Vendor reports to the Customer's contact in Annex B any security incident involving what it received under
this schedule, and any breach of unsecured PHI, without unreasonable delay and within `[5 business days]` of
discovering it (no later than 60 days, § 164.410(b)), with what § 164.410(c) asks for as it becomes known.

10.2 The Vendor cooperates in the Customer's investigation, its risk assessment (§ 164.402), and any notice the
Customer gives.

10.3 For a Canadian Customer, the Customer gives every notice to individuals, regulators and other organisations; the
Vendor gives it what those notices need. `[Counsel: confirm for each province, and where the Customer isn't the
custodian.]`

## DS-11. Subcontractors

11.1 No subcontractor works under this schedule without the Customer's written consent, and then only under a
written agreement with the same restrictions (§ 164.502(e)(1)(ii), § 164.504(e)(2)(ii)(D)).

## DS-12. Records

12.1 The Customer's Case Summary, attached to the case's ticket, is the record of each Named Engineer's grants and
reads, and supports the Customer's accounting of disclosures (§ 164.528) where one is owed.

12.2 The Vendor keeps its own record of each case its engineers worked in, the grants they held and their
attestations, for `[6]` years.

## DS-13. Review

13.1 Once a year, and after any incident under DS-10, the parties review Annex A, the grants of the past year, and
the attestations. The Customer may ask for the Vendor's evidence of DS-4.3 and DS-6.3.

## DS-14. Service levels and fees

14.1 `[As in the support agreement | as follows: ●]`.

## DS-15. Suspension and termination

15.1 The Customer may suspend this schedule at any time, with immediate effect, by removing the Named Engineers'
roles; no notice is needed for a case in progress.

15.2 On termination the Vendor deletes anything it still holds under this schedule, and attests it, within
`[10 business days]`.

## DS-16. Changes to the Pipeline

16.1 The Pipeline's documentation describes the controls this schedule relies on, for the release in force. Where a
release changes one (the tiers, the grants, the separation of duties), the Vendor says so in its release notes, and
the parties agree whether this schedule needs to change before the Customer deploys it.

---

## Annex A: Named Engineers

| Name | Role at the Vendor | Principal in the Customer's identity provider | Countries they work from (DS-4.5) | HIPAA training completed | Accepted by the Customer (date) | Removed (date) |
|---|---|---|---|---|---|---|
| `[●]` | `[●]` | `[●]` | `[●]` | `[●]` | `[●]` | |

## Annex B: Contacts and channels

| What | Customer | Vendor |
|---|---|---|
| Debug case requests and the support channel | `[●]` | `[●]` |
| Security incidents and breaches (DS-10) | `[●]` | `[●]` |
| Attestations (DS-7) | `[security official]` | `[●]` |
| This schedule | `[privacy official]` | `[●]` |

## Signatures

| For the Customer | For the Vendor |
|---|---|
| Name, title: | Name, title: |
| Signature: | Signature: |
| Date: | Date: |

> Drafting note: the signed copy is filed in the Customer's contract records, and its reference entered in the
> Customer's agreements register ([AGREEMENTS-REGISTER.md](AGREEMENTS-REGISTER.md)). It is never kept in the
> Pipeline, in a runbook, or in a ticket's body; the ticket cites its reference.
