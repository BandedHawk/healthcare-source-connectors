# Agreements for vendor debugging support: drafts and how the docs refer to them

Status: **Draft, 2026-12-08.** Examples for the vendor's counsel and delivery team, not legal advice, and not the
forms the delivery team will give a buyer. They show what a buyer should be asked to sign before the vendor helps
debug a pipeline the buyer operates, and how each term matches a step the product and its runbooks already enforce.
Counsel decides the wording, and whether the vendor offers access-based support at all
([VENDOR-COMMITMENTS.md](../security/VENDOR-COMMITMENTS.md) V1a).

**For a buyer-operated pipeline only:** the buyer runs the pipeline and its infrastructure and holds the keys; the
vendor's engineers reach PHI only inside a debug case the buyer approves. A managed service, where the vendor
operates the pipeline, is under agreements of its own (VENDOR-COMMITMENTS.md V1b,
[SUPPORT-AND-DEBUG-ROLES.md](../security/SUPPORT-AND-DEBUG-ROLES.md) §6) and isn't drafted here.

## What is here

| Kind | Draft | Signed by | What it allows |
|---|---|---|---|
| **BAA** | not drafted: the buyer's or the vendor's standard business associate agreement, which counsel chooses | both parties | the vendor as the buyer's business associate (§ 164.504(e)) |
| **DS**, the debugging-support schedule | [DEBUG-SUPPORT-SCHEDULE.md](DEBUG-SUPPORT-SCHEDULE.md) | both parties, as a schedule to the BAA or the support contract | named vendor engineers as debuggers in a buyer's debug case, and tier 0x exports received by the vendor, on the terms of its clauses DS-1 to DS-16 |
| **0X**, the tier 0x sign-off | [TIER-0X-SIGN-OFF.md](TIER-0X-SIGN-OFF.md) | the buyer's privacy official; the security official acknowledges | tier 0 views leaving the buyer's organization in their export form (DEBUG-ACCESS.md §5.2) |
| **Register** | [AGREEMENTS-REGISTER.md](AGREEMENTS-REGISTER.md) | kept by the buyer's privacy official | nothing by itself: it says which of the above are in force, by reference, and where each signed copy is |

## How the docs refer to them

The runbooks and procedures say **which agreement a step needs, by its kind and clause**, never its text: "a
vendor engineer is added to `sdh-vendor-debuggers` only for a case, under DS-5". Each buyer:

1. **Signs** the agreements it chooses, in its own contract process.
2. **Files the signed copy in its own contract or privacy records,** never in this repository, a runbook, a wiki
   page beside the runbook, the product, or a ticket's body.
3. **Records each in its agreements register:** the kind, the buyer's own reference (a record number), the dates,
   and where the signed copy is filed. The register holds no agreement and no PHI.
4. **Cites the reference** where a step needs it: in the debug case's ticket ("BAA 2026-114, DS 2026-114/S2,
   clauses DS-5, DS-7"), and, for the tier 0x sign-off, as the stage setting
   `sdh.control.debug.export-sign-off`, which the product puts in every export it gives and in its audit event.

So the runbook stays the same for every buyer; whether a step may be taken, and on what terms, is a lookup in the
register; and the signed paperwork is wherever the buyer's records already are, under their retention (six years
at least, § 164.316(b)(2)(i), § 164.530(j)).

| Doc | Where it refers to an agreement |
|---|---|
| [DATA-FAULT-RUNBOOK.md](../DATA-FAULT-RUNBOOK.md) | §2.1, the agreements each step needs; §9.3, tier 0x; §11.3, the vendor's engineers; §12, what is kept |
| [SUPPORT-AND-DEBUG-ROLES.md](../security/SUPPORT-AND-DEBUG-ROLES.md) | §4, access-based support |
| [DEBUG-ACCESS.md](../DEBUG-ACCESS.md) | §5.2, the export form and its sign-off |
| [HIPAA-OPERATIONS.md](../HIPAA-OPERATIONS.md) | §9, tier 0 and tier 0x |
| [CONTROL-API-DEPLOYMENT.md](../security/CONTROL-API-DEPLOYMENT.md) | §4, `sdh.control.debug.export-sign-off` |

## What the product enforces, and what only the agreements do

| Term | Enforced by |
|---|---|
| A vendor engineer reads only inside an approved case, under a grant, for a grant's length (8 hours, 24 at most) | the product: debug cases and grants ([DEBUG-ACCESS.md](../DEBUG-ACCESS.md) §6, §7) |
| The vendor never approves its own access, and never verifies a fix | the product: separation of duties (DEBUG-ACCESS.md §7.2, §7.3), with the buyer keeping `sdh-debug-approvers` |
| Every read is audited and listed in the case's summary | the product (DEBUG-ACCESS.md §10) |
| Every value sent is sealed to the engineer's registered key | the product (DEBUG-ACCESS.md §8) |
| A tier 0x export carries the sign-off's reference; none is given without one | the product: `sdh.control.debug.export-sign-off` |
| The engineers are named, trained, and removed when the case ends | the buyer's identity provider and the agreement (DS-4, Annex A) |
| Copies are deleted at a grant's end, and attested | the agreement (DS-7); the product records the attestation (DEBUG-ACCESS.md §9) |
| Breach notice, subcontractors, onward disclosure, the vendor's own safeguards | the agreement only (DS-6, DS-10, DS-11) |
