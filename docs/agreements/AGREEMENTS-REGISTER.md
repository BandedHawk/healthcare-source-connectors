# The agreements register (template)

> **Draft, 2026-12-08: a template for the buyer, kept by its privacy official.** It lists which agreements for vendor
> debugging support are in force, by the buyer's own reference, and where each signed copy is filed. It holds no
> agreement, no signature, and no PHI. Keep it with the buyer's privacy records, not beside the runbooks; a runbook
> step that needs an agreement says which kind and clause, and whoever takes the step looks it up here.

## In force

| Kind | Buyer's reference | Counterparty | Signed | In force from | Review or expiry | Signed copy filed at | Product setting | Notes |
|---|---|---|---|---|---|---|---|---|
| BAA | `[●]` | `[vendor]` | `[●]` | `[●]` | `[●]` | `[contract records system, record ●]` | | |
| DS | `[●]` | `[vendor]` | `[●]` | `[●]` | `[●]` | `[●]` | | Annex A, the Named Engineers, filed with it |
| 0X | `[●]` | (internal) | `[●]` | `[●]` | `[●]`, 12 months at most | `[privacy records, record ●]` | `sdh.control.debug.export-sign-off` = this reference, on the stages it names | Release reviewed: `[●]` |

Kinds: **BAA**, the business associate agreement; **DS**, the debugging-support schedule
([DEBUG-SUPPORT-SCHEDULE.md](DEBUG-SUPPORT-SCHEDULE.md)); **0X**, the privacy official's sign-off of the tier 0x
export form ([TIER-0X-SIGN-OFF.md](TIER-0X-SIGN-OFF.md)).

## Ended or withdrawn

| Kind | Buyer's reference | Ended | Why | Setting unset (0X) |
|---|---|---|---|---|
| | | | | |

## What each runbook step looks up

| Step | Needs, in force | Clauses |
|---|---|---|
| A vendor engineer is added to a debug case's groups ([DATA-FAULT-RUNBOOK.md](../DATA-FAULT-RUNBOOK.md) §2.1, §12.3) | BAA and DS, the engineer in DS Annex A | DS-4, DS-5 |
| A grant is approved for a vendor engineer (runbook §10.7) | as above | DS-5.3, DS-5.4 |
| A vendor engineer attests a deletion (runbook §10.12) | as above | DS-7 |
| A tier 0 view is exported for the vendor (runbook §10.3) | 0X, and BAA and DS unless 0X records an expert determination | DS-9; 0X §5 |
| A security incident involving what the vendor received (runbook §12.1) | BAA and DS | DS-10 |

## Citing it in a ticket

Give the kinds and references, and the clauses the step relies on, never the agreement's text:

```text
Agreements: BAA 2026-114; DS 2026-114/S2 (DS-5, DS-7); 0X PRIV-2026-031
```
