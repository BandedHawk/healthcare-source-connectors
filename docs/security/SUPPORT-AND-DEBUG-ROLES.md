# Roles for support and debugging

For the security official and the privacy official of the organisation that operates a pipeline: who to give which
permission when something goes wrong with the pipeline's data, from routine support to a fault that needs a record's
values seen. It decides the groups of [IDENTITY.md](IDENTITY.md) §4.2 for these cases, and how the people in them are
kept apart. What a debug case is and why it is built so is [DEBUG-ACCESS.md](../DEBUG-ACCESS.md); the steps the
security official takes in one are [HIPAA-OPERATIONS.md](../HIPAA-OPERATIONS.md) §9.

It describes a pipeline deployed from `deploy/reference/` with the `hipaa` compliance profile on, and the release
that has debug cases (DEBUG-ACCESS.md §13.4), the lineage bundle (§13.6) and the replay (§13.9). **A grant gives
`lineage`:** each stage's forms of an item, at tier 1 (codes only) or tier 2 (as stored), sealed to the grantee.
**A tier 2 grant gives `replay` too:** the transform stage's set run again on the item's records, with a full
trace, sealed; under a fix check's grant, with the unsigned fix instead, so a fix is checked on the real item in the
cluster before it is signed.

## 1. The scenarios

Start from the least access that does the job, and move down the table only when it can't:

| # | Scenario | Who | Permissions | PHI seen | Approval |
|---|---|---|---|---|---|
| 1 | **Routine support:** the pipeline is slow, stuck, refusing a setting, or the vendor asks for its state | the buyer's operators; the vendor gets a support bundle, never a role | `pipeline.view` (the bundle, `GET /support-bundle`) | none: IDs, counts, codes, settings with secrets removed | none; read the bundle before it leaves (HIPAA-OPERATIONS.md §9) |
| 2 | **A record fails, or maps wrongly, and its structure tells why** | the buyer's debuggers | `data.shape`: `shape`, `coverage`, `find-items`, single or summed | tier 0: every value masked, sealed to the debugger's key; still handled as PHI | none; each read audited and to be matched to a reported fault |
| 3 | **The fault needs codes or values seen**, by the buyer's own staff | a debugger, an approver and a verifier, three people | as 2, and `debug.request`, `phi.debug`; the approver `debug.approve` | tier 1 (codes) or tier 2 (values), only under an active grant in an approved case | the case, and each grant, by someone else (§3) |
| 4 | **The fault needs the vendor's engineer** to see codes or values: access-based support | a vendor engineer as debugger; the buyer's approver and verifier | as 3, for the engineer; the buyer keeps `debug.approve` and the verifying | as 3 | as 3, and an agreement first (§4) |
| 5 | **A record's content is needed outside any fault:** a patient's request, a correction, an incident | people the privacy official names | `phi.export` (sealed); `phi.break-glass` (plaintext, four eyes) | the content, sealed or, in an emergency, plain | `phi.export`: none per use; break-glass: a second person (IDENTITY.md §6) |

Scenario 5 is not debugging and isn't narrowed to debug cases (DEBUG-ACCESS.md §11.1). Keep `phi.export` to the few
people who answer patients' requests and correct records; a debugger who would otherwise need it uses a case.

## 2. The groups

One group in the identity provider for each line, mapped to permissions on **every stage** of the pipeline alike
(CONTROL-API-DEPLOYMENT.md §4):

| Group | Permissions | Who |
|---|---|---|
| `sdh-viewers` | `pipeline.view` | anyone who watches the pipeline; also reads the debug cases, which hold no PHI |
| `sdh-data-shape` | `data.shape` | the buyer's debuggers; a vendor engineer only while a case needs them (§4) |
| `sdh-debuggers` | `debug.request`, `phi.debug` | the buyer's debuggers **and verifiers**: who diagnoses and who verifies is decided per case, by the grants, and the product keeps the two apart (§3) |
| `sdh-vendor-debuggers` | `debug.request`, `phi.debug` | vendor engineers, only under §4, only while a case needs them; never a verifier |
| `sdh-debug-approvers` | `debug.approve` | the security official and at most a few delegates: approve cases and grants, review, attest, waive, close |

```yaml
sdh:
  control:
    permissions:
      "[pipeline.view]": [sdh-viewers, sdh-operators, sdh-debuggers, sdh-vendor-debuggers, sdh-debug-approvers]
      "[data.shape]": [sdh-data-shape]
      "[debug.request]": [sdh-debuggers, sdh-vendor-debuggers]
      "[phi.debug]": [sdh-debuggers, sdh-vendor-debuggers]
      "[debug.approve]": [sdh-debug-approvers]
```

**The lockbox's groups,** where the pipeline keeps people's restrictions (PRIVACY-RUNBOOK.md §1), mapped on the
transform stage, which holds the register:

| Group | Permissions | Who |
|---|---|---|
| `sdh-consent-desk` | `consent.manage` | the privacy official's delegates who add, withdraw and follow up restrictions |
| `sdh-override-requesters` | `restriction.override` | clinicians and staff who may ask to see a restricted record on a ground the law gives |
| `sdh-override-reviewers` | `restriction.review` | the privacy official and delegates: approve four-eyes grants, revoke, review |

Keep requesters and reviewers apart where the organization's size allows; the product refuses a reviewer who asked
for the grant or holds it. Never put a vendor engineer in any of them.

- **Every member needs a sealing key,** registered by a `keys.admin` who isn't them (IDENTITY.md §5): tier 0 and,
  later, tier 1 and 2 results are sealed to it. Give a vendor engineer's key the case's expected length, not a year.
- **Keep the vendor's engineers in a group of their own,** though its permissions are the debuggers': it is how an
  approver, a review and the audit tell them apart, since the product can't (§3.2).
- **The verifier closes or the approver does.** A verifier needs no `debug.approve`: they tell the approver the final
  test passed, and the approver closes the case. A buyer who wants the verifier to close it themselves may add them
  to `sdh-debug-approvers` too; they then can't approve or review in any case where they hold a grant, as with
  anyone (§3.1).

## 3. Who is kept apart

### 3.1 What the product enforces, in each case

Each debug case keeps these, whoever holds which permission (DEBUG-ACCESS.md §7, §13.4):

- A case isn't approved by whoever opened it; a grant isn't approved by its grantee; a tier 2 grant isn't approved by
  whoever asked for it.
- Whoever acts in a case as an approver (approving or rejecting it or a grant, reviewing, waiving, attesting) can't
  hold a grant in it, and whoever held one can't act in it as an approver.
- The verifier held no diagnose or fix-check grant in the case, and the reverse, unless the security official
  waives `debug-separate-verifier` for that case (§5).
- Whoever diagnosed or checked the fix can't close the case.
- A case whose review is overdue gives no grant; a case can't close while an ended grant that read something waits
  for its attestation.

### 3.2 What the role mapping must keep

The product doesn't know who works for whom, so these are the security official's to keep, by who is in which group
and by the approvals they give:

- **A vendor engineer never verifies** (DEBUG-ACCESS.md §7.3): the final test is the buyer's. An approver refuses a
  `verify` grant to anyone in `sdh-vendor-debuggers`.
- **The reviewer of a case is the security official or their named delegate,** not another approver: keep
  `sdh-debug-approvers` to them.
- **Don't combine, in one person:**
  - `debug.approve` with `audit.admin`: they could approve a grant and then prune its record;
  - `debug.approve` with `keys.admin`: they could register a sealing key for someone and approve that person's
    grant, both checks in one hand;
  - `phi.debug` with `audit.admin`, as `phi.break-glass` isn't (IDENTITY.md §5);
  - membership of `sdh-vendor-debuggers` with any permission beyond §2's.

### 3.3 How many people

| Buyer | Fewest people for a case | How |
|---|---|---|
| With separate staff for diagnosing and testing | **three**: debugger, approver, verifier | the usual case; at least two approvers, so one's absence doesn't stop a case |
| With one qualified person besides the security official | **two**: the security official approves; the other diagnoses, then verifies under a waiver (§5) | the waiver is the security official's, for one case at a time, with its reason |
| With nobody but the security official | none: a case can't run | tier 0 only (scenario 2), or the vendor's engineer under §4 with the security official as approver and verifier, or a managed service (§6) |

## 4. The vendor's engineers

**By default the vendor has no role.** The product sends nothing to the vendor, and the vendor's support needs no
access to the buyer's environment ([VENDOR-COMMITMENTS.md](VENDOR-COMMITMENTS.md) §1.3): the buyer sends a support
bundle, which holds no PHI, and works from tier 0 itself. Nothing in the product changes that.

**A record a person's restriction holds back stays closed to every debugger,** the vendor's included: tier 0, 1
and 2 views, lineage, replay and restore are refused for it, under any debug grant. Only a lockbox override opens
it, and no vendor engineer is ever given one. A fault in such a record is diagnosed from its shape after the
restriction is lifted by the person, or on a synthetic copy (DEBUG-ACCESS.md).

A buyer may decide that a fault needs the vendor's engineer to see what tier 0 can't. This is **access-based
support** (VENDOR-COMMITMENTS.md §1.3): the buyer still operates the pipeline and holds the keys, and gives the
engineer access for one case. It is not a managed service, where the vendor operates the pipeline and its
engineers are already inside it (§6). The vendor is the buyer's business associate for that work, so:

1. **First, a BAA** covering access-based support: its scope, the engineers it names, how their copies are deleted
   and attested, and breach notice. Whether the vendor offers it, and on what terms, is open
   (VENDOR-COMMITMENTS.md V1a); ask before relying on it. If it isn't offered, a fault tier 0 can't explain is
   diagnosed by the buyer's own debuggers, or under a managed service. A draft of the terms, as a schedule to the
   BAA, is in [agreements/DEBUG-SUPPORT-SCHEDULE.md](../agreements/DEBUG-SUPPORT-SCHEDULE.md) (kind **DS**, clauses
   DS-1 to DS-16), for counsel. File the signed copies in the buyer's contract records, enter their references in
   the privacy official's agreements register ([agreements/README.md](../agreements/README.md)), and cite them in
   each case's ticket; the steps below name the clause each relies on.
2. **An identity in the buyer's identity provider** (DS-4.2), with the buyer's MFA: a guest or partner account for the named
   engineer, never a shared one, with a principal claim no one else will get (IDENTITY-PROVIDER.md §3). Not a
   cluster account, and no `exec`.
3. **`sdh-data-shape` and `sdh-vendor-debuggers`, for the case only** (DS-5.2), and only for an engineer named in
   the schedule's Annex A. Add them when the case is approved; remove
   them, revoke their sealing key and disable the guest account when it closes, as for a leaver (§7).
4. **The buyer's people do the rest:** the security official approves the case and each grant, reviews, attests and
   closes; a buyer's verifier, not the engineer, runs the final test.
5. **The engineer's reads are in the case's summary,** each grant and each read with its time: attach it to the
   ticket. Where the vendor was a grantee, it is the record for the accounting of disclosures (§ 164.528).
6. **Attestation as for the break-glass** (DS-7): at the end of each grant that read something, the engineer deletes their
   copies and the security official checks that they did, before attesting (HIPAA-OPERATIONS.md §5).
7. **Tier 0 views for the vendor go in their export form only,** tier 0x, once the privacy official has signed
   off that form ([agreements/TIER-0X-SIGN-OFF.md](../agreements/TIER-0X-SIGN-OFF.md), kind **0X**) and its
   reference is set as `sdh.control.debug.export-sign-off` (DEBUG-ACCESS.md §5.2; DS-9).
8. **Where the engineer works from is stated** where the pipeline has a data boundary: in each grant and each tier 0x
   export, with the reference of what allows it if that is outside (DATA-BOUNDARY-GUIDE.md §8; DS-4.5). The product records what
   is stated; conditional access at the identity provider enforces it.

## 5. Waiving the separate verifier

`debug-separate-verifier` lets the person who diagnosed the fault verify the fix, in one case, where the buyer has
no second qualified person. The security official waives it (`POST /debug-cases/{id}/waive`, with the reason); it
is audited, and listed in the case's summary. Don't waive it for a vendor engineer: the waiver lets a diagnoser
verify, and a vendor engineer doesn't verify at all (§3.2). Review the waivers each quarter: a buyer that waives it
in most cases needs a second person, or the vendor's managed service.

## 6. A managed service

When the vendor operates the pipeline, its staff hold the operators' and debuggers' roles, and the agreement says
which (VENDOR-COMMITMENTS.md §1.3, KNOWN-GAPS.md §4). Ask for these in it:

- the buyer's security official, or a delegate the buyer names, keeps `sdh-debug-approvers`, so the vendor never
  approves its own access to the buyer's data;
- the buyer's own staff verify, as §3.2 asks;
- the vendor's engineers are named, each with their own identity, and the buyer sees the group's members in each
  access review;
- each case's summary is given to the buyer with the ticket.

## 7. Reviews and leavers

Add these to the quarterly access review (IDENTITY.md §7):

| What | Where |
|---|---|
| Members of `sdh-data-shape`, `sdh-debuggers`, `sdh-vendor-debuggers`, `sdh-debug-approvers` | the identity provider; `sdh-vendor-debuggers` should be empty but for open cases |
| Open cases, their reviews, their grants | `GET /api/v1/debug-cases?state=open`, and each case: is each still needed? Is its review on time? |
| Closed cases' summaries | `GET /api/v1/debug-cases?state=closed`: each summary attached to its ticket; each attestation there; each waiver justified |
| Who read what at tier 0 | the `control.shape`, `control.coverage`, `control.find_items` events, against the faults reported (AUDIT-EVENTS.md §6.1) |
| Vendor engineers' guest accounts and sealing keys | the identity provider; `GET /api/v1/operator-keys` |

When someone leaves or changes role, as well as IDENTITY.md §8:

1. **Their active grants:** revoke each (`POST /debug-cases/{id}/grants/{grantId}/revoke`), and attest each that
   read something once their copies are checked deleted.
2. **Their grants waiting:** reject them (`.../reject`).
3. **Cases they opened:** hand each to another debugger, who asks for grants of their own; the case's scope stays.
4. **If they were an approver:** check each open case has another approver who has held no grant in it.

## 8. Before the first case

1. The security official decides the groups and their members, in writing, from §2 and §3.3.
2. The platform administrator creates the groups in the identity provider (IDENTITY-PROVIDER.md §3) and adds §2's
   mapping to every stage's control ConfigMap.
3. A `keys.admin` registers each member's sealing key.
4. Set `sdh.control.debug.review` if the buyer's service levels need a review more often than every 30 days
   (CONTROL-API-DEPLOYMENT.md §4).
5. Rehearse a case with synthetic data on a test pipeline: open, approve, grant, revoke, attest, close, and read the
   summary.

## Sources

| Statement | Source |
|---|---|
| The permissions and the operations each allows | `connector-stage` `Permission`, `DebugCaseCommands`; IDENTITY.md §4.1 |
| What a case enforces | `connector-stage` `DebugCases`; tested by `DebugCasesTest`, `ControlDebugCasesTest` |
| The tiers, the case, the grants, the vendor's engineers | DEBUG-ACCESS.md §5–§9, §13.4 |
| The review period | `sdh.control.debug.review`, `ControlSettings.Debug` |
| The vendor's support without access; access-based support | VENDOR-COMMITMENTS.md §1.3, V1a (open) |
| Managed services | VENDOR-COMMITMENTS.md §1.3, V1b (open); KNOWN-GAPS.md §1, §4 |
| Accounting of disclosures | 45 CFR § 164.528 |
