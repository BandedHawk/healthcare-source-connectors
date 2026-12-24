# The next AWS session: run plan and cost

Status: **proposed 2026-12-23, awaiting the user's approval of the cost (§6).** Nothing in it has been run. It covers
items 1 to 8 of KNOWN-GAPS.md §6, "The next AWS session". The 72-hour soak (SOAK-TESTS.md) is a separate, later run.

## 1. In short

- **Two sessions on two days,** 4 h 45 min for load, then 5 h 50 min for recovery and security. Each stays inside
  the PoC's 8-hour day, so neither needs `--long-test`.
- **Cost: about $17 before tax, likely between $12 and $23.** Approval is asked for up to **$25 before tax**; the
  work stops if it would pass that (§5).
- **Preparation is done** (§3): P1 to P6 built and tried on the sandbox, P7's images and loads on AWS, all by
  2026-12-23. Nothing of it has run in the cluster on AWS yet.
- **Two items can only be partly closed on this PoC:** the catalog's row security (5) and OCSP against a real CA (6).
  §2 says what is left of each.

## 2. What each item asks, and what will count as passed

| Item | Question | Passed when | Session |
|---|---|---|---|
| 1 | Does a period with failures open at transform close? | an hour's period closes `CLOSED WITH EXCEPTIONS`; its signed report is read from the audit archive, its signature checked against the accounting key, and it is acknowledged | 2 |
| 2 | How long is recovery's tail now ((jk))? | drill A3 loses nothing; the time from `db-resume` to nothing left is recorded, against about 90 minutes on 2026-12-20 (15 of redo, 75 of tail) | 2 |
| 3 | What does gold's count cost now ((jj))? | the time of transform's scheduled counts during and after the 100-a-second load, against 90 s for 35,000; a count with little new is short | 1 |
| 4 | Do point F's receipts hold at size? | every gold record of a load with distinct record IDs is receipted, and `delivered` equals gold's count | 1 |
| 5 | Does the catalog's row security ((jl)) work on AWS? | the harness passes on the reference roles, and one stage's login is refused another's rows, split's `split_access_subjects` allowed. **Left:** the PoC's own pipeline shares one catalog role, which row security doesn't hold; moving it to the reference roles isn't in this plan | 2 |
| 6 | Does revocation ((jm)) work with lists and OCSP over the cluster's network? | a revoked certificate is refused by a fetched list and by OCSP; with both unreachable the caller is refused, and `SdhCrlFetchFailing` and `SdhClientRevocationUnavailable` fire on a pod's first failure. **Left:** the responder is OpenSSL's, on a test CA; a commercial or public CA's stays untried | 2 |
| 7 | What does the access log cost? | the run with it on against the run with it off (§4, runs 1 and 2); the register's size; the time and memory of `access-log --patient`, with and without `--archive`, and of a span's log | 1 |
| 8 | What do the labels and the lockbox cost, and do they hold at size? | the same two runs; the gold check's lockbox mode finds no covered record whole; a restore puts back lockbox changes made after T; the register moves to the second KMS key once, and the next run moves nothing; the three lockbox alerts fire | 1 and 2 |

Items 7 and 8 are measured together, as all the privacy features on against all off. If the difference is large
(over 15% of documents a second, or p99 over 200 s at 35 a second), one more run with the lockbox off and the rest on
says which it is. That run is in the upper cost figure.

## 3. Preparation, before any session (no AWS cost until the last row)

| # | What is missing today | What to build | Proved by |
|---|---|---|---|
| P1 | The load repeated the same documents, so gold held few distinct record IDs, and a few dozen patients | **Built 2026-12-23** (DESIGN.md (ko)): `SDH_LOAD_DISTINCT=1`, set when a load is staged. At 1,000 copies: 35,000 documents of 4,525 patients, 25 of them with 100 to 400 documents, listed in the load's manifest | 700 copies mapped as their documents are, 400 distinct bundles; 350 through the sandbox: 200 mapped, 200 distinct record IDs, 150 failed as expected |
| P2 | `apply.sh` fixed the accounting period at a day with an hour's grace, and transform's maintenance interval and lockbox key | **Built 2026-12-23** (DESIGN.md (kp)), in `settings.sh`: `SDH_ACCOUNTING_LENGTH`, `_DEADLINE`, `_GRACE` and `_INTERVAL`; `SDH_TRANSFORM_MAINTENANCE_INTERVAL`; `SDH_RESTRICTIONS_KEY=restrictions-2`. Set for every `poc.sh` command that deploys, as one left out goes back; the length changes only with a reset | `check-config.sh` with each; `PocSettingsTest` binds them as the stages do |
| P3 | The PoC's own pipeline has no control API; the sandbox's lockbox checks use one | **Built 2026-12-23** (DESIGN.md (kq)): `deploy/aws/k8s/pipeline/lockbox.sh`, a command for each step: `people`, `feed`, `add`, `withdraw`, `status`, `settled`; `kept` and `save` before the database is taken back, then `restore-check`, `restore-repair` and `restored`; `rekeyed`; and `control-up`, `override` and `control-down`, as an override needs the control API | `scripts/sandbox.sh lockbox-session-check` passed 2026-12-23: every command, the repairs under the `hipaa` CLI rules, the register moved to a second key and back |
| P4 | The PoC's Prometheus has no alert rules loaded | **Built 2026-12-23** (DESIGN.md (kr)): `poc.sh up` loads `deploy/reference/prometheus-rules.yaml`; `deploy/aws/k8s/infra/alerts.sh rules`, `firing`, `wait <alert>` and `fired`; `lockbox.sh drill refused`, `unreadable` and `stuck` cause session 2's three alerts, and `drill-end` undoes them | `scripts/sandbox.sh session-alerts-check` passed 2026-12-23: 17 of 17 rules loaded, the three alerts fired. On Prometheus 3.15.0 (the PoC pins 3.15.1) |
| P5 | The harness reads its revocation list from a file; there is no list server or OCSP responder in the cluster | **Built 2026-12-23** (DESIGN.md (ks)): `deploy/aws/k8s/harness/revocation.sh check alerts`, with the harness pipeline up: first with the list server and responder down (refused, both alerts), then up (let in), then a revoked client by each. It makes its own CAs, and puts the landing node's settings back | `scripts/sandbox.sh revocation-check` passed 2026-12-23; not yet run on AWS |
| P6 | Row security is tested by the suites and the harness, not by hand on AWS | **Built 2026-12-23** (DESIGN.md (kt)): `deploy/aws/k8s/harness/row-security.sh check`, once `poc.sh harness-up` has finished; a few seconds, and nothing is changed | `scripts/sandbox.sh row-security-check` passed 2026-12-23, on a database made from `deploy/reference/postgres.sql` (the sandbox's harness shares one catalog role); not yet run on AWS |
| P7 | The images in ECR are of 2026-12-20, before the access log, labels and lockbox | **Done 2026-12-23**: images and loads below | digests read back from ECR; objects counted in S3 |

**P7's images**, tagged `0.1.0-SNAPSHOT-20261223T2248Z`, from connectors `5a07591`, transformer `0d363c9` and mapping
`b4e098e`, all committed (an incremental build, so no online SBOM step). `images.env` in the state directory names
them for `apply.sh`. They replace the set of 18:47 UTC, built before DESIGN.md (ku) and (kv):

| Image | Digest (first 12) |
|---|---|
| `landing-connector` | `123ad1866ff0` |
| `split-stage` | `396fd967db34` |
| `convert-stage` | `1700dd9ed75a` |
| `transform-stage` | `41a4c60e1c86` |

The same commits' images passed the sandbox's checks on 2026-12-23: `lockbox-check`, 86 checks (60, and 26 for the
purge and the move to another KEK), and `labels-check` on C-CDA (17) and CSV (23), none failed. No sandbox check asks
an unrestricted reader to be refused (DESIGN.md (kv)); the modules' tests do.

A later change to a stage needs `build-images.sh` again; one to the test documents or the mapping's baselines, the
loads too.

**P7's loads**, distinct (P1), staged in the intake bucket, which expires nothing:

| Staged load | Objects | For | Run with |
|---|---|---|---|
| `load-20261223T184911Z` | 35,000, 3.4 GB, 4,525 patients | runs 1 and 2, drill A3 | `SDH_LOAD_FROM=` it, `SDH_LOAD_RATE=100`, `1000 0` |
| `load-20261223T185705Z` | 24,500, 2.4 GB, 3,175 patients | run 3 | `SDH_LOAD_RUN=` it, `SDH_LOAD_RATE=35`, `700 0` |
| `load-20261223T184855Z` | 400, 74 MB, with 10 of each error input | the close | `SDH_LOAD_RUN=` it, no rate, `10 10` |

`SDH_LOAD_FROM` leaves a load staged; `SDH_LOAD_RUN` deletes it when the run ends, so the 35,000's last run may use
that.

The gold check's lockbox mode isn't given purged items on AWS (`PURGED_ITEMS`); this plan purges nothing
on the PoC's own pipeline, so it isn't needed.

## 4. The sessions

Conditions, as PERFORMANCE.md §16, so runs compare: the stack reset before each load; run 49's maxima as temporary
edits (split 6, convert 12, transform 18 pods, 34 nodes); burst nodes Graviton3 only (`m7gd.large`, `m7g.large`,
Spot); a graceful landing failover at 30%. Unlike §16, documents and patients are distinct (P1), so run 1 is the
baseline for this plan, and §16 only a guide. Times are estimates from the 2026-12-20 session.

### Session 1: load (about 4 h 45 min up)

| Step | What | Items | Minutes |
|---|---|---|---|
| 1 | `poc.sh up`, `check.sh` | | 30 |
| 2 | **Run 1:** 35,000 documents at 100 a second, privacy off, gold's check off | 3 | 45 |
| 3 | Receipts for every gold record of run 1; the counts' times read | 3, 4 | 20 |
| 4 | Reset. Privacy on (`SDH_POC_PRIVACY=1`); restrictions taken from the signed feed before the load, some for patients with many documents | 8 | 20 |
| 5 | **Run 2:** the same 35,000, from the same staging; more restrictions added and withdrawn while it runs | 3, 7, 8 | 45 |
| 6 | The gold check, lockbox mode, over run 2 | 8 | 30 |
| 7 | The access log for a patient, with and without the archive, and for a span; the registers' sizes; the passes' times | 7, 8 | 25 |
| 8 | Reset. **Run 3:** 24,500 at 35 a second, privacy on, for latency | 7, 8 | 50 |
| 9 | Reports and pod logs saved; `poc.sh down` | | 20 |

### Session 2: recovery and security (about 5 h 50 min up)

| Step | What | Items | Minutes |
|---|---|---|---|
| 1 | `poc.sh up`, reset, privacy on, alert rules loaded | | 40 |
| 2 | **Drill A3:** 35,000 at 100 a second; the restore point T mid-load; after T, restrictions added, one withdrawn, an override granted; Postgres restored to T; checks, repairs, resume; timed to nothing left | 2, 8 | 90 |
| 3 | **The re-key:** the register moved to `restrictions-2`; the next run moves nothing; then a restore of the register, which takes the copies under the key set; moved back | 8 | 30 |
| 4 | The three lockbox alerts: a refused feed file; the register out of reach; and a restriction kept resolving, its passes kept from finishing, which the rule waits over 15 minutes for | 8 | 40 |
| 5 | **The close:** reset, a period of 60 minutes with a short grace and deadline; a small load with failures in it; the period left to end and close; the report read, checked and acknowledged | 1 | 70 |
| 6 | The harness's AWS level, with fetched lists, OCSP and the two revocation alerts (`revocation.sh check alerts`: about 20 of the minutes are `SdhCrlFetchFailing`'s hold); the row security check. `harness.sh aws` starts the harness pipeline afresh and removes it, so first `poc.sh harness-up`, then `row-security.sh check` and `revocation.sh check alerts`, then `harness.sh aws` | 5, 6 | 60 |
| 7 | Reports and pod logs saved; `poc.sh down`; temporary edits put back | | 20 |

The harness holds the PoC's own pipeline while it runs, so steps 5 and 6 can't overlap. If time runs short, step 6
goes first to a later session, then step 4: each is short and needs no load.

## 5. When to stop

- **Something lost, landed twice, or a covered record read whole:** stop loading and keep the stack up only to
  collect evidence (at most an hour), then `down`. The rest waits for the cause.
- **Cost:** hours up are the measure during a session, since Cost Explorer lags by a day. Session 1's cost is read
  before session 2 starts; session 2 isn't started if the two together would pass the approved figure.
- **Time:** at 6 h 30 min up, the running step finishes and the session ends. `poc.sh up` sets AWS's own shutdown at
  the 8-hour limit whatever happens to the laptop.
- **Spot shortage:** a run whose burst nodes don't arrive, or arrive as another type, is noted and not compared; it is
  repeated once at most.
- **A failure of a script, not the product:** fixed on the laptop with the stack down unless it takes minutes.

## 6. Cost, before tax

Measured, from Cost Explorer (read 2026-12-23, marked estimated by AWS): 2026-12-20 cost $8.56, of which about $0.60
is what the PoC costs on an idle day, so **about $8.00 for 5.1 hours up, or $1.57 an hour, loads included**. The
sessions of 2026-12-14, 19 hours with fewer loads an hour, came to about $1.16 an hour.

| | Hours up | At $1.57 an hour |
|---|---|---|
| Session 1 | 4.75 | $7.50 |
| Session 2 | 5.8 | $9.10 |
| Image and load uploads | none | under $0.50 |
| **Expected** | **10.6** | **about $17** |
| Low: at the 2026-12-14 rate | 10.6 | about $12 |
| High: one repeated run, the extra run of §2, and both sessions an hour over | 14.6 | about $23 |

Not in these figures: the $23 a month the PoC costs while down, which is paid either way. More KMS calls for the
access log's and lockbox's registers are expected to add cents; run 2 measures it. The monthly budget alarm of $80
only sends emails.

## 7. Afterwards

1. `poc.sh status` shows no cluster; the temporary edits are put back; the run's settings are recorded.
2. Results go in PERFORMANCE.md (a new section, with the full conditions), PERFORMANCE-MILESTONES.md if warranted,
   HIPAA.md §11.4 (A3), HIPAA-OPERATIONS.md §7 (recovery times), ACCESS-LOG.md, DS4P-TAGGING.md and LOCKBOX.md (costs
   at size), and DESIGN.md.
3. KNOWN-GAPS.md §6: each item closed, or what is left of it, items 5 and 6 included.
4. The cost read from Cost Explorer once both days are complete, before tax, against §6.
