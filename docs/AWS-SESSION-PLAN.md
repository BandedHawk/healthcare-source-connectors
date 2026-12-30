# AWS sessions: run plans, costs and results

Status: **§1 to §9 were run on 2026-12-27** (planned 2026-12-23 and 2026-12-26; results in §8 and §9). **§10 is the plan
of the next session, proposed 2026-12-28 and not approved:** nothing starts on AWS until the user says so. The 72-hour
soak (SOAK-TESTS.md) is a separate, later run.

## 1. In short

- **Two sessions on two days,** 5 h 15 min for load, then 5 h 50 min for recovery and security. Each stays inside
  the PoC's 8-hour day, so neither needs `--long-test`.
- **Cost: about $18 before tax, likely between $13 and $24.** Approval is asked for up to **$25 before tax**; the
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

### 2.1 Added 2026-12-26

| Check | Why | Passed when | Session |
|---|---|---|---|
| The stages start with the privacy features on | they have not been started so under the `hipaa` profile, which the PoC runs and the sandbox doesn't; first tried at step 4, a refusal would cost runs 2 and 3 | every stage ready, the smoke test passed, `labels.configured` audited at split, convert and transform. Run 1's reset clears it, the label ledger included | 1 |
| The DS4P facility labels are right, not only paid for | nothing on AWS looked at them. One of the 35 documents, `ds4p-privacy-segmented`, is the Part 2 facility's (custodian `ORG-D`), so about 1,000 of the 35,000; it doesn't carry `42CFRPart2` itself, so the code can only be the facility rule's. `date-forms`, of `ORG-DF`, must not be labelled | the gold check's lockbox step: every bundle given whole from the facility has `42CFRPart2`, `NORDSCLCD` and R at least on each resource, and no other has either code | 1 |
| An unrestricted reader is refused (DESIGN.md (kv)) | tested in the modules only | the same step tries one: refused by the table's mark | 1 |
| The audit journal against its locked archive | owed at size (KNOWN-GAPS.md §5) | `lockbox.sh audit` after run 2: `audit-verify --archive` whole at every stage, timed | 1 |

**The gold check itself had to be fixed first:** since 2026-12-06 the transform stage adds its own Provenance,
Organization and Device to each bundle, which the check's comparison with mapping's baseline didn't know, so it would
have failed every bundle. No load on AWS had run it since. It also can't read a large load whole in its Job's 90
minutes (90,000 documents weren't; 7,200 were), so its `read` step now takes a share (`SDH_GOLD_SHARE`), while the
lockbox step reads every bundle. Its classes are built when it is run, so P7's images stand.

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

### Session 1: load (about 5 h 15 min up)

| Step | What | Items | Minutes |
|---|---|---|---|
| 1 | `SDH_POC_PRIVACY=1 poc.sh up`, `check.sh`: every stage starts with the privacy features (§2.1); then the reset, without them | §2.1 | 40 |
| 2 | **Run 1:** 35,000 documents at 100 a second, privacy off, gold's check off | 3 | 45 |
| 3 | Receipts for every gold record of run 1; the counts' times read | 3, 4 | 20 |
| 4 | Reset. Privacy on (`SDH_POC_PRIVACY=1`); restrictions taken from the signed feed before the load, some for patients with many documents | 8 | 20 |
| 5 | **Run 2:** the same 35,000, from the same staging; more restrictions added and withdrawn while it runs | 3, 7, 8 | 45 |
| 6 | The gold check over run 2, `SDH_GOLD_LOCKBOX=1 SDH_GOLD_SHARE=10`: one bundle in ten against its source, every bundle for the lockbox and the labels | 8, §2.1 | 40 |
| 7 | The access log for a patient, with and without the archive, and for a span; the registers' sizes; the passes' times; `lockbox.sh audit` | 7, 8, §2.1 | 35 |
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
| Session 1 | 5.25 | $8.20 |
| Session 2 | 5.8 | $9.10 |
| Image and load uploads | none | under $0.50 |
| **Expected** | **11.1** | **about $18** |
| Low: at the 2026-12-14 rate | 11.1 | about $13 |
| High: one repeated run, the extra run of §2, and both sessions an hour over | 15.1 | about $24 |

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

## 8. Session 1's results (2026-12-27)

Up from 00:26 EST. Privacy on is the `hipaa` profile with the access log and the lockbox. Each load began from a reset,
with the temporary limits of §3 and Graviton3 burst nodes only.

| | Run 1 | Run 2 | Run 2b | Run 3 |
|---|---|---|---|---|
| Load | 35,000 at 100/s | 35,000 at 100/s | 35,000 at 100/s | 24,500 at 35/s |
| Privacy | off | on | on, split fixed (DESIGN.md (kx)) | on, split fixed |
| Documents a second | 56.1 | 14.5 | 58.4 | not valid |
| Landed to gold, p50 / p95 / p99, s | 105 / 305 / 389 | 584 / 1,640 / 1,892 | 131 / 270 / 389 | 65 / 117 / 145, of those that arrived |
| Compute, $ a million documents, before tax | 9 | 30 | 8 | not valid |
| Exactly once | yes | yes | yes | **no: 22,190 of 24,500 ended** |

**Run 3 failed.** All 24,500 documents landed. Split ended 22,190; 16 stayed part way and 2,294 were never taken in,
because they waited behind the 16. Split had deleted three manifests that `split_records` still lists, after commits
that had succeeded (KNOWN-GAPS.md §5). The latency above leaves out the documents that never arrived, so it doesn't
answer the plan's question. Nothing was lost for good: the documents are in bronze, and the deleted manifests are
earlier versions in the silver bucket. Evidence: `~/.local/state/sdh-poc/load/session-20261227/hang/`.

**Passed, on run 2b unless said:**

- All stages started with privacy on under the `hipaa` profile, and the 12-document smoke test passed.
- Gold check: 20,000 bundles, 1,000 restricted ones all refused, 19,000 given whole; the Part 2 facility's labels on its
  900 and on none of the other 18,100; an unrestricted reader refused; 1,999 bundles compared with their sources, none
  different; 40 through the HL7 validator, none with errors the baseline lacks.
- Audit archive: all four stages' journals match their locked copies (465,134 entries).
- Receipts (run 1): 20,000 accepted in 169 s, none left undeclared.

**Not passed, or not answered:** the access log at size, the landing pod's memory and the wait for a restriction's second
pass (all in KNOWN-GAPS.md §5), a span's access log at size, and latency at 35/s with privacy on. The commit
fault is fixed (DESIGN.md (ky), 2026-12-27), and run 3 passed in session 2 (§9).

## 9. Session 2's results (2026-12-27)

Up from 13:19 EST, with run 3 again first. Times and rates are in PERFORMANCE.md §17.

| Step | Result |
|---|---|
| Run 3 again: 24,500 documents at 35/s, privacy on | **Passed:** each exactly once, p99 150 s, no failed commit, no file missing |
| Row security, all four stage logins | **Passed** |
| Client certificate revocation, list and responder, and its two alerts | **Passed** |
| Control API, 15 scenarios | **Passed** |
| Restore during a load of 35,000 with lockbox changes after T | **Passed:** nothing lost, all 14 restriction versions back, the later override not granted again; stopped 17 min 43 s, the last item 68 min after that |
| The register to its second key and back | **Passed** |
| Alert: a feed file from a stranger | **Fired** after 89 s |
| Alert: a restriction stuck resolving | **Fired** after 23 min |
| Alert: the register unreadable | **Not run on AWS:** no time left |
| A period closed with failures in it | **Failed:** it went `LATE` and stayed open; fixed since, DESIGN.md (la), and passed on the sandbox 2026-12-28; not yet run again on AWS (KNOWN-GAPS.md §5). Its signed report and acknowledgement weren't tried |

The accounting period was 15 minutes with a 15-minute deadline, not an hour, for time. Four empty periods closed.

**Found and fixed the same day:** `restore-check` too slow at size, and ending with an error when a register's metadata
file is missing (DESIGN.md (kz); the second isn't yet run on AWS); `apply.sh` failing on a stage whose start-up line had
been rotated out of its log.

**Found and open** (KNOWN-GAPS.md §5): the close above; the restore's tail of about an hour
(both fixed since, DESIGN.md (la) and (le); not yet run on AWS).

**Cost of both sessions,** read from Cost Explorer on 2026-12-28 and still marked estimated by AWS: $19.83 on 2026-12-27
and $1.47 on 2026-12-28 (UTC days), before tax. Less about $0.80 a day the PoC costs when idle, that is **about $19.70 for
13.7 hours up, or $1.44 an hour**, against $18 expected and $25 approved. S3 requests were $6.50 of it.

## 10. The next session: the fixes since 2026-12-27

### 10.1 In short

- **One session of about 5 hours,** inside the PoC's 8-hour day, so without `--long-test`.
- **Cost: about $7 before tax, likely between $6 and $10.** Approval is asked for up to **$12 before tax** (§10.6).
- **Why:** everything built since the sessions of 2026-12-27, DESIGN.md (la) to (li), has run on the sandbox at most. The
  slow access log, the stuck close and the restore's tail were found on AWS, at a size the sandbox can't reach.
- **First, on the laptop:** the preparation of §10.3, with no AWS cost but the images' upload.

### 10.2 What is asked, and what will count as passed

| # | Question | Passed when | Step |
|---|---|---|---|
| 1 | Does a release go onto a pipeline with data ((lb), (lh))? | the stack comes up on the database 2026-12-27 left: every stage ready, the `purged` column there, both journal indexes built at each stage with no `audit.journal_index_failed`, their build times noted | 1 |
| 2 | Is the access log quick at size ((lg), (lh); AS6)? | the patient with 400 documents among 35,000 answered **within 60 s straight after the load and 15 s once merged**, without `--archive`. It had no answer after 42 minutes | 3, 4 |
| 3 | Is a span's log quick, and does it arrive whole ((li))? | a span of about 100,000 events (some 250 MB) asked for, approved, fetched whole and opened, twice; timed | 4 |
| 4 | What do the journal's indexes cost? | documents a second and Postgres's CPU an event against run 2b (58.4 a second), which had none. A difference under 10% isn't told from Spot's spread | 3 |
| 5 | Does compaction stop rewriting the same files ((lc))? | no table compacted into as many files as it had, two runs in a row; S3 requests a document against 2026-12-27 | 3 to 5 |
| 6 | How long is a restore's tail ((le))? | drill A3 loses nothing, and the last item ends **within about 35 minutes** of the restart, from 68. `restore-check` ends with a report at every stage ((kz)) | 5 |
| 7 | Does a period with failures close ((la)), with a purge in it ((lb))? | a period with failures at split, convert and transform and one purged item closes with exceptions and nothing unexplained; its signature checks; it is acknowledged | 6 |
| 8 | Does landing start again after its last item is purged ((ld))? | it starts, audits `landing.last_item_removed`, and lands a new document | 6 |
| 9 | Are the two faults fixed that only show at size ((lj))? | a restriction added during load 1 is `active` within 10 minutes; the accounting is read after it, landing not restarted | 3, 4 |
| 10 | Does the unreadable register raise its alert? | `SdhRestrictionsUnavailable` fires, and clears after `drill-end` | 7 |

**Left out:** the harness, row security and revocation, which passed on 2026-12-27 and haven't changed, except the control
API's held results, which row 3 covers; latency at 35 a second, which passed; and the 72-hour soak.

### 10.3 Preparation, on the laptop

| # | What | Why |
|---|---|---|
| N1 | **Done 2026-12-29 (DESIGN.md (lj)).** The two faults still open from 2026-12-27: `accounting` run in the landing pod got it killed for memory; a restriction's second pass ran an hour after its first | both show only at size, and this session has the loads that show them |
| N2 | **Written 2026-12-29:** `deploy/aws/k8s/pipeline/close-drill.sh` (`purge`, `close`, `last`). `purge` is an operator command run in a pod of its own, so no control API is needed | rows 7 and 8; no script on AWS purged anything |
| N3 | **Nothing to run.** On the PoC each stage adds the shared tables' new columns at its start (`AccountingCounts.createIfMissing`), and its own `claimed_at`; the layout script is for installations laid out by `deploy/reference/` | row 1 |
| N4 | **Done 2026-12-29:** the 16 integration test classes that touch these changes pass, `HarnessIT` among them. The transports' own (SFTP, SMB, SQS, Event Hubs and the like), whose code hasn't changed, weren't run | cheaper to fail here |
| N5 | **Done 2026-12-29:** `scripts/sandbox.sh close-drill-check` passed: a period with a failure and a purge closed, its signature and digest checked, acknowledged; landing restarted after its last item was purged, and took another | a script's fault costs $1.44 an hour on AWS |
| N6 | **Done 2026-12-29:** the four images built from commits `618247a` (connectors) and `dad1428` (transformer) and uploaded as `0.1.0-SNAPSHOT-20261229T0740Z`; `apply.sh` takes their digests from `images.env` | built from a commit, they can be traced |

The staged loads are still in the intake bucket (seen 2026-12-28): `load-20261223T184911Z` (35,000), which steps 3 and
5 share, and `load-20261223T184855Z` (400). Their object counts are checked before the start.

### 10.4 The session

Conditions as §4: run 49's maxima as temporary edits, Graviton3 Spot nodes only, a reset before each load, privacy on
throughout. Times come from 2026-12-27.

| Step | What | Rows | Minutes |
|---|---|---|---|
| 1 | `poc.sh up` on the kept database with the new images; the upgrade checked | 1 | 35 |
| 2 | Reset; `check.sh` | | 15 |
| 3 | **Load 1:** 35,000 at 100 a second. Two restrictions added during it. The patient's log at once, before the files are merged | 2, 4, 5, 9 | 40 |
| 4 | The log again once merged; the span's log, twice; the counts | 2, 3, 5, 9 | 30 |
| 5 | Reset. **Drill A3:** 35,000 at 100 a second, T mid-load, the database restored, checks, repairs, resume; timed to the last item | 5, 6 | 85 |
| 6 | Reset. **The close:** a 15-minute period, 400 documents with 10 of each error, one purged (`close-drill.sh purge`, `close`); report, signature, acknowledgement. Then landing's last item purged, and landing restarted (`close-drill.sh last`) | 7, 8 | 60 |
| 7 | The unreadable register's alert | 10 | 15 |
| 8 | Reports and pod logs saved; `poc.sh down`; temporary edits put back | | 20 |
| | **Total** | | **300** |

**If time runs short,** step 7 goes first, then step 1's checks. The access log, the drill and the close are what the
session is for.

**A span is kept to about 100,000 events:** a whole load's would be some 465,000, over 1 GB, held in the PoC's 10 GB
database until it is fetched.

### 10.5 When to stop

As §5, with these limits: at 6 h 30 min up the running step finishes and the session ends; at $12 by the hours up, it
ends whatever is left; a load is repeated once at most. `poc.sh up` sets AWS's own shutdown at 7 hours, whatever
happens to the laptop.

### 10.6 Cost, before tax

| | Hours up | Rate | Cost |
|---|---|---|---|
| **Expected** | 5.0 | $1.44, as on 2026-12-27 | **about $7** |
| Low | 5.0 | $1.16, as on 2026-12-14 | about $6 |
| High: a load repeated, and an hour over | 6.5 | $1.57, as on 2026-12-20 | about $10 |

The images' upload is under $0.50. Not in these figures: the $23 to $25 a month the PoC costs while down, paid either
way. The hourly rate may fall, as S3 requests were a third of 2026-12-27's cost and the smaller index files and the
compaction fix should cut them; the estimate doesn't count on it.

**One question for the user during the session:** the last drill left a 1.1 GB copy of the database on the PoC's Postgres
disk (`PGDATA.before-20261227T215015Z`), and this one will leave another. The disk held both sessions, but the old copy
should go before step 5; it is deleted only on the user's word.

### 10.7 Afterwards

As §7. Results go in §11 here, PERFORMANCE.md, ACCESS-LOG-SPEED.md (AS6) and KNOWN-GAPS.md §5, where each row passed
closes its gap.

## 11. The session of 2026-12-29: results

Images from commits `618247a` and `dad1428`. Up 4 h 2 min; about $5.80 before tax at $1.44 an hour, an estimate until Cost
Explorer has the day (S3 requests a document with it). The evidence is in
`~/.local/state/sdh-poc/load/session-20261229/`.

| # | Question | Result |
|---|---|---|
| 1 | A release onto a pipeline with data | **Passed.** Every stage ready; the `purged` and `claimed_at` columns there; both journal indexes built at all four stages, none failed. The journals held under 3,000 events each, so the build's time at size isn't shown |
| 2 | The patient's log at size | **Passed.** 400 documents among 35,000, 4,055 rows: **28.3 s straight after the load** (8.6 s asked again), target 60 s; **3.4 to 6.4 s merged**, target 15 s |
| 3 | A span's log | **Passed.** 90 seconds of the load, 95,979 events in the journals and 71,087 rows in the log, whole both times: 26.0 and 21.9 s to make, 12 s to fetch 130 MB |
| 4 | What the journal's indexes cost | **None seen.** Split did 35,000 in 444 s (471 without the indexes), Postgres 0.50 cores on average (0.52). End to end can't be compared: Spot gave transform 6 pods at first (§11.1) |
| 5 | Compaction | **Passed.** `split_access_subjects` 35,000 files into 6, then 1, then none rewritten in the runs after; the same at every table with a second run. S3 requests a document: not read yet |
| 6 | A restore's tail | **Nothing lost; the time just missed.** Every item ended once at every stage. The last ended **38 minutes** after the restart (68 before, about 35 asked). Every stage's `restore-check` ended with a report |
| 7 | A period with failures and a purge closes | **Passed, but for the signature check.** Closed with exceptions 8 minutes after its end: 224 open failures (20 at split, 10 at convert, 194 at transform), one purge, nothing unexplained; acknowledged. The report's signature wasn't checked (§11.3) |
| 8 | Landing after its last item is purged | **Passed.** It started, audited `landing.last_item_removed`, and landed a new document |
| 9 | The two faults of (lj) | **Passed.** Both restrictions added during the load active within 207 s (limit 10 minutes); the accounting read after the load, landing not restarted |
| 10 | The unreadable register's alert | **Passed.** Fired after 44 s, cleared 11 minutes later |

### 11.1 Spot was short

AWS refused burst nodes for most of the day (`MaxSpotInstanceCountExceeded`, then `UnfulfillableCapacity`). Load 1 had
12 burst nodes at first and 15 at most (16 on 2026-12-27). After the drill the autoscaler had released every burst node
and was backing off, so split's pod waited over 7 minutes and the reset before the close failed; restarting the
autoscaler cleared its wait, and nodes came within a minute.

### 11.2 Found: a duties pod can deadlock as it starts

Transform's duties pod, restarted at 09:41, did nothing for 23 minutes: no maintenance, no reconciling, no accounting,
no error and no alert. A thread dump shows why. It has two CPUs, so two carrier threads for its virtual threads. The
reconciler read data files on virtual threads (`CommittedRecords.committedBetween`); one was initializing Parquet's
`RowGroup` class and waited for the application jar's lock, another waited for that class, and both held their
carriers. The jar's lock was held by the metrics thread, which waited for a lock whose holder had no carrier to run on.
It is the fault of DESIGN.md (dk) in classes (dk) doesn't load beforehand.

For the rest of the session the duties and one-off pods ran with
`-Djdk.virtualThreadScheduler.parallelism=16` (`JDK_JAVA_OPTIONS`), and none stopped again. That makes it less likely; it
isn't the fix, which came the same day (DESIGN.md (lk)).

**Images with the fix**, for the next session: built 2026-12-29 from commits `7559ade` (connectors) and `dad1428`
(transformer), uploaded as `0.1.0-SNAPSHOT-20261229T2016Z`, their digests read back from ECR. They haven't run on AWS.

### 11.3 Not done

- **The report's signature.** `close-drill.sh close` downloads the signed report as the deployer, whose policy denies
  `kms:Decrypt` on purpose. The report is in the locked audit bucket
  (`db-20261229T163634Z/ccda-push/control_ccda_push/accounting/2026-12-29T17-00-00Z.jws`), for someone who may read
  it. Since fixed: the script has the landing node check it, with `accounting-verify` (DESIGN.md (lk)).
- **The tail's 38 minutes:** about 26 until convert's pass could begin (the backlog cleared, then 15 minutes of quiet),
  4.5 for the pass, which opened 35,000 files not yet merged, and 7 for the last 1,068 items at one pod a stage.

### 11.4 Owed at the next session: the data boundary

Steps DB1 to DB4 (DESIGN.md (ll) to (lo)) were built after the session of 2026-12-29. They need images built from their
commits, and first `deploy/reference/postgres-relayout.sql` on the PoC's database, and the PoC's IAM change
(`s3:GetReplicationConfiguration`, `deploy/aws/terraform/persistent/iam.tf`), which isn't applied and needs the user's
approval. Then:

- a stage in the cluster with a boundary of `CA` is refused, naming the `us-east-2` buckets and keys, and with `US` starts;
- `GET /locations` at one stage lists all four, with AWS's own answers (`found`);
- a control API call through a load balancer has the caller's own address, and a made-up `X-Forwarded-For` isn't believed;
- from (ls) to (lu): `csv.columns` set for any CSV load (`deploy/aws`), restrictions matched again after the upgrade
  (UPGRADES.md §3.31), and the lockbox's checks with the register's wider key;
- from (lk): the duties pods without the Java setting above, and a closed period's signature by `accounting-verify`.
