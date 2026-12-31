# Soak tests: what needs running time, and where

Status: plan, written 2026-12-20 at the user's request. The local soak's tools are built and were tried for 90 minutes
on 2026-12-30 (§3); neither soak has been run. The AWS runs so far last
about 20 minutes of load (PERFORMANCE.md §11.1), and the longest session, 8.5 hours, was mostly drills. No stage
has run for a day or more anywhere.

## 1. The order (the user, 2026-12-20)

1. **First, every feature needed before the code goes into the corporate CI/CD pipeline** (§4). A soak
   measures the product as it will ship. A feature added later (the access log writes on every read, and the
   spans add work at every stage) would change what was measured.
2. **Then as much of the soak as possible locally** (§3). Local runs cost no cloud money, and they find leaks,
   scheduled duties that fail, and clocks that run out before the paid run does.
3. **Then one 72-hour run on the AWS PoC**, only for what can't be shown locally (§2, the "AWS" column). It
   needs the user's cost approval (an estimate is made when it's planned; costs are quoted before tax), and
   `--long-test "reason"`, and the stack goes down after it.

## 2. What needs running time

"Local" means the sandbox (`scripts/sandbox.sh`, minikube sdh-demo) running for one to three days, at a steady feed
it can keep (a few documents a second), with the clocks shortened where §3 says. "AWS" means the PoC at a
steady feed just under capacity.

| What needs time | Why minutes don't show it | Local | AWS |
|---|---|---|---|
| Heap, native memory, threads, file handles and connections of every pod | a leak shows over hours; the restore repair and landing's table maintenance grew to their limits on AWS (KNOWN-GAPS §5) | yes: per-pod memory every 5 minutes for 72 h, with no restarts allowed | at size, to check the 2 GiB landing node and 1.5 GiB control pods |
| Iceberg commit timings with a day of snapshots kept: table refresh, metadata write, catalog update | the plateau comes once 24 h of snapshots exist (PERFORMANCE.md §11.1) | the shape, with snapshot retention cut to 1 h | the real figures on S3 |
| Compaction, snapshot expiry, orphan removal, held replaced files (DESIGN.md (hk)) | they run on schedules of hours | yes, with shortened schedules | at size |
| Postgres: growth, vacuum, WAL, registry retention's deletes against the load | needs a day of rows, and retention's first pass (KNOWN-GAPS §6) | yes, with the shortest retention period cut | yes: the one measure that decides on partitioned registry tables (KNOWN-GAPS §5) |
| Kafka disk against 30 days' retention; the landing ledger index's growth | grows with every item | the slope | the slope at size, checked against DEPLOYMENT.md "Sizing Postgres and Kafka" |
| Accounting: daily periods closing, the 24 h deadline, `period_late`, amendments, the 3-day unacknowledged alert, the cost of the 15-minute counts over a full day | the periods are a day; the alert needs 3 days | yes, with `sdh.accounting.length` an hour and `deadline` and `acknowledge-within` cut to hours; and one day at the defaults | the counts' cost at 15M a day (AC2) and one real close |
| The audit journal and its archive chain over days, pruning, `audit-verify` across days | 7 events a split item add up; pruning is daily | yes | the archive's growth and cost |
| Keys and credentials expiring and rotating: the KEK rotation, signing keys, key overlap ending (`keys.overlap_expired`), the agreement key lifetime, tokens, certificates and the CRL's next update, debug grants (8 h, 24 h) | each has its own clock, hours to days | yes: short lifetimes set for the run, and one rotation of each key mid-load | no, beyond what runs on its own |
| Scheduled duties: retention, backups and point-in-time recovery, the versioning check, the scheduled site check, the reconcilers, the expired-claim sweep | daily or hourly, and only seen to work once or twice | yes | yes, with the real backups |
| Node and pod loss over days: Spot interruptions, claim hand-over, landing's standby taking over a large ledger | Spot churn is random, and only AWS has it | pod and VM kills on a timer (the sandbox has no `SDH_LOAD_KILLS` yet; the AWS load test has) | yes |
| p99 latency and documents a second staying flat | drift shows over hours | the drift, at a low rate | yes, against the targets (60 docs/s, p99 200 s) |
| Telemetry volume and alert rules firing | logs and metrics grow; alert rules haven't been seen firing (O-items) | yes, with the reference rules loaded | no |
| A restore after days of running | backups consistent after days of maintenance | yes, one restore drill at the end | yes, the drill at size |
| Cost a day | | no | yes: dollars per million documents and per day, before tax |

## 3. The local soak

`scripts/sandbox.sh soak <hours>` runs it, built 2026-12-30 (`scripts/soak.sh`, `scripts/soak.py`; its tests are
`scripts/soak_test.py`). Each run keeps its samples, its verdict and a report with plots in a folder of its own.

| Setting | What it is | Default |
|---|---|---|
| `SDH_SOAK_RATE` | documents a minute | 6 |
| `SDH_SOAK_KILL_MIN` | minutes between the kills of a stage's pod, each stage in turn, forced and graceful by turns | 360 |
| `SDH_SOAK_SAMPLE_SEC` | seconds between samples; under 180 leaves gaps in the duties and commit times | 300 |
| `SDH_SOAK_RETENTION=yes` | also cuts split's and convert's record retention to 1 day. **It deletes older sandbox records** | off |
| `SDH_SOAK_OUT` | the run's folder | in `state/` |

It judges memory only for a pod that ran 6 hours past its warm-up, and growth a document only from 12 hours; a shorter
run says "not judged", not "passed". `soak undo` puts the clocks back after a run that was cut short.

**Not in the tools yet,** of what §2 asks for locally: VMs destroyed on a timer, a key rotation mid-load, short token
and grant lifetimes, the restore drill at the end, the reference alert rules loaded during the run, and a day of
accounting at its defaults. Landing's records and the registries can't be aged in 72 hours: the least retention they
accept is 7 days or more.

What was asked for:

- **A steady feed for days:** the load test runs bursts of minutes. A rate setting and a duration on the sandbox
  feed, so it runs for 72 hours at a fixed rate.
- **A sampler:** every 5 minutes, each pod's memory, restarts, threads and open connections, Postgres size by
  table, dead tuples and WAL, Kafka disk, bucket bytes, and the commit timings, written to a file, with a
  plot at the end.
- **Shortened clocks,** set only for the run and listed in its report: snapshot retention, maintenance
  schedules, the shortest retention period, the accounting period and deadline, key and token lifetimes,
  grant lengths.
- **A verdict at the end:** nothing lost (accounting balanced for every closed period, the gold check),
  no pod restarted except by the kills, memory flat after the first hours, and every scheduled duty seen to run.
- **The host:** the sandbox's VMs run for three days, so the machine must stay awake, and sdh-it stays stopped
  meanwhile (only one fits). The VMs are stopped after the run, as after any run.

## 4. Features to finish before CI/CD, and so before the PoC soak

Confirmed by the user 2026-12-20, in this order. Each phase starts when the one before it is done.

**Phase 0, the AWS session already planned** (the next-session plan): unchanged, before any of this.

**Phase 1, the smaller gaps** from KNOWN-GAPS.md §5:

1. the Iceberg catalog's rows writable by any stage (a REST catalog with grants, or row security);
2. revocation lists read from a file, not fetched from their distribution point, and OCSP with no cache;
3. data checks' warnings not kept for records that map.

Decided with the user on 2026-12-20, after the AWS session (DESIGN.md (jh)): phase 1 also takes the two
performance findings of that session, and goes in this order: gold's count made incremental; the reconcilers' tail
after a restore; the catalog's rows kept to their stage by Postgres row security on the catalog's tables, by
namespace (not a REST catalog); revocation lists fetched from their distribution points on a schedule, OCSP answers
cached until their next update, and a caller refused when neither can be had and the last list has expired (fail
closed, a soft fail only as a named waiver); and a mapped record's warnings given to the producer in the producer
report, opt-in per report (`--warnings`), as rule ID, severity, line and column, never values. The period-close fix
found in the same session is done (DESIGN.md (ji)).

The fourth smaller gap, restricted records not recognised in CSV, X12 and the other formats, moves into phase 2's
DS4P tagging: a feed's or facility's enforced label is how a format with no labels of its own gets one.

**Phase 2, the security and privacy features.** **Order revised by the user 2026-12-21:** the access log (item 5,
AL1–AL6) first; then the DS4P tagging (item 9), since the lockbox needs its labels for Part 2 records and source-set
blocks; then the lockbox built (item 6, LB1–LB8); then the data boundary (item 7), on the defaults one boundary per
pipeline and telemetry leaving it only as a named crossing; FIPS (item 8) only if the user decides it's in. Each
feature records its own audit events and counts; dashboards, alert rules and delivery wait for phase 3. These add operations, events and refusals that operators will
need to see, so observability waits for them:

4. **PHIPA's lockbox, examined:** what the product must do for an individual's express instruction, compliant
   in the US too. It comes first because what it finds may change the access log (a withheld record's access
   is logged) and the tagging (a lockbox may be carried as a label). **Examined 2026-12-20:** [LOCKBOX.md](LOCKBOX.md), its
   choices (L1–L10) decided 2026-12-21; build LB1–LB8 after the access log's AL6.
5. **The access log naming the patient** (PHIPA s. 10.1): designed, choices confirmed (DESIGN.md (jf)); AL1–AL6
   built 2026-12-21 (DESIGN.md (jp)–(ju)); the sandbox run with `ontario-phipa` on passed 2026-12-21.
6. **PHIPA's lockbox, built:** whatever item 4 finds. **LB1 built 2026-12-22** (DESIGN.md (kd)), after LOCKBOX.md was
   aligned with the DS4P tagging as built; **LB3 built 2026-12-22** (DESIGN.md (ke)), with blocks set at the source
   (option 2) and the buyers' guide [security/PRIVACY-OPTIONS.md](security/PRIVACY-OPTIONS.md); **LB2 built
   2026-12-22** (DESIGN.md (kf)); **LB4 built 2026-12-22** (DESIGN.md (kg)); **LB5 built 2026-12-22** (DESIGN.md
   (kh)); **LB6 built 2026-12-22** (DESIGN.md (ki)); **LB7 built 2026-12-22**, recovery (LB7a, DESIGN.md (kk)) too
   (DESIGN.md (kj)); LB8 next. **Then, once all the privacy handling is done**
   (Part 2, the lockbox, the data boundary), review what privacy means for CSV buyers: **reviewed 2026-12-29**
   ([CSV-PRIVACY.md](CSV-PRIVACY.md)); choices P1–P7 decided; CP1 (the set kit),
   CP2 (the header check), CP3 (patients no restriction can find) and CP4 (the guides, and
   `csv-privacy-check` on the sandbox) done 2026-12-30.
7. **The data boundary** (DATA-BOUNDARY.md, B1–B8): a boundary setting and its compliance check, recovery
   inside it, and access origin audited. **Built 2026-12-29** (DESIGN.md (ll) to (lp)); its AWS checks are owed.
8. **FIPS 140 mode on BC-FIPS and BCFKS:** estimated 2026-12-17, if the user decides it's in.
9. **Enforced feed- and facility-level DS4P tagging,** with restricted records recognised in every format.
   **Designed 2026-12-21:** [DS4P-TAGGING.md](DS4P-TAGGING.md) (DESIGN.md (jv)), choices T1–T8 decided
   2026-12-21 as recommended. **DS1 built 2026-12-21** (DESIGN.md (jw)), **DS2 built 2026-12-21** (DESIGN.md
   (jx)), **DS3 built 2026-12-21** (DESIGN.md (jy)), **DS4 built 2026-12-21** with landing prefixes (DESIGN.md
   (jz)), **DS5 built 2026-12-21** (DESIGN.md (ka)), **DS6 built 2026-12-21** (DESIGN.md (kc): buyer docs,
   `labels-check` on the sandbox); next, the lockbox.

**Phase 3, observability,** sized again once phase 2 is done, since phase 2 changes its scope. **Reviewed 2026-12-30**
([OBSERVABILITY-REVIEW.md](OBSERVABILITY-REVIEW.md)): choices V1–V8 decided as recommended, in a new
order, OB1–OB5; OB1, the alerts, OB2, the traces, OB3, security alerts and delivery, built, and
OB4, all of it tried on the sandbox, done 2026-12-30; next OB5, the soak's tools:

10. O1–O5 (OBSERVABILITY.md §9.1): spans for convert and transform, traces joined across stages, alert rules
    seen to fire, a collector with a private CA, a second back end.
11. O6–O13 (OBSERVABILITY.md §9.1, added 2026-12-20): telemetry for the phase 1 and phase 2 work, alert
    delivery, and the metrics the local soak reads.

**Then the local soak (§3), then the PoC soak.** Phase 3 comes before the local soak because the soak's sampler
reads the same metrics (O13).

Out, as future projects (KNOWN-GAPS.md §5): X12 and HL7 v2 mapping, claims joined to payments, grouping CSV rows,
moving a pipeline's tables, a database per stage, Multi-Region Access Point repair, signing outputs for
their recipients.

## 5. The local test before the next AWS session (planned 2026-12-22)

Asked for by the user on 2026-12-22, as LB8 widened: one local test of every feature built since the last full
local check (phase 1, 2026-12-20), and of their recovery from the pipeline's failures, so that the next AWS session
(KNOWN-GAPS.md, "The next AWS session": items 1 to 7, and the items this adds) finds nothing a free run could have.
Decided the same day: the sandbox gets a gold check of its own, run as a buyer's reader would (the AWS one, ported),
with a lockbox mode, used again on AWS; the next AWS session is the planned measurement session, not the soak.

**What is tested, and where.** The harness has no transform stage at any level, so what lives at transform (the
access log's register, the labels on gold, the lockbox) is checked through the demo pipeline's transform stage, by
the sandbox's checks, as `labels-check` and `access-log-check` already are.

| Feature | Checked by | Failures it must come through |
|---|---|---|
| Phase 1 (gold count, resender, catalog row security, revocation, warnings) | the harness's sandbox level, all scenarios; `accounting-check` | as on 2026-12-20 |
| The access log (AL1–AL6) | `access-log-check` | a transform pod killed mid-batch |
| DS4P labels (DS1–DS6) | `labels-check`, both pipelines | as above |
| CSV privacy (CP1–CP4) | `csv-privacy-check`, on the CSV pipeline and the C-CDA one: a restriction on a CSV patient, a blocked row, a changed header, rows with no patient number | the same row in two files |
| Lockbox: operator side (LB4–LB7) | `lockbox-check`, new: restrictions added and withdrawn by hand and by the signed feed mid-load, operator views refused at each stage, overrides asked, approved, revoked and reviewed, `restriction-rematch`, the policy row and the alert rules | a transform pod killed during matching and during a pass; the database unreachable (fail closed, `SdhRestrictionsUnavailable`, then recovery); the store unreachable while changes are made (kept by the duty after); a feed file unsigned or signed by no trusted key |
| Lockbox: readers (LB3, LB7) | `gold-check`, new on the sandbox, in its lockbox mode: every gold record read with the register on; none a restriction covers comes back whole; outcomes counted | restrictions made and withdrawn while it reads |
| Lockbox: recovery (LB7a) | `lockbox-check --restore`: the demo pipeline's database backed up, restrictions and grants changed, restored, `restore-check` and `restore-repair` on the transform stage | the restore itself |
| No loss across all of it | `gold-check` (every item landed is in gold once), `accounting-check` | a worker node destroyed mid-load |
| Alert rules | `alert-rules-check` with `promtool` in the `lgtm` pod, and the three lockbox alerts seen firing | |

**One run of all of it:** `scripts/sandbox.sh recent-check` runs the above in order, under the demo feed, and writes
one report. Its results go in SANDBOX.md "Checked" and here. **Added to the next AWS session:** the labels' cost, the
lockbox's matching and passes at size, the gold check's lockbox mode under the 100-a-second load, a restore drill
with lockbox changes after T, and the lockbox alerts.

**Run 2026-12-22 (DESIGN.md (kl)).** `recent-check` on `ccda-push` (report
`state/recent-check-20261222T201903Z.txt`), with each check also run alone while building it:

| Check | Result |
|---|---|
| `lockbox-check` | passed, 59 checks: the feed (taken; unsigned and a stranger's key refused), a restricted person's document matched with every transform pod killed, both passes, the operator views refused at three stages, an override, rematch, the audit events, the gold check (281 messages, 5 held refused, 101 open read whole, 0 failed) and failing closed with the register unreadable, promtool's rule tests, `SdhConsentFeedRefused` firing, and the register put back to T and repaired (2 changes replayed) |
| `labels-check` | passed (C-CDA; CSV not rerun: unchanged since DS6) |
| `node-loss-check` | the pipeline lost nothing: worker `sdh-demo-m02` destroyed with 121 of 300 stored, every item landing took (216) ended at split, convert and transform once, none twice; the check failed itself, counting the 84 pushes its pusher never made (the producer pod was on that node) as lost, fixed to count what landing acknowledged. **Rerun alone, passed:** `sdh-demo-m03` (landing, convert, a transform pod and a Kafka broker) destroyed with 109 of 300 stored; all 300 acknowledged ended; landing held 301, one push resent by the pusher after the node took its answer, landed as an item of its own (a resubmission, never merged), and all 301 ended at split, convert and transform once, none twice |
| `access-log-check` | passed, 26 checks |
| `accounting-check` | today's period balanced at every stage and gold, the loader's receipts; failed on the two parts that need a past period with gold, which the sandbox has none of (its earlier days took no documents to gold): left to the AWS session's item 1 |
| harness sandbox level | passed, all 15 scenarios (outages, failover, restore, erasure among them) |

**Added 2026-12-23 (DESIGN.md (km), (kn)):** `lockbox-keys-check`, run after the laptop's upgrade to Mint 27: passed,
26 checks. 16 sealed rows moved to a second Vault key, once, and the next run moved none; with the first key taken
from the stage and the register emptied, `restore-repair` put back all 40 versions from their copies under the second
key, and a withdrawal opened a Consent put back; a restricted item's purge took its rows and left the restriction and
another person's rows; the register moved back to the first key. Not covered: `erase` (it ends the pipeline;
`DataLifecycleTest`), and a key a provider names otherwise than the setting does (the AWS session's item 8).

The whole `lockbox-check` was run again the same day: 85 checks passed and one failed, the gold check, which couldn't
read the record of the item purged earlier: its message is still on the topic, its record gone from gold. The check
now takes the purged items (`PURGED_ITEMS`) and fails if one can still be read; run again alone (`lockbox-gold-check`)
it passed: 9 records held and refused, 422 read whole, 2 purged and gone.

**Found:** the lockbox's alert counters started each pod's series at its first count, so `SdhConsentFeedRefused` never
fired on a pod's refused file; fixed (DESIGN.md (kl)). Three older alerts watched counters of rare events the same way
(`SdhClientRevocationUnavailable`, `SdhCrlFetchFailing`, `SdhFailuresRising`); fixed the same day, by unit test only
(their firing on the sandbox is left to the AWS session's revocation item). **Not covered locally:** restrictions made
while under load (the checks ran one after another, the lockbox's with the gateway holding the transform stage), a
register outage seen by the stages themselves, four-eyes override grounds (PHIPA's are single-person), a
whole-database restore with lockbox changes (the harness has no transform stage; AWS drill A3), and an accounting
close with gold.

## Keeping it up

Mark each row of §2 with its run and result as it is done, local and AWS, and move results into
PERFORMANCE.md and PERFORMANCE-MILESTONES.md as usual.
