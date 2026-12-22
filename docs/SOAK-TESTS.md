# Soak tests: what needs running time, and where

Status: plan, written 2026-12-20 at the user's request. Nothing in it has been run. The AWS runs so far last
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

What it needs, still to build or check before it starts:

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
   (Part 2, the lockbox, the data boundary), review what privacy means for CSV buyers (KNOWN-GAPS.md, "CSV privacy
   review").
7. **The data boundary** (DATA-BOUNDARY.md, B1–B8): a boundary setting and its compliance check, recovery
   inside it, and access origin audited.
8. **FIPS 140 mode on BC-FIPS and BCFKS:** estimated 2026-12-17, if the user decides it's in.
9. **Enforced feed- and facility-level DS4P tagging,** with restricted records recognised in every format.
   **Designed 2026-12-21:** [DS4P-TAGGING.md](DS4P-TAGGING.md) (DESIGN.md (jv)), choices T1–T8 decided
   2026-12-21 as recommended. **DS1 built 2026-12-21** (DESIGN.md (jw)), **DS2 built 2026-12-21** (DESIGN.md
   (jx)), **DS3 built 2026-12-21** (DESIGN.md (jy)), **DS4 built 2026-12-21** with landing prefixes (DESIGN.md
   (jz)), **DS5 built 2026-12-21** (DESIGN.md (ka)), **DS6 built 2026-12-21** (DESIGN.md (kc): buyer docs,
   `labels-check` on the sandbox); next, the lockbox.

**Phase 3, observability,** sized again once phase 2 is done, since phase 2 changes its scope:

10. O1–O5 (OBSERVABILITY.md §9.1): spans for convert and transform, traces joined across stages, alert rules
    seen to fire, a collector with a private CA, a second back end.
11. O6–O13 (OBSERVABILITY.md §9.1, added 2026-12-20): telemetry for the phase 1 and phase 2 work, alert
    delivery, and the metrics the local soak reads.

**Then the local soak (§3), then the PoC soak.** Phase 3 comes before the local soak because the soak's sampler
reads the same metrics (O13).

Out, as future projects (KNOWN-GAPS.md §5): X12 and HL7 v2 mapping, claims joined to payments, grouping CSV rows,
moving a pipeline's tables, a database per stage, Multi-Region Access Point repair, signing outputs for
their recipients.

## Keeping it up

Mark each row of §2 with its run and result as it is done, local and AWS, and move results into
PERFORMANCE.md and PERFORMANCE-MILESTONES.md as usual.
