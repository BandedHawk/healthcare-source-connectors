# Observability: the review before the soak

**Review, 2026-12-30. Choices V1 to V8 (§4) decided as recommended the same day; OB1 to OB4 are built (§5.1 to §5.4).**
Sections 1 to 3 describe the pipeline as it was before OB1. It opens phase 3 of [SOAK-TESTS.md](SOAK-TESTS.md) §4: what
the pipeline tells its operators today, what can go wrong without anyone being told, and what to build before the
72-hour soak. It sizes again the steps O1 to O13 of [security/OBSERVABILITY.md](security/OBSERVABILITY.md) §9.1, now
that the privacy work is done. Everything below was read from the code, the rules and their tests on 2026-12-30; no
pipeline was run for it.

## 1. In short

Metrics are broad: 22 alert rules, a dashboard, and an audit event for almost everything that matters. The weak part
is what happens **when something stops altogether or keeps failing**. Several of those cases raise no alert, or raise
one that clears by itself while the fault goes on. Convert and transform send no traces, and nothing delivers an alert
to a person. The alerts come first, as an unattended 72-hour run depends on them.

## 2. What works today

| Part | State |
|---|---|
| Metrics | every stage and control pod, each with its pipeline's and pod's name; allow-listed attributes only |
| Alert rules | 22; 18 have a `promtool` test. The 17 there were on 2026-12-23 were loaded and evaluated in a running Prometheus; no record was found of all 22 loaded together |
| Alerts seen firing in a running Prometheus | at least five: the three first lockbox alerts, `SdhFailuresOpen` and `SdhTelemetryMissing`. The two revocation alerts' expressions were seen true, not held for their 15 minutes |
| Dashboard | flow, failures and resources; nothing on the lockbox, labels, accounting, audit archive, data boundary or duties |
| Audit events | exported as logs, and kept in the journal and its archive |
| Traces | landing and split only, not joined |
| Private data | an allow-list at the source and again at export; free-text log lines never leave the pod |

## 3. What can go wrong without anyone being told

### 3.1 A stage that stays down stops being reported

`SdhTelemetryMissing` compares the past hour with the past 10 minutes, so it clears an hour after the last metric
arrived, though the stage is still down. The rule's own test expects that (quiet at 90 minutes). `SdhNoProgress` can't
take over: a stage that sends nothing has no rate to compare with 0.

### 3.2 A pipeline that stops as a whole raises nothing for some intakes

`SdhNoProgress` needs another stage of the pipeline to be storing. If the shared database or broker stops them all, it
stays quiet. `SdhBacklogGrowing` sees it only for an intake that lists its source: HTTP push and queue intakes have no
age to report. The stages after landing rely on the broker's consumer lag, for which nothing is shipped.

### 3.3 Clean-up and recovery that fail every time look healthy

`sdh.duties.runs` counts a run that failed as well as one that worked, so `SdhDutiesStopped` sees a stuck pod but not
one whose every run fails. `maintenance.failed` is a line in the pod's log only. Retention that never succeeds is a
privacy matter, not only a disk one.

### 3.4 Some failures appear only in the pod's own log

Only audit events are exported, never log lines. `HIPAA-OPERATIONS.md` §3.1 asks the analyst to review
`audit.journal_write_failed`, `audit.journal_waiting` and `audit.journal_not_closed` "in the stage logs": someone who
relies on the collector never sees them. While the journal can't be written, entries wait in memory, up to a limit, and
then work stops. `SdhAuditArchiveBehind` probably catches a database that is down, as the archive's passes fail too. It
wouldn't catch writes alone failing, since the archive then finds nothing left to copy.

### 3.5 Things that expire give no warning

No metric says when a certificate, a revocation list or a signing key's overlap runs out. The certificate register
(ENVIRONMENT-SETUP.md) asks the operator to set alerts at 30 and 7 days by hand. A lapsed revocation list refuses every
client of its CA; `SdhCrlFetchFailing` warns only if fetching is on and fails.

### 3.6 Security events have a list, not rules

`stage.message_rejected` (a message with a wrong signature), `connector.fatal`, `lease.lost`, break-glass use and
refused sign-ins are exported, and HIPAA-OPERATIONS.md §3.1 lists them for the SIEM. No rule is shipped for them in any
form, so each buyer writes their own or has none.

### 3.7 Nobody is sent anything

There is no Alertmanager in the reference files, on the sandbox or on AWS. An alert is seen by whoever asks.

### 3.8 Smaller

- Four rules have no test: `SdhAccountingPeriodLate`, `SdhAccountingPeriodUnacknowledged`,
  `SdhClientRevocationUnavailable` and `SdhCrlFetchFailing`.
- Nine metrics aren't in OBSERVABILITY.md §6, the two label counters among them.
- No check searches metrics, traces and logs for a test patient's name or identifier across the whole pipeline.
- A document's path can't be followed as one trace; convert and transform give timings only as totals.

## 4. The choices

All decided as recommended, 2026-12-30.

| | Choice | Recommended |
|---|---|---|
| V1 | Alerts that go quiet (§3.1 to §3.3) | **Fix them first.** A missing stage keeps alerting for days; a pipeline with documents waiting and none finished pages; failed duty runs are counted apart, with their own alert |
| V2 | Failures only in the pod's log (§3.4) | **Give them metrics and alerts; don't export log lines.** Library lines aren't filtered, so exporting logs would weaken the rule that nothing free-text leaves the pod |
| V3 | One trace from landing to gold | **Make the trace ID from the item's ID.** Both are 128 bits, and every stage already knows the item, so the traces join with no change to the signed messages, and records recovered or sent again join too. The earlier plan (O2) carried a trace header on each message |
| V4 | Expiry (§3.5) | **A gauge of the time left** for each certificate, revocation list and key overlap a stage has loaded, with alerts at 30 and 7 days (a list: before its next update) |
| V5 | Security alerts (§3.6) | **Ship rules in Loki's form,** the only log store tried here, and a table of the same conditions for other SIEMs |
| V6 | Delivery (§3.7) | **A reference Alertmanager configuration,** `page` and `warn` apart, shown on the sandbox reaching a test receiver. Real addresses are the operator's |
| V7 | The soak's tools (SOAK-TESTS.md §3) | **Build them in this phase:** a steady feed, a 5-minute sampler that asks Postgres, Kafka and the pods directly, and a verdict |
| V8 | Left out | **A second back end (O5)** until a buyer names one; **FIPS (O10)**, which isn't supported; **exporters for Postgres and Kafka**, which are the platform's; the soak's sampler doesn't need them |

## 5. Order of building

| Step | What | From |
|---|---|---|
| OB1 (**built 2026-12-30**) | The alerts that go quiet, failures only in the pod's log, and expiry: metrics, rules, a test for all of the rules, and the documents | V1, V2, V4; O6, O11 |
| OB2 (**built 2026-12-30**) | Spans in convert and transform, and one trace per document | V3; O1, O2 |
| OB3 (**built 2026-12-30**) | Security rules, Alertmanager, and a dashboard row each for the lockbox and labels, accounting and audit, and duties | V5, V6; O8, O9, O12 |
| OB4 (**done 2026-12-30**) | On the sandbox: each alert that can be caused there caused and delivered; a collector with a private CA; a search of all telemetry for test patients' names and identifiers | O3, O4, O6 |
| OB5 | The soak's feed, sampler, shortened clocks and verdict, tried for an hour or two | V7; O13 |

OB1 to OB3 are local work, OB4 and OB5 need the sandbox, and none needs AWS. The local soak follows OB5.

### 5.1 OB1 as built

DESIGN.md (lw) has the detail; security/OBSERVABILITY.md §6 the metrics and alerts.

| Gap | Now |
|---|---|
| A stage that stays down (§3.1) | `SdhTelemetryMissing` and `SdhNoProgress` look back 3 days. `SdhStageDown`, new, sees a stage's own pods gone even while its control pod still sends |
| A pipeline that stops as a whole (§3.2) | `SdhPipelineStopped`: items landed, nothing stored or failed since. It keeps firing until a stage does something. `SdhInputUnreachable`: no pod of a stage reaches its broker |
| Duties that fail every time (§3.3) | runs counted by result, and `SdhDutiesFailing` |
| Audit entries that can't be written (§3.4) | a gauge of how long the oldest has waited, and `SdhAuditJournalBehind` |
| Expiry (§3.5) | a gauge of the time left, and four alerts |
| Untested rules, undocumented metrics (§3.8) | all 31 rules tested; the nine metrics documented |

**How to tell that documents are waiting:** from the metrics alone, by what landed against what was stored or failed. No
query of the registries was needed, so nothing had to be measured. The limit: a few documents stuck while others go
through show only in the accounting, at the period's close.

**Not covered:** entries unwritten when a pod stops; certificates presented as a client, to the database or Kafka. The
alerts were seen firing in OB4 (§5.4).

### 5.2 OB2 as built

DESIGN.md (lx) has the detail; security/OBSERVABILITY.md §6.2 what a trace shows.

- **One trace a document,** its ID the item's, in all four stages. The messages are unchanged.
- **Convert and transform send spans:** one root a batch for each item, with processing, commit and sending beneath.
- **Sampling needed its own sampler.** OpenTelemetry's decides by bits that are partly fixed in an item's ID: any share
  under a half would have kept no document's trace.
- **Cost:** about 17 microseconds of CPU an item a stage, and 1.3 KB sent. Transform takes about 150 milliseconds of CPU a
  record.

**Not covered:** operators' corrections and items completed by the reconciler have no span. Joined
traces were seen in a running trace store in OB4 (§5.4).

### 5.3 OB3 as built

DESIGN.md (ly) has the detail; security/OBSERVABILITY.md §6.4 the security alerts and §6.5 the delivery.

- **16 security rules** for Loki, and the same conditions as a table for any other store.
- **Delivery:** an Alertmanager configuration that sends pages, warnings and a heartbeat to three receivers. The
  heartbeat, new, lets an outside service tell when Prometheus or the delivery is down.
- **Three dashboard rows:** the lockbox and labels, accounting and audit, and duties.
- **Tried with real programs** by `scripts/alert-delivery-check.py`, on made-up events.

**Not covered:** real receivers, which are the operator's. An alert on a Part 2 source's record without labels (O8's
second half): a stage labels everything from an intake declared so, and nothing tells it of one that should have been.
The alerts from a running pipeline are in §5.4.

### 5.4 OB4 as run

On the sandbox's C-CDA pipeline, 2026-12-30, with `scripts/sandbox.sh observability-check`; DESIGN.md (lz) has the faults
it found and their fixes. Two runs: all seven steps, then the steps with something to put right, on images with the fixes.

| Checked | Result |
|---|---|
| Alerts caused by a real fault and delivered | 31 of the 48 rules, each at the right receiver only |
| What follows from a stage being down | held back while the page for the stage was sent |
| Heartbeat | 18 in the second run, at most 300 seconds apart |
| One trace a document | all 12 sample documents, four stages each |
| A collector with a private CA | metrics arrive over TLS; a collector another CA signed is refused |
| Patients' details | 74 names, birth dates, addresses, identifiers and telephone numbers of the 12 documents: none in the audit events, traces or metrics |
| Documents sent during the faults | 342 and 168: all through once the faults were undone |
| Dashboard | the new rows looked at in Grafana; the open failures' panels corrected |

**17 rules weren't caused on the sandbox,** and rest on `promtool` or made-up events: `SdhTelemetryMissing`,
`SdhSourceUnreachable`, `SdhLandingStalled`, `SdhBacklogGrowing`, `SdhDutiesFailing`, `SdhDataOutsideBoundary`,
`SdhDataLocationUnknown`, `SdhCpuThrottled`, `SdhHeapNearFull`, `SdhStateTampered`, `SdhPurgeFailed`,
`SdhKeyChangeFailed`, `SdhNetworkRefused`, `SdhLabelsLowered`, `SdhRestrictionOverridden`, `SdhNoAuditEvents` and
`SdhProcessesStopping`.

**Not covered:** a real receiver, or a person told. The dashboard's two panels on lockbox reads and labels had no data in
the runs' hours.

### 5.5 OB5 as run

`scripts/sandbox.sh soak` (SOAK-TESTS.md §3), tried on the sandbox's C-CDA pipeline on 2026-12-30: 90 minutes at 6
documents a minute, with a stage's pod killed every 15 minutes.

| Checked | Result |
|---|---|
| Documents | 540 of 540 acknowledged ended at transform; 225 failed there, all of the 5 samples that should |
| Sent again | 1 push, whose answer a killed landing pod lost: landed as an item of its own, so 541 items |
| Pods | 5 killed by the run; no other restart |
| Accounting | 5 periods of 15 minutes closed and balanced |
| Audit journals | all 4 stages' agree with their archives |
| Duties | every one at its shortened interval |
| Commit times | level: about 40 ms at landing and split, 70 at convert, 100 at transform |
| Gold | 326 bundles read, no check failed, **when run again after the trial** (below) |
| Not judged | memory, threads, files, sockets, connections and growth: 16 of 37 checks need a longer run |

**The trial's own command ended in two faults, both in the tools and fixed:** the gold check's reader lacked database
grants that only the lockbox checks gave, so on a new cluster it could read nothing; and the verdict didn't find the
samples it compares with. A run of 9 minutes
from start to finish then lost nothing (48 of 48 documents) and passed the gold check by itself. Its verdict failed on two
rules that a run so short can't meet, a minute's feed held up by a kill and a duty whose pod was killed before it was due.
Both rules were corrected, and the same run judged again passes.

**To watch in the soak:** a landing pod's memory rose from 45% to 77% of its limit in the 60 minutes before it was
killed. 60 minutes doesn't show whether it levels off.

## 6. What this won't cover

- **An alert that depends on the collector** can't fire while Prometheus itself is down. The heartbeat (§5.3) shows it, if
  the operator gives it a service outside the cluster.
- **Traces are for finding faults, not evidence.** The audit journal stays the record.
- **The provenance site's alarm** (O12) needs a real mailbox, which is the user's to name.
