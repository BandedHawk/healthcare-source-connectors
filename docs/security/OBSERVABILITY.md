# Wiring observability: the stages, the collector and your tools

For the customer's platform administrator and whoever runs their monitoring: what each pipeline pod sends, what to
set on the stages, how to deploy the OpenTelemetry Collector that receives it, where to send each kind of signal,
what to watch and alert on, and how to check it works. Where the audit events must end up, and why, is
[HIPAA-OPERATIONS.md](../HIPAA-OPERATIONS.md) §2.7: this document gives the whole collector, and points there for
the audit store. What each audit event means is [AUDIT-EVENTS.md](AUDIT-EVENTS.md); the design is DESIGN.md §12.

**What has been tried.** The sandbox sends all three signals to Grafana's LGTM image through a collector
(`deploy/sandbox/infra/telemetry.yaml`). The AWS PoC sends metrics to Prometheus's OTLP receiver
(`deploy/aws/k8s/infra/telemetry.yaml`), and drops traces and logs. The other back ends in §5 follow their own
documentation and haven't been tried here.

## 1. What the pipeline sends

```
pipeline namespace(s)                            monitoring namespace          your tools
┌───────────────────────────┐                    ┌──────────────────────────┐
│ landing, split, convert,  │ OTLP/HTTP protobuf │ OpenTelemetry Collector  │ logs ────► SIEM / audit store
│ transform workers         │ ─────────────────► │ 2 replicas, port 4318    │ metrics ─► Prometheus, Mimir…
│ sdh-control-<stage> pods  │ /v1/logs           │ receivers → processors → │ traces ──► Tempo, Jaeger, X-Ray…
│ (every pod, push only)    │ /v1/metrics        │ exporters                │
│                           │ /v1/traces         │                          │
└───────────────────────────┘                    └──────────────────────────┘
```

Every pod of every stage, the control pods included, **pushes** to one endpoint, `sdh.telemetry.otlp.endpoint`,
over **OTLP/HTTP with protobuf**: `/v1/logs`, `/v1/metrics` and `/v1/traces` are appended to it. There is no gRPC
exporter and nothing to scrape: no pod serves a `/metrics` page.

| Signal | What it is | How much |
|---|---|---|
| **Logs** | **Only audit events**, as log records named `sdh.audit.<event>`, with allow-listed attributes and the event name as the body. No other log line is exported | a few per item, sent at once |
| **Metrics** | the stages' own (`sdh.*`, §6), the JVM's (`jvm.*`, `process.*`, `system.*`), and a few about the OpenTelemetry SDK itself | about 70 JVM series a pod, and the stage's own, every 60 s |
| **Traces** | from every stage, one trace a document (§6.2); every one sampled unless set | 5 to 8 KB a document |

**None of it holds PHI.** Every attribute passes an allow-list at the source and again at export, exception
messages are never recorded (only their classes), and free-text log lines never leave the pod (DESIGN.md §12). So
a stage may send plain HTTP to a collector **inside the cluster**; the profile allows it. Beyond the collector, use
TLS, because the audit events and the metrics describe what the pipeline did and when.

**The pods' standard output** holds the product's own log lines and the audit events again (logger `sdh.audit`).
None of it holds a document's content (DATA-FLOWS.md), but library lines aren't filtered as the export is. If you
collect container logs with a node agent, keep them under the same access as the audit store, and don't treat them
as the audit record: the journal and the export are.

## 2. On the stages

### 2.1 The settings

In each stage's `application.yml` (the workers' ConfigMap; the control pods read the same file):

| Setting | Default | |
|---|---|---|
| `sdh.telemetry.otlp.endpoint` | none | the collector's OTLP/HTTP base URL, such as `http://otel-collector.<monitoring-ns>.svc:4318`. **Required under the `hipaa` profile** (`audit-export`). Unset, nothing is exported |
| `sdh.telemetry.otlp.headers` | none | request headers, for a collector that needs a token, such as `Authorization`. Take the value from a Secret, through an environment variable, never in the ConfigMap |
| `sdh.telemetry.otlp.timeout` | `10s` | per export request |
| `sdh.telemetry.otlp.trusted-cas` | none | a PEM file of the CAs the collector's certificate is checked against, for an `https://` collector with your internal CA's certificate; set, only those are trusted. Mount it with the keys. Unset, the JVM's default trust store |
| `sdh.telemetry.metric-interval` | `60s` | how often metrics are sent. Shorter gives finer graphs and more series points |
| `sdh.telemetry.jvm-metrics` | `true` | `false` stops the JVM's metrics |

```yaml
sdh:
  telemetry:
    otlp:
      endpoint: "http://otel-collector.sdh-monitoring.svc:4318"
      # headers: { Authorization: "${OTLP_AUTHORIZATION}" }    # only for a collector outside the cluster
```

For a collector outside the cluster, use `https://`. The exporters check the collector's certificate against the
JVM's default trust store, or, with `trusted-cas` set, against those CAs only: every exporter (traces, logs and
audit events, the stage's metrics, the JVM's metrics, and the admin commands' audit events). A collector inside the
cluster, relaying onward with TLS, avoids the question.

### 2.2 Name each pod, and its pipeline

Each stage reports its `service.name`: `landing-connector`, `file-connector` (the split stage), `convert-stage` or
`transform-stage`. Its control pods use the same name.

**Name the pipeline in the settings.** `sdh.telemetry.pipeline` is sent as `service.namespace`, which tells two
pipelines' stages apart, since they share service names. The reference settings (`deploy/reference/`) set it to
`${PIPELINE}`, filled in with the rest of the pipeline's names. It must be lower-case letters, digits and hyphens,
at most 59, so that `sdh-<pipeline>` is a valid namespace; a stage refuses to start with any other. A
`service.namespace` given to OpenTelemetry directly (`OTEL_RESOURCE_ATTRIBUTES`, or
`management.opentelemetry.resource-attributes`) wins over it.

**Every kit Deployment, workers and control, sets in its pod template** (keep it if you write your own manifests):

```yaml
env:
  - name: POD_NAME
    valueFrom: { fieldRef: { fieldPath: metadata.name } }
  - name: OTEL_RESOURCE_ATTRIBUTES
    value: "service.instance.id=$(POD_NAME)"
```

- **`service.instance.id`, one per pod, is not optional.** Without it every pod of a stage writes the same series:
  two pods' counters interleave, Prometheus reads each drop as a reset, and rates come out tens of times too high.
  We found that on the PoC (PERFORMANCE.md §10).
- Kit READMEs before 2026-11-28 had `service.namespace=<pipeline>` here, filled in by hand. It still works, and
  wins over the setting; drop it once `sdh.telemetry.pipeline` is set.
- Instead of the variables, the collector's `k8sattributes` processor can add the pod's name and namespace, given
  read access to pods through its own service account. The variables need no extra rights.

### 2.3 The network

The pipeline's NetworkPolicies must let every stage pod, control pods included, reach the collector on 4318
(NETWORK.md). `deploy/reference/network-policies.yaml` (`to-platform`) allows 4318 to the platform namespace
(`${PLATFORM_NAMESPACE}`); the collector's own policy must let the pipeline namespaces in, as the PoC's do for
namespaces labelled `sdh.smiledigitalhealth.com/infra-client`.

## 3. The collector

Use the OpenTelemetry Collector's **contrib** distribution (we test with `otel/opentelemetry-collector-contrib`
0.162.0), or a provider's build of it such as ADOT on AWS. Check exporter options against the version you deploy.

### 3.1 Deploying it

- **Two replicas** on different nodes, behind a Service `otel-collector` on 4318, with a PodDisruptionBudget of
  `minAvailable: 1`. A stage's export is best effort: what is lost while no collector answers is still in the audit
  journal (HIPAA-OPERATIONS.md §3.2), but not in the metrics or traces.
- **A persistent volume** per replica for the logs exporter's queue (a StatefulSet, or one volume each), so audit
  events waiting for the store survive a restart.
- **Memory:** 256 MiB was enough for one pipeline at the PoC's rates; set `memory_limiter` to 80% of the limit.
- **Hardened** like the stages: non-root, read-only root filesystem, no capabilities, seccomp `RuntimeDefault`
  (the sandbox's manifest has all four).
- **Its own NetworkPolicy:** in, from the pipeline namespaces on 4318; out, only to the back ends' endpoints and
  DNS.

### 3.2 A configuration with all three pipelines

This sends audit logs to the SIEM's OTLP intake, metrics to Prometheus, and traces to Tempo. §5 gives the exporters
for other back ends; swap them in without changing the rest. The same, split into a shared file and one file per
audit store, each checked with the collector's `validate`, is in `deploy/reference/collector/`, with a StatefulSet
to run it. Since contrib 0.162.0 the OTLP/HTTP exporter is `otlp_http`; `otlphttp` still works, with a warning.

```yaml
receivers:
  otlp:
    protocols:
      http: { endpoint: "0.0.0.0:4318" }   # the stages use HTTP only; leave gRPC off
processors:
  memory_limiter: { check_interval: 1s, limit_percentage: 80, spike_limit_percentage: 20 }
  batch: {}
extensions:
  health_check: { endpoint: "0.0.0.0:13133" }
  file_storage/audit: { directory: /var/lib/otelcol/audit }   # on the persistent volume
exporters:
  otlp_http/audit:                                # the audit store: HIPAA-OPERATIONS.md §2.7 for the choices
    endpoint: https://siem.example.internal/otlp
    headers: { Authorization: "${env:SIEM_TOKEN}" }
    tls: { ca_file: /etc/otelcol/ca/ca.crt }
    sending_queue: { enabled: true, storage: file_storage/audit }
    retry_on_failure: { enabled: true, max_elapsed_time: 0 }   # 0: keep retrying, never drop
  otlp_http/prometheus:
    metrics_endpoint: http://prometheus.sdh-monitoring.svc:9090/api/v1/otlp/v1/metrics
  otlp_http/tempo:
    endpoint: http://tempo.sdh-monitoring.svc:4318
service:
  extensions: [health_check, file_storage/audit]
  pipelines:
    logs:    { receivers: [otlp], processors: [memory_limiter, batch], exporters: [otlp_http/audit] }
    metrics: { receivers: [otlp], processors: [memory_limiter, batch], exporters: [otlp_http/prometheus] }
    traces:  { receivers: [otlp], processors: [memory_limiter, batch], exporters: [otlp_http/tempo] }
```

The rules that matter:

- **The logs pipeline keeps everything.** No `filter`, sampling or `nop` exporter on it: dropping an `sdh.audit.*`
  record is an audit gap. Everything on it is an audit event, so it needs no routing.
- **Metrics and traces may be thinned,** if volume costs too much: a tail-sampling processor on traces, or a
  `filter` dropping `jvm.*` on metrics. Never drop `sdh.*` metrics you alert on (§6).
- **Each back end gets its own exporter and queue,** so an outage of one doesn't hold up the others.
- **Don't use `nop`** for logs under the profile, as the PoC still does (HIPAA-OPERATIONS.md §2.7).

## 4. Prometheus and Grafana, as tried on the PoC

Prometheus 3 takes OTLP directly; nothing scrapes the stages.

- Start it with `--web.enable-otlp-receiver`, and in `prometheus.yml` promote the pod's name to a label:

  ```yaml
  otlp:
    promote_resource_attributes: [service.instance.id, service.namespace, k8s.namespace.name]
  ```

- `service.namespace` and `service.name` become the `job` label, as `claims/convert-stage`, and `service.instance.id` the `instance` label.
- **Names change on the way in:** dots become underscores, a counter gains `_total`, and a unit is added:
  `sdh.items.completed` is `sdh_items_completed_total`, `sdh.commit.duration` is
  `sdh_commit_duration_seconds_bucket`, `_sum` and `_count`, and `sdh.process.cpu_time` is
  `sdh_process_cpu_time_seconds_total`. Check a few in Prometheus before writing alert rules.
- Grafana reads Prometheus (and Tempo for traces) as data sources. The sandbox's LGTM image bundles all of them;
  it suits a test cluster, not production.

## 5. Other back ends

| Back end | Metrics | Traces | Identity |
|---|---|---|---|
| **Grafana Mimir, Cortex, Thanos** | `prometheusremotewrite`, or `otlp_http` to Mimir's OTLP endpoint | `otlp_http` to Tempo | a tenant header and token from a Secret |
| **Grafana Cloud** | `otlphttp` to the stack's OTLP gateway (all three signals) | the same | basic auth: instance ID and token, from a Secret (`basicauth` extension) |
| **AWS** | `prometheusremotewrite` with the `sigv4auth` extension to Amazon Managed Service for Prometheus; or `awsemf` to CloudWatch metrics | `awsxray` to X-Ray | an IAM role for the collector's service account (IRSA or EKS Pod Identity), limited to writing; VPC endpoints for the services in private subnets |
| **Azure Monitor** | `azuremonitor` to Application Insights | the same | the connection string in a Secret, or Entra authentication where the exporter supports it |
| **Google Cloud** | `googlemanagedprometheus` | `googlecloud` (Cloud Trace) | Workload Identity, with a Google service account allowed to write metrics and traces |
| **Datadog** | `datadog` | the same | an API key in a Secret |
| **Splunk Observability** | `signalfx` | `otlphttp` to its trace endpoint | an access token in a Secret |
| **Elastic** | `otlphttp` to Elastic's OTLP intake, or `elasticsearch` | the same | an API key in a Secret |

The audit logs go to a store the pipeline's own staff can't change, chosen in HIPAA-OPERATIONS.md §2.7, whatever
the metrics and traces use. It may be the same product (Splunk, Elastic, a Loki tenant) if access to it is kept
apart. Every link leaving the cluster uses TLS, checked against the customer's CA.

## 6. What to watch

The stages' own metrics. The names are as they leave the pod; §4 gives Prometheus's form.

| Metric | Type | Stage | Shows |
|---|---|---|---|
| `sdh.intake.up` | gauge (0/1) | landing | whether the source can be read |
| `sdh.intake.last_poll_age` | gauge (s) | landing | time since the source was last listed |
| `sdh.intake.outage_seconds` | gauge (s) | landing | how long the source has been unreachable |
| `sdh.landing.backlog`, `sdh.landing.oldest_waiting_age` | gauge | landing | items seen and not yet landed, and the oldest's age (the age for an intake that lists its source; an HTTP push intake has the backlog only) |
| `sdh.landing.items`, `sdh.landing.bytes` | counter | landing | items landed and announced, and their bytes, by intake and kind |
| `sdh.landing.duplicates` | counter | landing | messages and pushes sent again and recognised as already landed, by intake |
| `sdh.landing.batch_size` | histogram | landing | messages landed in each batch, by intake |
| `sdh.intake.list_duration` | histogram (s) | landing | how long listing the source takes, by intake |
| `sdh.stage.input_up` | gauge (0/1) | split, convert, transform | whether the broker the stage takes its messages from answered this pod |
| `sdh.bytes.read` | counter | split | source bytes read, by stage |
| `sdh.split.items_held`, `sdh.split.generations_interrupted` | counter | split | items held part way because another version of the stage began them; generations of an item stopped for a newer one |
| `sdh.items.in_progress`, `sdh.item.progress_ratio` | gauge | split | files being split, and how far |
| `sdh.items.completed`, `sdh.items.failed` | counter | split | files done; failed by error code and stage |
| `sdh.records.stored`, `sdh.records.published`, `sdh.records.failed` | counter | split; `stored` also convert and transform | records committed, sent on, and kept in their original form after failing |
| `sdh.records.issues` | counter | record stages | issues raised on records stored, by stage, rule ID (`sdh.rule`, `none` when a check names none) and severity (`sdh.severity`): which checks warn most, from no record |
| `sdh.labels.applied` | counter | where labels are set | records whose security labels the configured floor added to or raised, by intake ([DS4P-TAGGING.md](../DS4P-TAGGING.md) §5.9) |
| `sdh.labels.restricted` | counter | stages and control processes | records an operator's view left out or refused because of their labels, by stage |
| `sdh.stage.failures`, `sdh.stage.failures_open`, `sdh.stage.failures_oldest_age` | counter, gauges | all | failures recorded; open now; the oldest open one's age |
| `sdh.audit.archive_lag` | gauge | every stage and control process with an audit archive | how far the audit archive is behind the journal: the oldest uncopied entry's age, or the time since the last pass that succeeded, or since the start if none has (DESIGN.md (jc)) |
| `sdh.audit.journal_lag` | gauge (s) | every stage and control process with an audit journal (not admin commands) | how long the oldest entry not yet written has waited; 0 when none waits (DESIGN.md (lw)) |
| `sdh.expiry.remaining` | gauge (s) | every process that has loaded one | the time left, below 0 once past, by `sdh.kind`: `certificate`, `trusted_ca`, `revocation_list` or `key_overlap`, and by `sdh.listener`, what uses it. It is for what the process has loaded, not the file as it is now: a renewed certificate counts once the pod restarts |
| `sdh.accounting.late_periods` | gauge | the landing node, where it closes accounting periods | the accounting periods past their deadline and not closed ([PIPELINE-ACCOUNTING.md](../PIPELINE-ACCOUNTING.md) §12) |
| `sdh.accounting.unacknowledged_periods` | gauge | the landing node, where it closes accounting periods | the periods closed with exceptions, not acknowledged, that closed longer ago than `sdh.accounting.acknowledge-within` ([PIPELINE-ACCOUNTING.md](../PIPELINE-ACCOUNTING.md) §13) |
| `sdh.stage.version_differs`, `sdh.stage.superseded_on_arrival`, `sdh.stage.reprocessed` | counter | record stages | records seen again under another version, stored after a newer one, or reprocessed |
| `sdh.commit.duration`, `sdh.publish.duration`, `sdh.stage.phase_duration` | histogram (s) | all | time per commit, per send, and per phase of an item |
| `sdh.compliance.locations` | gauge | every stage and control process with a data boundary set | its buckets, keys and other destinations outside the boundary that no crossing allows (`sdh.outcome` `outside`), or whose location isn't known (`unknown`), as last asked ([CONFIGURATION.md](CONFIGURATION.md) §1.1) |
| `sdh.compliance.boundaries` | gauge | every stage and control process, where `sdh.control.shared-schema` is set | how many different data boundaries the pipeline's running stages have between them, none counting as one: 1 when they agree, read every 5 minutes |
| `sdh.duties.runs` | counter | all | runs of a stage's duties that ended, by `sdh.duty`: `claim_sweep`, `reconcile`, `maintenance` (at landing, `maintenance` only), and by `sdh.result`: `ok`, `failed`, or `skipped` (it gave way to other work) |
| `sdh.push.requests`, `sdh.push.wait_duration` | counter, histogram | landing (HTTP push) | pushes by result, and their wait |
| `sdh.process.cpu_time`, `sdh.process.cpu_wait`, `sdh.process.gc_time` | counter (s) | all | the container's CPU, time throttled, time in GC |
| `jvm.memory.used`, `jvm.gc.live.data.size`, `jvm.threads.live` | gauge | all | heap by pool, the heap a stage really needs, threads |

### 6.1 Alerts to start with

Tune the thresholds to your feeds after a few weeks; these are starting points.

| Alert | Condition | Why |
|---|---|---|
| Source unreachable | `sdh.intake.up` = 0 for 5 min, or `sdh.intake.outage_seconds` > 600 | data isn't arriving |
| Landing stalled | `sdh.intake.last_poll_age` > 5 × the poll interval | the landing node has stopped |
| Backlog growing | `sdh.landing.oldest_waiting_age` above your latency target (minutes); for the stages after landing, their input topics' consumer lag, from the broker's own metrics | the pipeline is falling behind |
| Failures open | `sdh.stage.failures_open` > 0 for an hour, or `sdh.stage.failures_oldest_age` > 1 day | records waiting for someone to correct them (HIPAA-OPERATIONS.md, failures) |
| Audit archive behind (`SdhAuditArchiveBehind`, page) | `sdh.audit.archive_lag` > 10 minutes for 5 | the archive's store is unreachable or refusing writes; new audit entries rest on the journal alone (NIST SP 800-53 AU-5; HIPAA-OPERATIONS.md §3.4) |
| Audit journal behind (`SdhAuditJournalBehind`, page) | `sdh.audit.journal_lag` > 2 minutes for 3 | audit entries can't be written: they wait in the pod's memory, up to a limit, and then the stage stops; a pod that dies meanwhile loses them. Usually the database is down (HIPAA-OPERATIONS.md §3.1) |
| Accounting period late (`SdhAccountingPeriodLate`, warn) | `sdh.accounting.late_periods` > 0 for 15 minutes | a period is past its deadline (24 hours after it ends, by default) and not closed: documents of it still in progress, or a stage that hasn't counted it; its report names what holds it (HIPAA-OPERATIONS.md §3.5) |
| Accounting period unacknowledged (`SdhAccountingPeriodUnacknowledged`, warn) | `sdh.accounting.unacknowledged_periods` > 0 for 15 minutes | a period closed with exceptions has been neither acknowledged nor amended back to closed within `sdh.accounting.acknowledge-within` (3 days by default): review it and acknowledge it under a ticket, with a second person for an unexplained line (HIPAA-OPERATIONS.md §3.5) |
| Client revocation unavailable (`SdhClientRevocationUnavailable`, warn) | `sdh.tls.revocation_checks` with `sdh.result` `unavailable_refused` or `unavailable_allowed` in 15 minutes | client certificates checked with no current list or OCSP answer: refused (fail closed), or let in under the `revocation-soft-fail` waiver; the CA's list or responder is out of reach, or its list has lapsed (DESIGN.md (jm); CONTROL-API-DEPLOYMENT.md §3.2) |
| CRL fetches failing (`SdhCrlFetchFailing`, warn) | `sdh.tls.crl_fetches` failed and none ok for an hour | the CAs' lists can't be fetched; the last one is used until its next update, then that CA's clients are refused |
| Lockbox register unreachable (`SdhRestrictionsUnavailable`, page) | `sdh.restrictions.unavailable` rose in 10 minutes | the transform stage couldn't read or write the lockbox's register: records are held back (fail closed, LOCKBOX.md L8) and its batches fail until it can; an availability incident |
| Restriction stuck resolving (`SdhRestrictionResolvingTooLong`, warn) | `sdh.restrictions.overdue` > 0 for 15 minutes | a restriction is still resolving past two maintenance intervals: it holds back what it covers, but its passes over stored records aren't finishing |
| Consent feed file refused (`SdhConsentFeedRefused`, warn) | `sdh.consent_feed.files` other than `taken` rose in an hour | a feed file was unsigned, signed by no trusted key, too large or not a Bundle: its restrictions aren't in force (LOCKBOX.md §6.2) |
| Patients no restriction can find (`SdhPatientsUnfindable`, warn) | `sdh.records.issues` with `sdh.rule` `SDH-PATIENT` and `sdh.severity` `warning` rose in an hour | records were stored whose patient is missing or has no identifier with its system, so no person's restriction holds them back (PRIVACY-RUNBOOK.md §8; CSV-PRIVACY.md §8) |
| Failures rising | rate of `sdh.stage.failures` or `sdh.items.failed` above its usual | a source or mapping problem |
| No progress (`SdhNoProgress`, page) | a stage that stored records in the past 3 days stores none for 15 minutes, or sends nothing, while another stage of the pipeline stores | a stage is stuck |
| Pipeline stopped (`SdhPipelineStopped`, page) | `sdh.landing.items` rose in 30 minutes, and no stage stored a record or recorded a failure, for 15; it goes on firing until one does | documents arrive, by any intake, and none is processed: the shared database, the broker or every stage is down |
| Stage down (`SdhStageDown`, page) | `sdh.duties.runs` seen in the past 3 days and not in the past 10 minutes | none of the stage's own pods is sending. A control pod doesn't hide it, as it does from "telemetry missing" |
| Input unreachable (`SdhInputUnreachable`, page) | `sdh.stage.input_up` 0 at every pod of a stage for 5 minutes | the stage can't reach its broker: documents wait |
| Duties stopped (`SdhDutiesStopped`, warn) | `sdh.duties.runs` didn't rise in 30 minutes for a duty (`sdh.duty`), for 45 | the pod that recovers lost records and cleans up is stuck, or none does it: restart it (HIPAA-OPERATIONS.md §1.1; DESIGN.md (lk)) |
| Duties failing (`SdhDutiesFailing`, warn) | `sdh.duties.runs` with `sdh.result` `failed` rose in an hour and `ok` didn't, for 15 minutes | recovery or clean-up runs and fails each time: lost messages aren't found, or retention isn't carried out |
| Certificate expiring (`SdhCertificateExpiring`, warn; `SdhCertificateExpiresSoon`, page) | `sdh.expiry.remaining` of a `certificate` or `trusted_ca` below 30 days; below 7 | renew it and restart the pods. For certificates that live 90 days or less, set both lower |
| Revocation list lapsing (`SdhRevocationListLapsing`, page) | `sdh.expiry.remaining` of a `revocation_list` below 6 hours | once it lapses, that CA's clients are refused unless OCSP answers. Set it below what is left when your CA publishes the next |
| Key overlap ending (`SdhKeyOverlapEnding`, warn) | `sdh.expiry.remaining` of a `key_overlap` below a day | the old key is about to open nothing: check that `keys.previous_key_read` has stopped ([KEYS.md](KEYS.md) §5) |
| Data outside the boundary (`SdhDataOutsideBoundary`, page) | `sdh.compliance.locations` `outside` > 0 | a bucket, a key or a copy of one is outside the data boundary: the stage goes on, but its next start is refused (HIPAA-OPERATIONS.md §1.1) |
| Data location unknown (`SdhDataLocationUnknown`, warn) | `sdh.compliance.locations` `unknown` > 0 for 3 hours | the cloud provider doesn't say where a bucket, a key or its copies are |
| Data boundaries differ (`SdhDataBoundariesDiffer`, warn) | `sdh.compliance.boundaries` > 1 for an hour | the pipeline's stages have different data boundaries, or only some have one (HIPAA-OPERATIONS.md §1.1) |
| CPU throttled | rate of `sdh.process.cpu_wait` / rate of `sdh.process.cpu_time` > 0.25 | raise the CPU limit |
| Heap near full | `jvm.gc.live.data.size` / `jvm.memory.max` (heap) > 0.8 | raise the memory before it fails |
| Telemetry missing (`SdhTelemetryMissing`, warn) | a stage's `job` that sent something in the past 3 days sends nothing for 10 minutes | the export or the collector is down; audit events are waiting in the journal |

| Heartbeat (`SdhWatchdog`, heartbeat) | always firing | not a fault: when it stops arriving, Prometheus or the delivery is down (§6.5) |

**Security alerts come from the audit events, in the SIEM,** not from metrics: §6.4 has them, and HIPAA-OPERATIONS.md
§3.1 what to review daily besides.

### 6.2 Traces

**One trace follows a document from landing to gold.** Its trace ID is the item's ID without the dashes: item
`01a2c79f-542e-7038-9c56-fb5645001078` is trace `01a2c79f542e70389c56fb5645001078`. Nothing is carried on the
messages for it, so a document recovered, tried again or reprocessed joins the same trace.

| Stage | Root span, one per item | Beneath it |
|---|---|---|
| landing | `land.item`; one landed with others links to their `land.group`, a trace of its own | |
| split | `ingest.item` | `split.batch`, `storage.commit`, `publish.batch` |
| convert, transform | `convert.item`, `transform.item`: one for each batch that touches the item, never one a record | `record.process`, `storage.commit`, `publish.batch` |

Each stage's spans have a root of their own, so the trace has several and no single parent; most viewers show them on
one time line, and the gap between two stages is the wait on the queue. Root spans carry `sdh.item_id` and
`sdh.result`. In convert and transform the result is `COMPLETED`, `INCOMPLETE` (more to come, or a failure open) or
`abandoned` (the batch failed and is tried again), with how many records were made and failed. A failure has status
`ERROR` with `sdh.error_code`, or the exception's class, never a message. A commit is shared by a batch's items, so
each item's span of it shows the whole commit.

**Not in the trace:** an operator's correction, an item the reconciler or a revisit completes, and the wait inside a
batch; the audit events have the first two, by `sdh.item_id`.

**Volume:** about 15 to 25 spans a document, 5 to 8 KB before compression (about 325 bytes a span, measured
2026-12-30; the count is estimated), so 15 million documents make roughly 75 to 120 GB. To keep a share, set
`MANAGEMENT_TRACING_SAMPLING_PROBABILITY` (such as `0.05`) **to the same value at every stage**: each then keeps the same
documents. A tail-sampling processor in the collector can keep every failure instead. Traces wait in memory, and are
dropped if the collector can't keep up: they are for finding faults, not evidence.

### 6.3 The rules and dashboard shipped

`deploy/reference/prometheus-rules.yaml` holds §6.1's alerts as Prometheus rules (load it with `rule_files`, or wrap
its groups in a `PrometheusRule` for the Prometheus Operator), and `deploy/reference/grafana-dashboard.json` a
dashboard of the same metrics: flow, backlog and latency, failures, resources, the lockbox and labels, accounting and
audit, and duties, with a picker for the pipeline (`service_namespace`). Both use the names Prometheus 3's OTLP
receiver makes (§4), with `service.namespace` promoted; check them against your Prometheus, and translate them for
another back end (§5). These thresholds are the pipeline's to set: the landing poll's (5 × the poll interval), the
backlog's (the latency target), the certificates' and the revocation list's (what is left when each is renewed).
"Telemetry missing", "stage down" and "no progress" look back 3 days, so they last a weekend: Prometheus must keep at
least 3 days, and a stage stopped or removed on purpose needs a silence. One outage can fire several of them: §6.5
groups them. "Failures rising" compares the last half hour with the past week.
`deploy/reference/prometheus-rules.test.yaml` tests each alert with `promtool test rules`: when it fires and when it
stays quiet. Change a threshold there with the rule.

### 6.4 Security alerts

`deploy/reference/loki-security-rules.yaml` holds these for Loki's ruler, over the events `audit-loki.yaml` stores. For
another store, write the same conditions in its own language: the table is complete. An event's name is
`sdh.audit.` and the name below, and its fields are in [AUDIT-EVENTS.md](AUDIT-EVENTS.md) §2. Count by
`service.namespace`, the pipeline. The window is 30 minutes unless given.

| Alert | Severity | Events and condition | What to do |
|---|---|---|---|
| `SdhAuditChanged` | page | `admin.` or `control.` `audit_verify` or `accounting_verify`, `sdh.outcome` = `changed` | an incident: the journal or a signed period was altered (HIPAA-OPERATIONS.md §3.2, §3.5) |
| `SdhMessageRejected` | page | `stage.message_rejected`, `split.rejected` | an attack or a fault: `sdh.reason` says which |
| `SdhStateTampered` | page | any event with `sdh.error_code` = `CHECKPOINT_TAMPERED` | stored state was changed outside the pipeline, or its key is wrong |
| `SdhBreakGlass` | page | `admin.break_glass` | match it to its incident and the `pods/exec` audit |
| `SdhComplianceOff` | page | `compliance.off` | never right for real PHI; silence it for a test pipeline |
| `SdhNoAuditEvents` | page | no event from any pipeline for 6 hours | if documents are arriving, the export or collector has stopped; the journal has the events (HIPAA-OPERATIONS.md §3.3) |
| `SdhStartRefused` | warn | `compliance.refused`, `labels.lowering_refused` | `sdh.check` and `sdh.setting` name what failed. When the collector or the data boundary is itself refused, nothing is sent to it: `SdhStageDown` pages, and the pod's log says why |
| `SdhProcessesStopping` | warn | `connector.fatal`, `lease.lost`: 5 or more in an hour | one or two in a failover are normal |
| `SdhLabelsLowered` | warn | `labels.changed`, `sdh.outcome` = `lowered` or `removed` | match it to the privacy officer's decision |
| `SdhSignInsRefused` | warn | `control.unauthenticated`: more than 10 in 15 minutes | `sdh.reason`: someone trying, or the identity provider out of reach |
| `SdhCallsDenied` | warn | `control.*`, `sdh.decision` = `denied`: more than 5 in 15 minutes by one `sdh.operator` | ask the caller, or suspend them |
| `SdhNetworkRefused` | warn | `control.network_refused` | `client.address` is the source |
| `SdhPlaintextRestored` | warn | `admin.` or `control.` `restore`, `sdh.outcome` = `plaintext` | it must have its ticket |
| `SdhRestrictionOverridden` | warn | `restriction.overridden` | for the privacy official: some laws require a notice |
| `SdhPurgeFailed` | warn | `data.purge_failed` | the data is still there |
| `SdhKeyChangeFailed` | warn | `keys.kek_refused`, `keys.rekey_failed` | the stage keeps the key it had |

**What they don't do:**
- **An event that arrives late raises nothing.** Loki keeps an event under its own time, so one held up longer than the
  window, as by an outage of the collector, is found only by the daily review.
- **They don't replace the daily review.** Waivers, changed settings and every other `admin.*` event are for a person to
  match with a ticket. An alert on each would soon be ignored.
- **`SdhNoAuditEvents` watches all pipelines together,** and an idle night can set it off: lengthen its `for` to suit.
- **Reads by an unknown reader aren't alerted on,** as only you know your readers. Once you do, add a rule on
  `reader.record_read` whose `sdh.reader` or `sdh.purpose` isn't on your list.

### 6.5 Delivering alerts

`deploy/reference/alertmanager.yml` is a configuration to start with for Prometheus's Alertmanager. Point both
Prometheus (`alerting:`) and Loki's ruler (`alertmanager_url`) at it.

| Severity | Sent | Again while it lasts |
|---|---|---|
| `page` | after 30 seconds, to someone on call | every hour |
| `warn`, and anything without a severity of these | after a minute, to a queue read in working hours | daily |
| `heartbeat` | every 5 minutes or so, to a service outside your cluster that alarms when it **stops** | |

- **While a pipeline already has an alert open,** a new page for it goes out with the group's next message: up to 5
  minutes, not 30 seconds, and up to 10 for a warning. Shorten `group_interval` if that is too long.
- **The receivers are yours.** Each is a webhook whose address is read from a file, `page-url`, `warn-url` and
  `heartbeat-url`, from a Secret mounted at `/etc/alertmanager/secrets`. Replace them with your paging service's own
  settings.
- **The heartbeat needs its own service.** Without one, nobody learns that Prometheus or Alertmanager is down.
- **One message a pipeline,** grouped by `service_namespace`. `SdhPipelineStopped` and `SdhStageDown` hold back
  the metric alerts that follow from them. No security alert is ever held back.
- **Alerts carry no PHI,** but they do say what is failing. Use `https` addresses, and count the paging service in your
  risk assessment and data boundary.

`scripts/alert-delivery-check.py` tries both files with real programs on one machine: made-up audit events in, alerts
out at the right receiver. Run it after changing either. Then send yourself one test alert through each real receiver:

```sh
amtool --alertmanager.url=<yours> alert add DeliveryTest severity=page service_namespace=test
```

## 7. Checking it works

Once after setup, and after any change to the collector or a back end:

1. **The collector is up:** `kubectl get pods -l app=otel-collector` ready on both replicas; its health check on
   13133 answers.
2. **Metrics arrive from every pod:** in Prometheus,
   `count by (job, instance) (sdh_process_cpu_time_seconds_total)` names every stage pod and control pod, each
   once.
3. **Audit events arrive:** call `GET /api/v1/status` on a stage, and find its `sdh.audit.control.status` event in
   the audit store within a minute (`sdh.audit.admin.status` through the CLI). HIPAA-OPERATIONS.md §2.7, "Checking
   it works", continues with the counts and the outage test.
4. **A trace arrives:** land one test document; find its `sdh.item_id` in the trace store (landing and split).
5. **An alert fires:** make a test pipeline's source unreachable, and see the "Source unreachable" alert.
6. **Nothing else leaks:** search the back ends for a test document's marker text and its file name; neither may be
   found.
7. **Under the profile:** `GET /api/v1/compliance` on each stage shows no `audit-export` finding.

## 8. Without Kubernetes

On hosts (the distribution kit), run the collector on each host or one host nearby, and set
`sdh.telemetry.otlp.endpoint` to it, and `sdh.telemetry.pipeline` to the pipeline's name. Set
`OTEL_RESOURCE_ATTRIBUTES` in each stage's service unit, with the host name as `service.instance.id`. The
collector configuration of §3.2 applies unchanged, with the file storage on local disk.

## 9. Findings

- **`service.instance.id` was missing from the kits** until 2026-11-27; only the AWS PoC's patches set it, and a
  stage with more than one pod reported wrong counts. The kits' Deployments now set it (§2.2), and the sandbox,
  built from them, fills in the pipeline. A deployment from older kit READMEs needs it added.
- **The pipeline's name was filled in by hand** until 2026-11-28, as `service.namespace=<pipeline>` in the kits'
  Deployments. It now comes from the settings, `sdh.telemetry.pipeline` (§2.2), which the reference, sandbox and
  PoC settings fill in with the pipeline's other names; admin commands' audit events carry it too.
- **No dashboards or alert rules were shipped** until 2026-11-29; `deploy/reference/` now holds both (§6.3, DESIGN.md
  (gf)). `promtool check rules` (Prometheus 3.5.0) passes all nine rules (the tenth, `SdhAuditArchiveBehind`, added
  2026-12-14 with its test case, hasn't been run through `promtool` yet); neither has been loaded into a running
  Prometheus or Grafana, and no alert has been seen to fire on the sandbox.
- **Some alerts went quiet while the fault went on,** until 2026-12-30 (DESIGN.md (lw)): a stage that stayed down
  stopped being reported after an hour, a pipeline stopped as a whole raised nothing for push and queue intakes, and
  duties failing every time looked healthy. All 31 rules now have a `promtool` test (3.15.0), and the tests of the
  quiet cases fail on the rules as they were. Loaded and seen firing on the sandbox the same day (below).
- **What the new alerts don't see:** entries still unwritten when a pod is stopped (`audit.journal_not_closed`, in its
  own log; the weekly check finds the chain unclosed); certificates the stage presents as a client, to the database or
  Kafka; and any fault while Prometheus itself is down, unless the heartbeat of §6.5 has a service watching it.
- **No security rules or delivery were shipped** until 2026-12-30 (DESIGN.md (ly)). Tried with Loki 3.7.8,
  Prometheus 3.15.0 and Alertmanager 0.35.1: made-up events raised each rule and reached the right receiver, and events
  just short of each raised none. The conditions also found the sandbox's stored events, from real stages, in its own
  Loki (nine rules had some). None has gone to a real receiver.
- **Traces stopped at the split stage, and didn't join across stages,** until 2026-12-30 (DESIGN.md (lx)). Tested in
  the unit tests, and seen on the sandbox: 12 documents, four stages each.
- **A collector with a private CA's certificate couldn't be trusted** until 2026-11-29 without changing the JVM's
  trust store; `sdh.telemetry.otlp.trusted-cas` now names the CAs (§2.1, DESIGN.md (gi)). `OtlpTrustTest` checks
  the file is read and refused when bad. Tried on the sandbox 2026-12-30: metrics arrive over TLS, and a collector
  another CA signed is refused.
- **Tried on a running pipeline 2026-12-30** (OB4, DESIGN.md (lz)): 31 of the 48 rules caused by real faults and delivered
  to a test receiver, and no test patient's detail in any audit event, trace or metric. It found an archive lag that
  read 0 when no copy had ever worked, refused starts that never reached the collector, and `SdhTelemetryMissing`
  firing for the collector itself: all fixed. [OBSERVABILITY-REVIEW.md](../OBSERVABILITY-REVIEW.md) §5.4 names the 17
  rules not caused.
- **Only Prometheus's OTLP receiver and Grafana LGTM have been run.** The other back ends of §5 are untested.

### 9.1 Further work (noted 2026-12-18, not scheduled)

**Reviewed 2026-12-30:** [OBSERVABILITY-REVIEW.md](../OBSERVABILITY-REVIEW.md) sets a new order, OB1 to OB5, for the
steps below. OB4 is done: O3, O4 and O6's search. OB3 is built: O12's delivery, but for the site check's subscriber and the mailbox, and the dashboard rows
of O8 and O9. O8's alert on an unlabelled record isn't built. OB2, the traces (O1 and O2), is built, with the item's ID
in place of O2's carried context. OB1, the alerts, is built: it covers O6's failures and lag, and O11's warning before
a list lapses.

The user asked for this to be noted and sized, to choose what fits the credits of the week of 2026-12-21. Sizes
are estimates, not measured.

| Step | What | Size | Where it runs |
|---|---|---|---|
| O1 | Spans in the convert and transform stages, as split has: a root span per item (`sdh.item_id`, `sdh.result`, `sdh.error_code`) with batch, mapping and storage-commit spans beneath, no PHI in any attribute | 2–3 days | suites, harness, sandbox |
| O2 | Traces joined across stages: W3C trace context carried on `item.landed` and the stages' queue messages, so landing to gold is one trace; a batch of many items links to each item's trace (span links), not one parent | 3–4 days | suites, sandbox; AWS to see it at load |
| O3 | The shipped alert rules and dashboard loaded into a running Prometheus and Grafana on the sandbox, each alert made to fire once, `SdhAuditArchiveBehind` through `promtool` | 1–2 days | sandbox (the AWS half is INSTALL-AWS §7 step 8) |
| O4 | Export to a collector with a private CA's certificate (`trusted-cas`) | about 1 day | sandbox |
| O5 | One other back end of §5 tried (a managed one the buyers name first) | 1–2 days each | its trial |

Added 2026-12-20, when the user put observability after the security and privacy work (SOAK-TESTS.md §4,
phase 3). Each covers work that changes what operators must see. Sizes are to be made when phase 2 is done:

| Step | What | Comes from |
|---|---|---|
| O6 | The access log: writes, failures and lag as metrics; an alert when a write fails or falls behind, since PHIPA s. 10.1 needs the log whole; a check that no patient name or identifier reaches a span, metric or log line | AL1–AL6 |
| O7 | The lockbox: counts of records withheld and refused by reason, instructions added and withdrawn, an alert when the instructions can't be read (a stage must stop rather than disclose) | the lockbox. **Built 2026-12-22** (LOCKBOX.md LB7, DESIGN.md (kj)): `sdh.restrictions.reads` (by `outcome`: `restricted`, `partial`, `overridden`, `accessed`; by basis not yet), `sdh.restrictions.received` (by `outcome`, `refused` included), `sdh.restrictions.overridden` (by ground), `sdh.restrictions.unavailable`, `sdh.consent_feed.files`, the gauges `sdh.restrictions.resolving_age` and `sdh.restrictions.overdue`; the three alerts in §6.1 |
| O8 | DS4P tagging: labels applied by feed, facility and source (sender's own or enforced), and an alert when a feed marked as a specialty or Part 2 source delivers a record with no label | DS4P tagging |
| O9 | The data boundary: the `data-boundary` check's result as a gauge, each named crossing at start, an alert on a destination's location changing or a call from outside `allowed-networks`; the collector and back end are themselves destinations inside the boundary or named crossings | DATA-BOUNDARY.md B2–B5 |
| O10 | FIPS mode: the provider, whether it runs in approved mode, and its self-test result, in `health` and as a metric | BC-FIPS, if built |
| O11 | Phase 1: warnings kept, by code and set; catalog refusals by principal; the revocation lists' age and fetch failures, with an alert before a list's next update passes | the smaller gaps |
| O12 | Alerts delivered, not just firing: a receiver for each shipped rule in the reference Alertmanager configuration, the scheduled site check's alarm given a subscriber, and the crawl-error mailbox | open since 2026-12-07 |
| O13 | What the soak reads (SOAK-TESTS.md §3): per-pod memory and restarts, Postgres size, dead tuples and WAL, Kafka disk, bucket bytes and commit timings as metrics or recording rules, and a dashboard for a run of days | the local soak |

O1 and O3 are the cheapest return: O1 closes the stages with no spans, O3 shows the alerts buyers are given
actually fire. O2 is what makes a document's path one trace, and is the largest.

## Sources

| Statement | Source |
|---|---|
| Endpoint, paths, headers, timeout, interval, JVM metrics | `connector-runtime` `CommonSettings.Telemetry`, `.Otlp`; `telemetry/TelemetryConfiguration`, `JvmMetricsExport`; DESIGN.md §12.1, §12.2 |
| Only audit events exported as logs; the allow-lists | `AuditOnlyLogRecordExporter`, `AllowListSpanExporter`; DESIGN.md §12 |
| `audit-export` under the profile | `ComplianceRules` (`OTLP_ENDPOINT`); CONFIGURATION.md |
| Service names | each stage's `application.yml` (`spring.application.name`) |
| Metric names and types | `connector-core` `telemetry/Telemetry`, `ProcessMetrics`; `FailureStore`; `landing-connector` `LandingConfiguration` |
| `service.instance.id` and the interleaved counters | `deploy/aws/k8s/pipeline/*-patch.yaml`; PERFORMANCE.md §10 |
| Prometheus's OTLP receiver, promoted attributes | `deploy/aws/k8s/infra/telemetry.yaml` |
| The collector, LGTM | `deploy/sandbox/infra/telemetry.yaml`; DESIGN.md §12.2 `FullStackIT` |
| The audit store and its rules | HIPAA-OPERATIONS.md §2.7, §3.1 |
