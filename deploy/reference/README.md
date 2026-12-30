# Reference settings: one pipeline, HIPAA profile on

A starting point for a deployment that holds PHI (HIPAA.md §8.1 item 13). Each stage runs under
`sdh.compliance.profile: hipaa` with **nothing waived**, and every transport is secured:

| Transport | Here | Tried by |
|---|---|---|
| Kafka | `SASL_SSL`: TLS, the broker's CA in `/run/secrets/kafka-ca.crt`, a SCRAM-SHA-512 login per stage from the environment variable `SDH_KAFKA_JAAS` (`RAW({{env:SDH_KAFKA_JAAS}})` in each URI, so the login never sits in a file) | connector-broker `KafkaSecurityIT` |
| Postgres | `sslmode=verify-full`, the server's CA in `/run/secrets/postgres-ca.crt`; the pipeline's own database | file-connector `PostgresTlsIT`, `PipelineIsolationIT` |
| Keys | AWS KMS for every KEK and signing key | file-connector `AwsKmsIT` |
| Object store | S3 through the pod's role, with a bucket policy refusing plaintext requests (AWS-POC.md §4). Versioning on for every bucket: each stage asks, and refuses to start without it, so its role needs `s3:GetBucketVersioning` (DEPLOYMENT.md, "Object store versions") | file-connector `PipelineIsolationIT` (a bucket set per pipeline); `StoreVersioningTest` |
| Audit export | OTLP to the operator's collector inside the cluster; onward with TLS | HIPAA-OPERATIONS.md §2.7 |
| Audit archive | each stage copies its journal to `${AUDIT_BUCKET}` (S3, Object Lock, counsel's period) through its own role, which may write and read but not delete (`values.env` `AUDIT_BUCKET`; the hipaa profile's `audit-archive` and `audit-archive-lock`) | control-harness `audit` scenario (Testcontainers, sandbox); `AuditArchiveTest`, `ArchiveLockGuardTest` |

`ReferenceConfigurationTest` (connector-runtime) runs each file through the profile as the node does at startup,
with its image's JVM options, and expects nothing refused or waived. It doesn't start the stages. The AWS PoC's
harness pipeline is deployed from these files (`deploy/aws/k8s/harness/apply.sh`, AWS-POC.md §8.2), with the
changes it names, but has not been run yet (HIPAA.md §11.4, A1). Since DESIGN.md revision (fk) the PoC's own
performance pipelines follow them too (the hipaa profile, Kafka over SASL_SSL, Postgres through PgBouncer with
`verify-full`), which the same test checks.

> **Warning: losing a key loses the data, for good.** Everything the pipeline stores, every version and every
> backup, is encrypted under KEKs in your KMS, and neither the product nor the vendor keeps a copy. A KEK
> deleted, locked out by its key policy, or gone with its KMS (a closed cloud account, a lost Vault) leaves
> everything under it unreadable. Before you delete or disable a key, or move or close a store, a database, a
> KMS or a cloud account, read [docs/HIPAA-OPERATIONS.md](../../docs/HIPAA-OPERATIONS.md) §7.3.

## Files

- `landing-application.yml`, `splitter-application.yml`, `convert-application.yml`, `transform-application.yml`:
  each stage's `application.yml`, for its ConfigMap. Each follows its AWS PoC counterpart in
  `deploy/aws/k8s/pipeline/` with the PoC's tuning left out. Add tuning back from there, or from
  PERFORMANCE.md, as load needs.
- `postgres.sql`: the pipeline's database, its catalog role, which owns the Iceberg catalog's tables and the
  pipeline's shared control schema (`control_<pipeline>`: the sealing keys and debug cases every stage's control
  API keeps), and a login role per stage that owns a schema of its own and reaches nothing of the others' but the
  next stage's item list (docs/security/IDENTITY.md §2.3).
  Only the pipeline's stages may connect. It includes `postgres-layout.sql`, so keep the two together.
- `postgres-stage-roles.sql`: changes a database laid out before 2026-11-28, every stage acting as the catalog
  role, to that (docs/security/UPGRADES.md §3.6).
- `postgres-relayout.sql`: lays a database already a role per stage out again as `postgres-layout.sql` has it now,
  making what a release adds, such as the shared control schema (docs/security/UPGRADES.md §3.8).
- `kafka-acls.sh`: each stage's rights on the broker (DEPLOYMENT.md, "Broker rights"), and each approved gold
  reader's (`GOLD_READERS`), for the broker team to apply.
- `network-policies.yaml`: the pipeline namespace's network policies, default-deny and then only what a stage needs
  (security/NETWORK.md §4).
- `prometheus-rules.yaml`: the alerts of security/OBSERVABILITY.md §6.1 as Prometheus rules, and
  `grafana-dashboard.json`, a dashboard of the same metrics with a pipeline picker, both for a Prometheus that takes
  the stages' OTLP metrics directly (OBSERVABILITY.md §4, §6.3). The thresholds marked "set to yours" depend on the
  pipeline's settings. `prometheus-rules.test.yaml` tests each alert on made-up series
  (`promtool test rules deploy/reference/prometheus-rules.test.yaml`); run it again after changing a rule.
- `loki-security-rules.yaml`: the security alerts of security/OBSERVABILITY.md §6.4, on the audit events, for Loki's
  ruler; for another store, that section's table has the conditions.
- `alertmanager.yml`: delivery to start with, for Prometheus's Alertmanager: pages, warnings and a heartbeat, each to
  a receiver of yours (OBSERVABILITY.md §6.5). `scripts/alert-delivery-check.py` tries both files with real programs.

- `k8s/`: the pipeline on Kubernetes, below.
- `collector/`: the operator's collector for the audit events, metrics and traces, and its audit store, below.
- `pgbouncer/pgbouncer.yaml`: PgBouncer in front of the pipeline's Postgres, for when the stages' pools outgrow
  `max_connections` (DEPLOYMENT.md, "Postgres under load"): transaction pooling, a pool per stage role, TLS both
  ways, two replicas and its network policy. From the AWS PoC's; not yet run in this form.
- `perimeter/`: the way in for a push intake and the egress allow-list, below.

## Third-party images

The vendor distributes four images: `landing-connector`, `split-stage`, `convert-stage` and `transform-stage`
(and `wstl-set-kit` for those who make WSTL sets). Each carries its third-party notices in `/app/legal/`: our
LICENSE and NOTICE, `THIRD-PARTY.txt` with every bundled component, its licenses and its own notices, the license
texts, the SBOM, and `os-packages.txt` with every operating system package and its copyright file (DESIGN.md
§14.2). Every image build checks them (`scripts/check-image-legal.sh`).

The pipeline also runs images the vendor doesn't distribute. The buyer pulls them from their publishers, or copies
them by digest into its own registry (INSTALL-AWS.md §3.4), and uses them under the publishers' licenses. Each
holds its operating system packages under their own licenses, listed in the image. The versions are those tried
(INSTALL-AWS.md §0.3).

| Image | Version | What it is for | License of the software | License of the image's build files |
|---|---|---|---|---|
| `otel/opentelemetry-collector-contrib` | 0.162.0 | the collector (`collector/`) | Apache-2.0 | Apache-2.0 |
| `edoburu/pgbouncer` | v1.26.1-p0 | PgBouncer, when used (`pgbouncer/`) | ISC (PgBouncer) | MIT |
| `ghcr.io/kedacore/keda`, `keda-metrics-apiserver`, `keda-admission-webhooks` | 2.21.0 | scaling the stages (`k8s/`) | Apache-2.0 | Apache-2.0 |
| `quay.io/jetstack/cert-manager-*` (four) | any release in support | certificates, when used | Apache-2.0 | Apache-2.0 |
| `postgres` | 18.4 | `psql` for `postgres.sql`, where Postgres is a managed service | PostgreSQL License | MIT |
| `apache/kafka` | 4.2.2 | the topic and ACL scripts, where Kafka is a managed service | Apache-2.0 | Apache-2.0 |
| `prom/prometheus` | v3.5.0 | the install test only (INSTALL-AWS.md §7) | Apache-2.0 | Apache-2.0 |
| `curlimages/curl` | any | the install test only (INSTALL-AWS.md §1.4) | curl (MIT-style) | MIT |

Where Postgres and Kafka are not managed services, the buyer's own installations take the place of the last two
rows' uses.

The sandbox (SANDBOX.md) runs more, for development only: `hashicorp/vault` and `grafana/otel-lgtm` among them.
Neither is part of a buyer's deployment, and neither is open source as a whole: Vault is under the Business Source
License 1.1, and `grafana/otel-lgtm` bundles Grafana, Loki and Tempo under the AGPL-3.0. Review their terms before
using either anywhere else.

## Accounting

Every stage's settings here count each period's documents into the pipeline's shared control schema
(`sdh.control.shared-schema`, `sdh.accounting.*`); the landing node closes and signs each period with the accounting
key (`alias/sdh-${PIPELINE}-accounting`, in `aws/terraform/keys/` on AWS), kept in the audit archive's locked store, whose retention
must be at least six years. `control-application.yml` maps `accounting.acknowledge` to `sdh-accounting-reviewers` and
`accounting.deliver` to `sdh-fhir-loader`; `prometheus-rules.yaml` holds the accounting alerts. What the buyer, its
producers and its loader must provide, and the people's duties: docs/HIPAA-OPERATIONS.md §1.1 and §3.5,
docs/ACCOUNTING-RUNBOOK.md, and for AWS docs/security/INSTALL-AWS.md §5.5.

## Deploying

`k8s/` deploys one pipeline into its own namespace, `sdh-${PIPELINE}`, from these settings and the Deployments in
each stage's README, with what those leave to you:

| File | What it holds |
|---|---|
| `namespace.yaml` | the namespace, enforcing the restricted Pod Security Standard, labelled for the platform's services to let in |
| `service-accounts.yaml` | a service account a stage, each to be associated with that stage's own cloud role (Pod Identity, IRSA), no API token |
| `landing.yaml` | the landing node: an active pod and a standby, `Recreate`, never on one node, a PodDisruptionBudget |
| `splitter.yaml`, `convert.yaml`, `transform.yaml` | each scaled stage: rolling updates behind the drain check, spread over nodes and zones, a PodDisruptionBudget, the replicas left to KEDA; the transform stage's WSTL set pinned |
| `keda.yaml` | KEDA's ScaledObjects on each stage's input lag, never below one pod, and its login (`kafka-acls.sh` gives it `keda-${PIPELINE}`, which may only describe) |
| `control.yaml` | the four control API Deployments, their Services and PodDisruptionBudgets (CONTROL-API-DEPLOYMENT.md §1) |
| `control-application.yml` | the control APIs' own settings: TLS, the identity provider, the permissions' groups (replace the example groups) |
| `kustomization.yaml` | the settings, the control settings and the WSTL set as ConfigMaps named for their content, so a change is a rollout; the network policies a bucket intake doesn't need left out |
| `values.env` | the values to fill in, with an example pipeline, `claims` |
| `render.sh` | fills them in, into a new folder to apply; refuses a value left unfilled |
| `secrets.sh` | makes the Secrets from the key ceremony's folder: each stage's keys and environment, each control API's certificate, KEDA's login |

The pods are as the READMEs give them, with the CPU each stage used under load on the AWS PoC, 90 seconds to hand
back their work when stopped, and none of the PoC's node pools or Spot tolerations. A scaled stage's duties pod (a
pod that does only the stage's reconciler and maintenance, on a node that isn't reclaimed: STAGES.md §8) isn't
here: with Spot or other reclaimed nodes, add one per stage as `deploy/aws/k8s/pipeline/duties-patch.yaml` does.

Before you start, the platform has KEDA and the pipeline's database, topics, users, buckets and keys
(DEPLOYMENT.md; ENVIRONMENT-SETUP.md §1 to §4), and you have the transform stage's WSTL set and its digest, or the
`.wstlset` bundle its makers handed over, which `wstl-set verify --signers <reviewers' keys>` has passed. Then:

1. **Fill in the values:** copy `values.env`, set every value, and keep the copy with the change record. It holds
   no secret.
2. **Render:** `k8s/render.sh claims.env out/claims`. It fills in the manifests and the stages' settings, copies the
   set, and builds the result with `kubectl kustomize`, refusing anything left unfilled. Nothing is applied yet.
   With `WSTL_SIGNERS` (the reviewers' public keys) beside `WSTL_BUNDLE`, the set's signature and the keys go in
   with it, and the transform stage and its control API check the signature at every start, refusing a set none
   of them signed; without it, the set is pinned by its digest only, and `render.sh` says so.
3. **The namespace:** `kubectl apply -f out/claims/namespace.yaml`.
4. **The Secrets:** `k8s/secrets.sh claims /secure/claims`, from the folder the key ceremony left (KEYS.md §2),
   each file readable by its owner only. The script names what the folder must hold, and refuses a missing file
   or an environment file that sets more or less than the stage reads.
5. **Associate the service accounts** with the stages' cloud roles (`service-accounts.yaml` says how on EKS).
6. **Apply:** `kubectl apply -k out/claims`. The landing node shows one of its two pods ready, the other a
   standby; each scaled stage one pod until there is work; each control API two.
7. **Record the baseline** (ENVIRONMENT-SETUP.md §5 step 5): the values file and the rendered folder go in the
   deployers' repository.

To change a setting, change it here or in the values, render into a new folder and apply that: the stage's
ConfigMap gets a new name, and its pods roll. `ReferenceManifestsTest` (connector-runtime) checks the manifests
against the settings: every value is in `values.env`, each stage's Secrets hold exactly the files and variables its
settings read, every pod has its stage's service account, a spread and a budget, KEDA reads the topic and group
each stage reads, and the network policies select the pods. With `kubectl` and `envsubst` it renders the example
and builds it. The manifests haven't been applied to a cluster as a whole yet: the AWS install guide (KNOWN-GAPS.md
§8) will be the first to run them.

## Filling them in

`${...}` in capitals are the deployment's own: the pipeline's name, the broker and database hosts, the buckets, the
region, the key fingerprints, and how long each stage keeps its rows (`LANDING_RETENTION`, `SPLIT_RETENTION`,
`CONVERT_RETENTION`, `TRANSFORM_RETENTION`) with the longest anyone may set (`RETENTION_MAXIMUM`), from the
customer's records policy, as `2190d` or `30d` (docs/security/RETENTION.md §2.1). Fill them in, or leave them and
set each as an environment variable: Spring resolves them at startup. The hipaa profile requires the longest, and
the transform stage's WSTL set pinned (`SDH_TRANSFORM_WSTLDIGEST` on its Deployment). The secrets come from each
stage's Kubernetes Secret, never from these files:

- `SDH_LEASE_JDBC_PASSWORD`: the stage's database password.
- `SDH_KAFKA_JAAS`: the stage's Kafka login, for example
  `org.apache.kafka.common.security.scram.ScramLoginModule required username="splitter-claims" password="...";`.

## Another cloud, or none

Change the lines the AWS PoC's own notes name, and nothing in the security settings:

- **Keys:** `wrap-provider` and `sign-provider` to `gcp-kms`, `azure-keyvault` or `vault-transit`, with that
  provider's key references and settings (each stage's README, "Keys").
- **Object store:** `io-impl` and its client settings, for GCS, ADLS or an S3-compatible store over `https://`.
- **Broker:** another broker's URI with its TLS options. The profile names what it requires of each
  (DESIGN.md §7.6).

## Isolation

One pipeline per customer, hybrid-entity component or Part 2 program: its own database, buckets, KEKs and signing
keys, broker identities and topics, and namespace. HIPAA-OPERATIONS.md §2.8 describes the layout. These files are
that layout for one pipeline, named by `${PIPELINE}`.

## The collector

`collector/` is the collector HIPAA-OPERATIONS.md §2.7 asks the operator to run: it takes the stages' OTLP and
carries the audit events to a store the pipeline's staff can't change, keeping every one. Pick the file for your
store and run it with the shared one:

| File | What it holds |
|---|---|
| `collector-base.yaml` | the OTLP/HTTP receiver, `memory_limiter` and `batch`, the audit queue's `file_storage` on the volume, and metrics to Prometheus and traces to Tempo (security/OBSERVABILITY.md §3.2) |
| `audit-cloudwatch.yaml`, `audit-googlecloud.yaml`, `audit-azuremonitor.yaml`, `audit-splunk.yaml`, `audit-elasticsearch.yaml`, `audit-loki.yaml`, `audit-otlp.yaml`, `audit-syslog.yaml` | the logs pipeline and its exporter for one store: queued on the volume, retried without a limit, TLS checked against your CA; each file's header names its identity, rights and the environment variables it reads |
| `collector.yaml` | Service `otel-collector` (4318) in the platform namespace, two replicas on different nodes as a StatefulSet with a volume each for the queue, a PodDisruptionBudget, hardened as the stages are, and its network policy (in from the pipeline namespaces, out to the store, Prometheus, Tempo and DNS) |
| `iam-cloudwatch.json` | the CloudWatch role's only rights: `logs:CreateLogStream` and `logs:PutLogEvents` on the audit log group |

```sh
kubectl -n <platform namespace> create configmap otel-collector \
  --from-file=collector-base.yaml --from-file=audit.yaml=audit-<store>.yaml
kubectl -n <platform namespace> create secret generic otel-collector-audit --from-literal=...   # its variables
kubectl -n <platform namespace> create configmap otel-collector-ca --from-file=ca.crt=<your CA>
PLATFORM_NAMESPACE=... AUDIT_STORE_CIDR=... MONITORING_NAMESPACE=... envsubst < collector.yaml | kubectl apply -f -
```

Every file passes `otelcol-contrib validate` (contrib 0.162.0, the image `collector.yaml` names). The StatefulSet
with `audit-otlp.yaml` was run on the sandbox into Loki, through an outage of the store and a restart of both
replicas, with nothing lost (HIPAA-OPERATIONS.md §2.7); the other stores' files have not been run against the
store. After setup, run the checks in HIPAA-OPERATIONS.md §2.7, "Checking it works". Don't rename the audit
exporter while events are queued: its queue is kept under its name.

## The perimeter

`perimeter/` holds what sits around a pipeline's namespace (security/NETWORK.md §1 to §3):

| File | What it holds |
|---|---|
| `egress-allowlist.yaml` | every destination a pipeline reaches, with the stages that reach it, the port, the protocol and how it is let through (in the cluster, a private endpoint or the egress firewall): the list to give the customer's firewall team |
| `push-gateway.yaml` | for an mTLS push intake: a Gateway API v1 TLS passthrough listener and TLSRoute, so the producer's TLS ends at the landing node, which checks its certificate; any controller with TLS passthrough serves it |
| `push-envoyproxy-aws.yaml` | that gateway's GatewayClass for Envoy Gateway on EKS: an internet-facing NLB (TCP passthrough) open to the producers' ranges only |
| `push-alb-oauth2-aws.yaml` | for an OAuth2 push intake on EKS: an ALB that ends TLS, applies the WAF and re-encrypts to the landing node |

A WAF can't sit in front of an mTLS intake: it can't attach to an NLB, and it can't read a connection it passes
through. That intake relies on the producers' ranges at the NLB and the landing node's own checks and limits. On
AWS, `terraform/platform/` makes the rest: `push_waf = true` with `producer_cidrs` makes the WAF (`push-waf.tf`:
the producers' ranges, `POST` to the intake's path only, a rate limit per address, AWS's known-bad-inputs and
IP-reputation rules, logs with the `authorization` header redacted); `egress_ocsp_hosts` and `egress_sources` let
the egress firewall pass OCSP and the polled sources that aren't HTTPS (SFTP, SMB), which its TLS-name list can't.

The gateway's passthrough was run on the sandbox (security/SANDBOX.md, "The control gateway"); the AWS files pass
`terraform validate` and parse as YAML, and have not been run on AWS.

