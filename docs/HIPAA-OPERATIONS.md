# HIPAA operations: what the customer's staff do, with which tools

Status: **Draft for review** · Date: 2026-11-20 · Companion to [HIPAA.md](HIPAA.md), which maps each rule to the
product. This document is the customer's side: the roles, the procedures, and the product's commands and settings
each procedure uses. **It is not legal advice;** the customer's privacy and compliance counsel adapt it to their
own policies.

> **Warning: losing a key loses the data, for good.** Everything the pipeline stores, every version and every
> backup, is encrypted under KEKs in your KMS, and neither the product nor the vendor keeps a copy. A KEK
> deleted, locked out by its key policy, or gone with its KMS (a closed cloud account, a lost Vault) leaves
> everything under it unreadable. Before you delete or disable a key, or move or close a store, a database, a
> KMS or a cloud account, read §7.3, "Keeping the keys, and moving a pipeline".

"The operator" is the customer, or the agent running the product for it (HIPAA.md §1). Commands are the admin
commands every stage ships (DESIGN.md §11.4), run as
`java @/app/jvm.options @/app/container.options @/app/admin.args <command> --operator <name> ...` through
`kubectl exec`, or from the distribution kit's `bin/` on a host. A command shares the stage's container: where too
little memory is left for it, it refuses and does nothing, as it could stop the stage. Use the control API then, or a
pod of its own from the stage's Deployment, with the same image, service account and settings. A command that reads
many records is best run there in any case.

## 1. Roles

The product assumes these roles exist. One person may hold several; the security official decides who holds which,
in writing (§ 164.308(a)(2), (a)(3)).

| Role | Does | Product access it needs |
|---|---|---|
| **Security official** | Owns the risk analysis, the policies, the compliance waivers, and this document's procedures. Approves break-glass access. | Reads the audit export; no PHI keys. |
| **Privacy official** | Handles requests for access, amendment and an accounting; leads breach risk assessment and notices. | The results of a patient lookup, decrypted by a person it names; no admin access itself. |
| **Platform administrator** | Runs Kubernetes, cloud IAM, Postgres, the broker and the KMS. Grants and revokes the roles below. | Cluster admin. **Never** KEK decrypt on bronze, silver or gold (the AWS PoC denies even the deployer). |
| **Pipeline operator** | Runs the admin commands: status, failures, restore, the patient lookup, the audit commands. | `kubectl exec` into the admin pod, under a named identity; holds an operator key pair (§2.3). |
| **Key custodian** | Holds the KMS keys: rotation, grants, destruction at end of contract. Two people, so no one can destroy alone. | KMS key administration, not use. |
| **Security analyst** | Reviews audit events in the SIEM, runs `audit-verify`, raises incidents. | The SIEM; `audit-verify` and `audit-export` (read-only). |
| **Data consumer owner** | Owns each application that reads gold with `connector-queue-reader`; sets its reader name and purpose. | The `gold-reader` grant for that application only. |
| **Operations lead** | Reviews the pipeline's accounting each working day, works or hands on each exception, and signs off periods closed with exceptions ([ACCOUNTING-RUNBOOK.md](ACCOUNTING-RUNBOOK.md)). | `pipeline.view`, `accounting.acknowledge` (`sdh-accounting-reviewers`, with the privacy official or a delegate: at least two people). |
| **FHIR loader team** | Runs the job that loads gold into the buyer's FHIR server, and, if receipts are used, reports each record's outcome (§3.5). | The loader's service identity only: `accounting.deliver`, and the `gold-reader` grant. |
| **Producer contact** | Agrees with each producer what it declares (§3.5) and how it resends what failed ([UPSTREAM-CORRECTIONS.md](UPSTREAM-CORRECTIONS.md)); asks what was sent when a batch isn't as declared. | None in the pipeline; an operator makes the producer's report. |

**Reasons and tickets.** Every action through the control API or the CLI takes a reason, and some a ticket. Both
are kept in plain in the control tables and the audit journal, so that reviewers can read them without a key
(docs/security/DATA-FLOWS.md §3). The API takes only letters, digits, spaces and a few marks, so a document's text
can't be pasted in, but nothing stops a name or a record number being typed. **Never put PHI in a reason or a
ticket:** refer to the item by its ID and to the request by the ticket system's reference.

### 1.1 The recurring duties

What each role does on a schedule, with where each is described. Record each in the operations log or a ticket:
the records are the evidence an auditor asks for (§ 164.316(b)).

| When | Duty | Who | Where |
|---|---|---|---|
| Each working day | Review the SIEM's audit alerts and events | Security analyst | §3.1 |
| Each working day | Review the accounting: alerts, the periods, each exception, sign-offs | Operations lead | ACCOUNTING-RUNBOOK.md §2 to §5 |
| Each day | A base backup of the database (or the managed service's own) | Platform administrator | §7 |
| As alerted | `SdhAuditArchiveBehind` (the audit archive behind), `SdhAccountingPeriodLate`, `SdhAccountingPeriodUnacknowledged`, `SdhClientRevocationUnavailable` and `SdhCrlFetchFailing` (clients' revocation can't be checked, so they are refused, or let in under the `revocation-soft-fail` waiver) | Whoever the security official names for each | §3, §3.5, ACCOUNTING-RUNBOOK.md §2, CONTROL-API-DEPLOYMENT.md §3.2 |
| As alerted | `SdhDataOutsideBoundary`: a bucket, a key or a copy of one is outside the data boundary, most often a replication rule or key replica just added. Find it in the stage's audit log (`compliance.location_changed`), then have whoever added it take it away, or name it as a crossing if the privacy officer allows it ([CONFIGURATION.md](security/CONFIGURATION.md) §1.1). Data already copied there has left the boundary: tell the privacy officer. Until it is settled the stage runs, but a pod that restarts, or is added, doesn't start | Operator, with the privacy officer | OBSERVABILITY.md §6.1 |
| As alerted | `SdhDataBoundariesDiffer`: a pipeline's running stages have had different data boundaries, or only some have had one, for an hour. Compare them with `GET /locations` at any stage, and give each the boundary the privacy officer agreed ([CONFIGURATION.md](security/CONFIGURATION.md) §1.1) | Operator | OBSERVABILITY.md §6.1 |
| As alerted | `SdhDutiesStopped`: a stage's recovery (`claim_sweep`, `reconcile`) or clean-up (`maintenance`) has not finished a run in over an hour. No data is lost, but records whose messages were lost wait, and retention and purges aren't carried out. Find the pod with `stage.duties_taken` last in its logs, take a thread dump (`kill -3` in a debug container) for the vendor, and restart it | Operator | OBSERVABILITY.md §6.1 |
| Each week | `audit-verify --archive` on every stage | Security analyst | §3.2 |
| Each week | Review the week's closed periods, sign-offs and any unexplained line, as a possible breach | Privacy official | ACCOUNTING-RUNBOOK.md §6 |
| Each working day | The consent feed's files and any restriction still resolving | Consent desk | PRIVACY-RUNBOOK.md §4 |
| Each week | Review each lockbox override that was in force, and `restriction.accessed` | Privacy official | PRIVACY-RUNBOOK.md §6.4 |
| As alerted | `SdhStageDown`, `SdhPipelineStopped`, `SdhInputUnreachable`, `SdhNoProgress`: documents wait. Check, in this order, the database, the broker, then the stage's pods (`kubectl get pods`, and the last log lines of one that restarts). Nothing is lost while they are down; confirm afterwards in the accounting that each document was settled | Operator | OBSERVABILITY.md §6.1 |
| As alerted | `SdhAuditJournalBehind`: audit entries can't be written. Check the database first: is it up, is its disk full, can the stage's role write (`audit.journal_write_failed` in the pod's log names the error). **Don't restart the pod before that is fixed:** the entries waiting in it would be lost. If a pod did stop meanwhile, tell the security official, and run the journal check (§3.2) | Platform administrator, with the security official | §3.1 |
| As alerted | `SdhDutiesFailing`: every run of a stage's recovery or clean-up fails. The log of the pod with `stage.duties_taken` last names the error, most often the object store or the database refusing it. Retention isn't carried out until it is fixed | Operator | OBSERVABILITY.md §6.1 |
| As alerted | `SdhCertificateExpiring`, `SdhCertificateExpiresSoon`, `SdhRevocationListLapsing`, `SdhKeyOverlapEnding`: renew the certificate and restart the pods; publish or fetch a newer list; finish the key's replacement | Whoever the certificate register names; the key custodians | ENVIRONMENT-SETUP.md §2, CONTROL-API-DEPLOYMENT.md §3.2, KEYS.md §5 |
| As alerted | `SdhRestrictionsUnavailable`, `SdhRestrictionResolvingTooLong`, `SdhConsentFeedRefused`, `SdhPatientsUnfindable` | Operator, consent desk | PRIVACY-RUNBOOK.md §8 |
| Each week | Failures waiting for a producer's resend (`waiting --days 14`), and each producer's failure report, with `--warnings` where the producer has agreed to hear of data left out of mapped records | Operator, producer contact | UPSTREAM-CORRECTIONS.md §7 |
| Each week | Capacity: the pipeline's queues, stores and database against their limits | Platform administrator | §7 |
| Each quarter | The accounting drill, at a stage in turn | Operator, watched by the operations lead | ACCOUNTING-RUNBOOK.md §7 |
| Each quarter | The location report (`GET /locations`) read again, completed with what the product can't see, and filed | Platform administrator, reviewed by the security official | security/DATA-BOUNDARY-GUIDE.md §6 |
| Each year, and when a law, a contract or a crossing changes | Review the data boundary and each crossing | Privacy official | security/DATA-BOUNDARY-GUIDE.md §10 |
| Each year | A restore test, and the contingency plan rehearsed | Platform administrator, security official | §7 |
| After each upgrade | The upgrade's steps; a restore test if it changes a table or the registries; the accounting drill at every stage if it changes the accounting | Platform administrator, operator | security/UPGRADES.md, §7, ACCOUNTING-RUNBOOK.md §7 |

## 2. Configuration before real PHI

Every setting below, with its safe value, is also in one table per area in
[security/CONFIGURATION.md](security/CONFIGURATION.md).

### 2.1 The compliance profile

Every stage starts under `sdh.compliance.profile: hipaa` unless told otherwise (DESIGN §7.6). It refuses to start on
a plaintext endpoint, unverified Postgres, a broker without TLS, local keys, no audit export, the durable audit
journal turned off, storage without authentication, or a JVM that may dump memory.

- **Do:** leave the profile on. The sandbox and AWS PoC manifests set `none` because they hold synthetic data; a
  customer's manifests must not copy that line.
- **Waivers:** an addressable choice that leaves a check failing is recorded as
  `sdh.compliance.waive.<check>: <one-line reason>`. Each waiver is audited at every start
  (`compliance.waived`), which is the documentation § 164.306(d)(3) asks for. The security official approves each
  one and files it with the risk analysis.
- **Ontario custodians (PHIPA s. 10.1, enacted, awaiting proclamation):** the profile does not yet give the access
  log s. 10.1 asks for unless the access log is turned on (HIPAA.md §8.6, ACCESS-LOG.md). Set
  `sdh.compliance.jurisdictions: ontario-phipa` (EU buyers: `eu-ehds`) on the split and transform stages, with the
  subject register's KEK, the accountable role, the other stages' journals and, for CSV, the patient's columns:
  its checks (security/CONFIGURATION.md §1) refuse a stage that can't keep the log. Review it quarterly (§3.6).
  Without it, answer a request for one patient with `patients` and `audit-find`, which can't reach records gold
  no longer holds, or records that failed before transform: say so in your privacy impact assessment.

### 2.2 The audit journal and export

Each stage writes every audit event to three places:

1. **The durable journal** (DESIGN §12.3), in the stage's own Postgres schema: tables `sdh_audit_chain`,
   `sdh_audit_event` and `sdh_audit_seal`. Each process writes a hash chain of its own; the pods seal its head with
   the stage's signing key every minute and when they stop. No event is ever dropped: if Postgres is unreachable the
   events queue, and when the queue is full the stage waits rather than loses one. Settings, under
   `sdh.telemetry.journal`: `enabled` (true; the profile refuses `false`), `capacity` (50000 events), `batch-size`
   (500), `seal-interval` (1m), `linger` (0s: how long a batch waits for more events before it is written;
   PERFORMANCE.md §13 measured 100ms taking the journal's extra Postgres CPU away, at up to 100 ms more before an
   event is durable).
2. **The audit archive** (DESIGN §12.3, revision (jc); §3.4): every entry of the journal, with its hash and seal,
   copied each minute to an object store the buyer chooses and locks, so no one who can write the database can
   change or delete an entry unseen. The profile refuses to start a stage without one (check `audit-archive`), or
   in a store that doesn't say it locks what is written (check `audit-archive-lock`).
3. **The OTLP export** to the operator's collector, for the SIEM (DESIGN §12.1), and from there to a separate
   store (§2.7). It is best effort; the journal is the record of truth, and `audit-export` fills any gap (§3.2).
   It is what the analyst reviews daily and alerts on (§3.1); the archive is what proves the record whole.

The events hold no PHI: IDs, codes, counts and positions only (HIPAA.md §4.1). The journal needs no PHI key to read.

### 2.3 Operator key pairs

Commands that write PHI out (`restore`, `patients`, `failures export`) seal it to the public key of the person who
asked for it; only that person's private key reads it.

- Each pipeline operator, and each person the privacy official names to read lookups, makes an EC P-256 key pair on
  a managed workstation, with the private key encrypted, for example
  `openssl ecparam -name prime256v1 -genkey | openssl pkcs8 -topk8 -v2 aes-256-cbc -out operator-private.pem`, then
  `openssl ec -in operator-private.pem -pubout -out operator-public.pem`.
- The security official records each public key's fingerprint against its holder. Every command that seals output
  audits the fingerprint (`sdh.recipient_key`), so the audit names whose key could read it.
- Private keys never go onto the cluster. Decrypting is done on the workstation, with a JOSE tool such as
  `step crypto jwe decrypt --key operator-private.pem`.

### 2.4 Human identity

People act through the control API, which authenticates each caller with the customer's identity provider (SSO,
with MFA required there) and grants by permission: [security/IDENTITY.md](security/IDENTITY.md) has the identities,
the permissions, the role mapping, access reviews and leavers. The CLI is the emergency path, and its `--operator`
name (or `$SDH_OPERATOR`) is self-asserted (HIPAA.md §8.1 item 3). For the CLI:

- Grant `kubectl exec` on admin pods only through SSO-backed Kubernetes RBAC with MFA, to named people.
- Turn on the Kubernetes API server's audit log for `pods/exec`, and send it to the SIEM. That log, not
  `--operator`, is the proof of who ran a command. The analyst checks the two agree (§3.1).
- Session timeouts on the console, `kubectl` credentials and SSO are the automatic logoff (§ 164.312(a)(2)(iii)).
- Under the `hipaa` profile the CLI runs only the commands that view a stage's state. Every other command in this
  document, run through the CLI, needs `--break-glass "<reason>"` as well (an incident or ticket reference is a
  good reason), and is audited as `admin.break_glass` for review ([security/IDENTITY.md](security/IDENTITY.md)
  §3.2). Use the control API wherever it can be reached.

### 2.5 Applications that read gold

Every application that reads records with `connector-queue-reader` audits each record it opens (DESIGN §10.2):

```java
QueueReader.builder()
        .auditAs("claims-service")        // a service account, never a person
        .purpose("HPAYMT")                // HL7 purpose of use: TREAT, HPAYMT, HOPERAT, PUBHLTH, ...
        .audit(new TelemetryReadAudit())  // or leave out: the sdh.audit log
        .restrictions(register, "sdh_transform")  // the lockbox; or .unrestricted()
        .identifier("urn:ietf:rfc:3986", "urn:example:reader:claims")
        ...
```

- **Every reader says whether the lockbox applies** (LOCKBOX.md §6.4, built 2026-12-22), or it doesn't build:
  `restrictions(...)`, as a login holding the pipeline's `restrictions_reader_<p>` role, with its purpose, or
  `unrestricted()` for a pipeline where no one's restriction or consent is kept. With the register, a record a
  person's restriction covers for the reader comes without what it covers, or not at all; a record its source blocked
  (`NOAUTH`, `NODSCLCD`, `NODSCLCDS`) goes only where a consent opens it, and to no unrestricted reader. The
  options for each kind of source, and every reader setting, are in
  [security/PRIVACY-OPTIONS.md](security/PRIVACY-OPTIONS.md).

- **`unrestricted()` is refused where a register is kept** (DESIGN.md (kv)): the transform stage marks gold's table,
  and the reader's first read fails with `restrictions-register`. Build it with `restrictions(...)`.
  `operatorView()` is for the product's own tools: refuse it in a review of any other application.
- **Approve an application, not only its role.** The library runs inside it, so its right to the FHIR KEK would let it
  read without the library, and no storage policy can tell. Review its code for direct reads before the grant, and
  compare the store's data events for its role with its `reader.record_read` events (HIPAA.md §4.3).
- **A reader is checked against the pipeline as it is built** (LOCKBOX.md §6.8, built 2026-12-22): the transform
  stage records its jurisdictions, what its `sdh.labels` declare Part 2, and whether counsel's answer is recorded
  (`sdh.stage.part2-counsel`), and the reader refuses to build if it doesn't fit: under both `ontario-phipa` and
  `eu-ehds` without `notice(...)` (`restrictions-notice`, since their notices differ); closing Part 2 records
  (`part2(true)`) before counsel's answer is recorded, or with `part2Sources(...)` other than those `sdh.labels`
  declare (`restrictions-part2`). Build it again after the transform stage's labels or jurisdictions change. With the
  register out of reach it doesn't build at all (fail closed).
- **A locked person's record read** by a reader a restriction in force over it doesn't name, for its purpose or as an
  exception the person made, is told first (`ReadAudit.RecordRead.ACCESSED`; `restriction.accessed` through
  `TelemetryReadAudit`), naming the restriction, never the patient, so the privacy official sees it (IPC Decision
  102); so is each read under an override.
- The data consumer owner chooses the reader name and the purpose, and registers both with the privacy official.
- A reader for anything other than treatment, payment or operations (public health, research, law enforcement) must
  say so in its purpose, because those reads may need an accounting (§4.3).
- Each read is audited with what the reader got (`outcome`: `read`, `partial`, `restricted`, `overridden`) and the
  restrictions that held any back, never the patient. `TelemetryReadAudit` also counts the lockbox's reads
  (`sdh.restrictions.reads`).
- **Alerts** (OBSERVABILITY.md §6.1): `SdhRestrictionsUnavailable` (page; the register can't be reached, so records
  are held back: an availability incident), `SdhRestrictionResolvingTooLong` (a restriction's passes aren't
  finishing), `SdhConsentFeedRefused` (a feed file's restrictions aren't in force), `SdhPatientsUnfindable` (records
  stored that no person's restriction can find).
- By default each read goes to the application's `sdh.audit` log; with `TelemetryReadAudit` it goes through the
  application's own OpenTelemetry SDK and, if it installs one, a `JdbcAuditJournal`. Either way the application's
  owner sends it to the SIEM and keeps it.

### 2.6 Transport and storage settings

See DEPLOYMENT.md for each transport. Start from `deploy/reference/`: each stage's settings with the profile on
and nothing waived, Kafka over `SASL_SSL` and Postgres with `verify-full`, as the product's tests run them. The
profile checks the settings; the platform administrator also confirms:

- Kafka with TLS and SASL, and ACLs giving each stage only its topics;
- Postgres with `sslmode=verify-full`;
- KMS keys, never a local keystore, with rotation on;
- object store versioning on bronze at least, and the buckets refusing plaintext requests;
- CloudTrail (or the provider's equivalent) data events on the buckets and KMS keys, to the SIEM.

#### Securing the broker

ACLs bind only the principals they name. A listener whose principal is a super user, such as a plaintext listener
when `User:ANONYMOUS` is in `super.users`, lets anyone who reaches it read and write every pipeline's topics, and
change the ACLs. The product's broker tests run a broker that takes clients over `SASL_SSL` only (HIPAA.md §8.1,
item 7). Before real PHI:
- **No plaintext listener** for clients. Remove it, rather than relying on the network to keep clients from it.
- **The controller and broker-to-broker listeners over TLS** too, each with a principal of its own: a client
  certificate (`SSL` with `ssl.client.auth=required`) or SCRAM.
- **`super.users` names only those principals,** and a named administrator kept for break-glass, never
  `User:ANONYMOUS` or a stage's principal. Set `allow.everyone.if.no.acl.found=false`.
- **Each stage's principal has only the rights `deploy/reference/kafka-acls.sh` grants,** one per stage and
  pipeline, with passwords or keys from the secret store.
- **Only the pipeline's namespaces reach the broker** (a network policy, or security groups), and the admin
  tools are run by the broker team only.
- **ACL and user changes are audited:** the broker's authorizer log (`kafka.authorizer.logger`) to the SIEM, and
  reviewed with the daily checks (§3.1).
- **On a managed broker** (AWS MSK, Confluent Cloud): unauthenticated access off, client authentication (IAM,
  SCRAM or mTLS) with TLS only, and the provider's own ACLs or policies.

A plaintext listener bound to the broker's loopback (`127.0.0.1`), as the AWS PoC keeps for its controller and
admin tools (AWS-POC.md §8.2), is reached only by whoever can run commands on the broker's host or pod: treat that
access as broker administration, and give those listeners TLS and principals of their own in production.

If a plaintext listener must stay for a while, as on a shared broker being moved over, give its principal no
rights on any pipeline's topics (no super user), keep it on a network no stage's namespace shares, and record it as
a risk in the risk analysis until it is removed.

### 2.7 A separate store for audit events

The journal (§2.2) is durable, but it sits in the same Postgres as the pipeline's own state. NIST SP 800-66r2
asks where audit information resides (HIPAA.md §3.1), and a whole deleted chain shows only against a copy
held elsewhere (§3.2). Since revision (jc) the product keeps that copy itself, in the locked audit archive (§3.4).
A SIEM is still recommended, and this section is how to wire one: the archive proves the record whole after the
fact, but it raises no alert, correlates nothing with the platform's own logs, and isn't where an analyst
searches. The product's part of the SIEM path ends at the OTLP export: the profile refuses to start a stage with no
`sdh.telemetry.otlp.endpoint` (check `audit-export`). From there on, the **operator's collector** carries the
events to a store the pipeline's own staff can't change. Any OTLP/HTTP receiver will do. The examples below use
the OpenTelemetry Collector (the contrib build, or a provider's distribution of it such as ADOT on AWS).

**What arrives.** Audit events come as OTLP log records, each with `event.name = sdh.audit.<event>` (for
example `sdh.audit.item.landed`, `sdh.audit.reader.record_read`, `sdh.audit.admin.restore`). They carry only
allow-listed attributes, and their body is the event name (DESIGN §12). Traces and metrics come on the same
endpoint. None of it holds PHI, so the profile allows plain HTTP from a stage to a collector inside the cluster.
The collector's onward link to the store must use TLS.

#### Collector settings for every store

1. **A logs pipeline that keeps everything.** `otlp` receiver → `memory_limiter` and `batch` → the store's
   exporter. Never use `nop` there. Never put a sampling or `filter` processor on the logs pipeline, because one
   that drops `sdh.audit.*` records is an audit gap.
2. **Ride out an outage of the store.** On the exporter, give `sending_queue` a `storage: file_storage` extension
   on a persistent volume, so a queue survives a collector restart. Set `retry_on_failure.max_elapsed_time: 0`,
   which means retry without a limit. Size the volume for the longest outage you plan to ride out; at the PoC's
   rates, audit events are a few hundred bytes each. Past that point, `audit-export` fills the gap (§3.3).
3. **More than one collector.** Run two replicas behind the Service, on different nodes. A stage's export is
   best effort: what was in flight when a collector stopped is still in the journal, and the comparison in §3.2
   finds it.
4. **Network.** A NetworkPolicy lets the pipeline namespaces reach the collector on 4318. The collector's egress
   goes only to the store's endpoint (and to DNS).
5. **A collector outside the cluster.** Use `https://` in `sdh.telemetry.otlp.endpoint`, and put a token in
   `sdh.telemetry.otlp.headers` (for example `Authorization`), taken from a Secret. The collector's receiver
   requires the token (the `bearertokenauth` or `basicauth` extension).
6. **At the store:**
   - Retention set to counsel's period (§3.3).
   - Immutability where the store offers it: a retention lock, or object lock.
   - Encryption with the customer's key.
   - Read access for security analysts. Delete rights for nobody who runs the pipeline: the platform
     administrator and the pipeline operators can't remove what records their own actions.
7. **The same store for the platform's own logs:** the Kubernetes API server audit log (§2.4) and the cloud
   provider's audit trail (§2.6). The analyst needs all three side by side.

#### By provider

| Store | Collector exporter | Identity and rights | Network | Retention, key, lock |
|---|---|---|---|---|
| **AWS CloudWatch Logs** | `awscloudwatchlogs` (`log_group_name`, `log_stream_name`) | An IAM role for the collector's service account (IRSA or EKS Pod Identity), limited to `logs:CreateLogStream` and `logs:PutLogEvents` on the group's ARN (`arn:aws:logs:<region>:<account>:log-group:<group>:*`). Create the group in advance, so the role needs no `logs:CreateLogGroup`. | In private subnets, an interface VPC endpoint `com.amazonaws.<region>.logs`; egress on 443 | The group's retention in days; a KMS key whose policy lets `logs.<region>.amazonaws.com` use it; no `logs:DeleteLogGroup` or `logs:PutRetentionPolicy` for pipeline roles. For a locked archive, add a subscription to Firehose and then to an S3 bucket with Object Lock. |
| **Google Cloud Logging** | `googlecloud` | Workload Identity: the collector's Kubernetes service account acts as a Google service account with `roles/logging.logWriter` | Private Google Access on the nodes' subnet | A log bucket of its own, with a sink routing these logs to it; the bucket's retention; a locked bucket; CMEK |
| **Azure Monitor** | `azuremonitor`, to Application Insights on a workspace-based Log Analytics workspace | The connection string, held in a Kubernetes Secret. Use Microsoft Entra authentication instead, where the exporter version supports it. | Azure Monitor Private Link Scope (AMPLS) | The workspace table's retention, and its archive; a customer-managed key through a dedicated cluster |
| **Splunk** | `splunk_hec` | A HEC token in a Secret, for an index of its own | TLS to HEC, with the customer's CA | The index's retention; frozen buckets archived |
| **Elastic** | `elasticsearch`, or `otlp_http` to Elastic's OTLP intake | An API key in a Secret, allowed to write one data stream | TLS, with the customer's CA | An ILM policy; snapshots to a locked repository |
| **Grafana Loki** (as the sandbox does) | `otlp_http` (formerly `otlphttp`) to Loki's OTLP endpoint | A tenant ID and token through `headers` | TLS | Loki's retention; object storage with a lock |
| **Any other SIEM** | `otlp_http` if it accepts OTLP; otherwise `syslog` (RFC 5424 over TLS) | Whatever the SIEM issues, in a Secret | TLS | The SIEM's own |

**Without Kubernetes** (the distribution kit on hosts), run the collector on each host, or on one host nearby,
and point `sdh.telemetry.otlp.endpoint` at it. The settings above apply unchanged, with a file-storage directory
on local disk.

The whole collector, with its metrics and traces pipelines, the stages' resource attributes, and what to watch,
is [security/OBSERVABILITY.md](security/OBSERVABILITY.md). The exporters and their options belong to the
collector, not to the product. Check them against the documentation for the collector version you deploy.

**Ready-made configurations** are in `deploy/reference/collector/` (its README): `collector-base.yaml`, shared,
and one `audit-<store>.yaml` per row above, run together (`--config` twice), with a hardened StatefulSet
(`collector.yaml`) and the CloudWatch role's policy (`iam-cloudwatch.json`). Each passes the collector's
`validate` (contrib 0.162.0). On the sandbox (2026-11-30) the StatefulSet with the OTLP file delivered an audit
event to Loki, and one sent while the store was unreachable was retried, kept through a restart of both
collectors, and delivered when the store came back. **Only that path has been run**; the other stores' files
are validated, not tried against the store.

**Never rename the audit exporter or its `file_storage` extension while events are queued.** The queue is kept
under the exporter's name: renamed, the collector starts a new, empty queue and leaves what was queued unsent on
the volume (seen on the sandbox, 2026-11-30). Let the queue empty first (the exporter's
`otelcol_exporter_queue_size` at 0), or name it back to send what is left; `audit-export` fills any gap (§3.2).

#### Checking it works

Run once after setup, and again after each collector or store change:

1. Run a read-only command on each stage (`status`). Within a minute, find its `sdh.audit.admin.status` event in
   the store.
2. For one day, count each chain's events in the store, and compare with `audit-export --from <day> --to
   <next day>` (§3.2). They should match.
3. Block the collector's egress to the store for ten minutes, then restore it. The events from the outage arrive
   late, with none missing (the comparison of step 2 again). Record the result with the risk analysis.

**Where our own deployments stand.** The sandbox sends audit events to its in-cluster Loki
(`deploy/sandbox/infra/telemetry.yaml`), which shows the path but is not a separate store. The AWS PoC's collector
still exports logs to `nop` (`deploy/aws/k8s/infra/telemetry.yaml`), so its audit events are only in the journal.
Fixing that is the CloudWatch row above, which needs the new IAM role (HIPAA.md §8.5).

### 2.8 Isolating pipelines

Run a pipeline of its own for each covered entity an agent serves, each component of a hybrid entity
(§ 164.105), a clearinghouse function (§ 164.308(a)(4)(ii)(A)), and Part 2 records (HIPAA.md §4.5;
[security/CLEARINGHOUSE-PART2.md](security/CLEARINGHOUSE-PART2.md), D10, a draft). Give each
pipeline its own:

| Resource | Its own | Shared server, kept apart by |
|---|---|---|
| Database | `sdh_<pipeline>`: the Iceberg JDBC catalog, the leases, the registries, the audit journal | Only the pipeline's stage roles have `CONNECT` (`deploy/reference/postgres.sql`), each owning a schema of its own and reaching nothing of the others' but the next stage's item list (security/IDENTITY.md §2.3). Not schemas alone: a JDBC catalog keeps every namespace in the same tables, so any stage of any pipeline in one database could change another's catalog entries. A REST catalog with grants per principal (Polaris) is the other way. |
| Buckets | bronze, silver and gold for the pipeline | Each stage's role may use only the buckets it needs (SANDBOX.md, "Medallion layers"), and only its own pipeline's |
| Keys | the KEKs (landed items, records, gold) and each stage's signing key | KMS key policies, or Vault policies, naming each stage's identity (scripts/sandbox.sh shows the Vault form) |
| Broker | the topics `<pipeline>.*`, and an identity per stage | ACLs per stage (`deploy/reference/kafka-acls.sh`; DEPLOYMENT.md, "Broker rights") |
| Kubernetes | a namespace, with its quota and default-deny network policies | RBAC: the platform administrator grants `exec` per namespace (§2.4) |

Then:
- **Ending a contract** destroys the pipeline's KEKs, which erases its data cryptographically (§8).
- **A reader of gold** is given that pipeline's consumer key only (§2.5).
- **Checked by the product's tests:**
  - `PipelineIsolationIT` lays out two pipelines this way on one Postgres, one object store and one Vault. Each
    pipeline's split stage reaches its own data and is refused the other's database, buckets and keys. A data key
    wrapped under the other's KEK can't be opened with its own.
  - `KafkaSecurityIT` does the same for topics and consumer groups.
- **Checked by the platform administrator,** after setting up each new pipeline: as one of its stages,
  try to read another pipeline's bucket and connect to its database, and record the refusals with the risk
  analysis.

### 2.9 PHI in memory while it is processed

**What is there.** Every stage holds the PHI it is working on in plain text in its process memory: a document
being landed, split or converted, and the records of a batch waiting to be written. A stage gathers records into
batches before it writes them. That changes how many records are in memory at once,
and for how long, by about a second, not whether PHI is there: no program can parse, map or check a document it
cannot read. The same memory holds keys: each data key once unwrapped by the KMS, the stage's inbox private key
(which opens the messages addressed to it), its record-ID key, its pod signing key (DESIGN.md §7, §10.1), and its
short-lived cloud credentials from the workload identity. So **whoever can read a stage's memory can read what it
is processing, the data under the data keys it holds, and the messages sent to it; and, until those credentials
expire, do whatever the stage's own role may**: read its buckets and ask the KMS to unwrap their data keys. The
KEKs themselves never leave the KMS, so a copy of memory taken away is no key to the stored data once the
credentials have expired, and every KMS call made with them is in CloudTrail. This is why each stage's role is
kept to its own buckets and keys (§2.8).

HIPAA asks for encryption of PHI at rest and in transit, not in memory. Memory is covered by the access controls
on the host, the process and the people who can reach them (§ 164.312(a)(1), § 164.310), and by the risk analysis
(§ 164.308(a)(1)(ii)(A)), which should name it.

**What the product does,** as shipped and in `deploy/reference/`:

- Nothing in memory is written to disk: no heap dumps, core dumps or `hs_err` files; an out-of-memory process
  exits and is restarted clean; JVM attach is off, so no tool can join the process (DESIGN.md §7.5, §14.1).
- A read-only root filesystem; the one writable directory, `/tmp`, holds only what is already encrypted.
- Non-root, no capabilities, no privilege escalation, no shell in the image.
- No PHI in logs, metrics, traces or audit events: no document values, object keys or exception messages.
- A batch is acknowledged only once it is stored, so a process killed with records in memory loses none: they
  are delivered again.
- The byte buffers the code holds plaintext in (a decrypted item, a batch being encrypted, an unwrapped data key)
  are overwritten once used. Java gives no such promise for every copy (the garbage collector moves objects, and
  parsed text lives in strings that can't be cleared), so this shortens the window, no more.

**What the customer does to reduce it further.** In rough order of value for effort:

| Action | What it closes |
|---|---|
| **No swap on the nodes,** or encrypted swap; no hibernation, no memory snapshots of the VMs (Kubernetes nodes run without swap by default; keep it so, and never turn on node swap). Why, and how to check: [security/HARDENING.md](security/HARDENING.md) §3, "Memory must not reach a disk" | Plaintext PHI paged out of memory onto a disk, outside the product's encryption and beyond the reach of a cryptographic erase |
| **No kernel crash dumps** on the nodes (`kdump` off, or dumps to an encrypted, access-controlled volume), and no node-level memory capture tools | The whole node's memory written to disk on a kernel crash |
| **Encrypted node volumes** (EBS encryption, or the provider's equivalent) | Anything that reaches a node's disk all the same |
| **Restricted Pod Security Standard** enforced on the pipeline namespaces | A privileged or `hostPID` pod on the same node reading another process's memory |
| **`exec`, `attach`, `debug` (ephemeral containers) and `port-forward` on the pipeline namespaces granted to named staff only,** audited through the API server's audit log (§2.4) | The realistic way in: a person with cluster rights joining a running stage |
| **No interactive access to the nodes:** no SSH, Systems Manager sessions only for named staff, audited | Root on a node can read every process on it |
| **Dedicated nodes for the pipeline** (taints and node selectors, or a node group of its own), shared with no other workload | A compromise of another tenant's pod reaching the same kernel |
| **Patched nodes and images,** to a CIS benchmark (§11) | Kernel and runtime flaws that let a container read across processes |
| **Network policies and private endpoints** (§11) | An attacker reaching a stage at all |
| **Key and bucket policies that accept a stage's identity only from the pipeline's network** (on AWS, `aws:SourceVpce` or `aws:SourceVpc` conditions on the KMS key and bucket policies), and SIEM alerts on KMS use from anywhere else | Credentials copied out of memory and used from outside |
| **Short-lived pods:** routine node rotation, which Spot and the autoscaler already give | How long one process's keys and buffers stay readable |
| **Confidential computing,** where the threat model includes the cloud provider's staff or a compromised hypervisor: AMD SEV-SNP or Intel TDX instances (on AWS, SEV-SNP on supported instance types; on Azure and GCP, confidential VMs and node pools), with remote attestation checked before the node joins | The hypervisor and host reading the VM's memory: memory is encrypted by the CPU with a key the host never sees. Not tested with the product; it runs unchanged on such nodes, at a cost in price and some speed. |

AWS Nitro Enclaves are not a fit as they stand: an enclave has no network or disk, so a stage would have to be
rebuilt around a narrow channel to its host. Not offered.

**The limit.** A process can only work on what it can read, so while a document is being processed it is in plain
text in that process's memory, and anything with the process's own rights can read it. No setting removes that:

- **The process itself.** A flaw that lets an attacker run code in a stage (remote code execution in the stage, or
  in a library it uses) reads that stage's memory and keys, on any hardware. Defences here are preventing and
  detecting it: patching, scanning, the signed-message checks that refuse what a stage did not expect, network
  policies, and the audit trail. Confidential computing does not help: the attacker is inside the protected VM.
- **Whoever runs the code.** The operator's own administrators, with node root or `exec`, can read it; the
  controls on them are policy, least privilege, MFA and audit (§1, §2.4), not technology that stops them.
- **Whoever holds the hardware.** Without confidential computing, the cloud provider's hypervisor can; that
  trust is placed in its BAA and its attestations. With it, the trust moves to the CPU vendor and its firmware,
  which has had flaws of its own (side channels, firmware bugs); it is reduced, not removed.
- **Processing without reading** (homomorphic encryption, secure multi-party computation) is not practical for
  parsing and mapping clinical documents at this volume, and is not on the product's roadmap.

So the exposure can be made small, short and watched, but not zero. Record it in the risk analysis as: PHI and
the stages' working keys are in plain text in the stages' memory while processed; mitigated by the controls above;
residual risk accepted, owned by the security official.

### Registry retention

The stages' registries are kept for ever unless the customer sets `sdh.stage.retention.after`
(DEPLOYMENT.md "Registry retention"), which deletes the convert and transform stages' rows of items finished
longer ago, never an item with an open failure, never stored data, the landing ledger, failures or the audit
journal. The registry holds no PHI. Before setting it, record the choice and its reason with the customer's
records-management policy: after pruning, a message replayed by hand would be processed again, and registry
queries say nothing of pruned items. Each run is audited, `stage.registry_pruned`, with a count.

## 3. Audit controls and activity review (§ 164.312(b), § 164.308(a)(1)(ii)(D))

### 3.1 Daily: the SIEM

What each event and field means is in the audit event catalogue,
[security/AUDIT-EVENTS.md](security/AUDIT-EVENTS.md); its rows marked **Review** are the ones below, and others
worth an alert. The most urgent have ready-made alerts ([security/OBSERVABILITY.md](security/OBSERVABILITY.md) §6.4);
the review still covers them, as an event that reaches the store late raises none. The security analyst reviews, at least:

- `connector.fatal`, `lease.lost`, `lease.fenced_table`, `stage.message_rejected`: possible attack or fault;
- `compliance.waived`, `compliance.off` and `compliance.refused`;
- every `admin.*` event, matched to the Kubernetes exec audit by time and pod;
- `admin.restore` with `sdh.outcome=plaintext` (§5): each must have its ticket;
- `admin.patients` runs: each must match a request on the privacy official's log;
- `reader.record_read` from an unregistered reader, or with an unexpected purpose;
- `audit.journal_waiting`, `audit.journal_write_failed`, `audit.journal_not_closed` in the stage logs: the journal
  falling behind. `SdhAuditJournalBehind` pages for the first two; the third, a pod that stopped with entries unwritten,
  is in that pod's log only.

Each review is recorded (who, when, what was found): § 164.316(b)(1)(ii).

### 3.2 Weekly: verify the journal

On each stage's admin:

```
audit-verify --from <last week's date> --archive
```

It checks each chain written in the span from its start: every entry's hash and number, each chain's head, and
every seal against the stage's signing key. With `--archive` it also checks each chain against its copy in the
audit archive (§3.4), and looks there for chains the journal no longer has.

- **Exit 0, "no changes found":** record the result.
- **`CHANGED`** (`GAP`, `BROKEN`, `HEAD_MISSING`, `HEAD_MISMATCH`, `SEAL_INVALID`, `SEAL_MISMATCH`, `SEAL_ORPHAN`;
  exit 1): someone with write access to Postgres changed or deleted audit entries. Treat it as a security incident
  (§6).
- **`CHANGED` against the archive** (exit 1, also an incident):
  - `ARCHIVE_MISMATCH`: an entry differs from its copy. The copy, locked, is the one to trust.
  - `ARCHIVE_AHEAD`: the archive holds entries past the journal's last: the journal's end was deleted.
  - `CHAIN_DELETED`: a whole chain is in the archive and not in the journal, and no prune removed it. Its
    source and pod are shown, from the archive.
  - `ARCHIVE_MISSING`: the journal notes entries as copied that the archive doesn't hold: copies removed from the
    store (only possible if its lock was off or bypassed), or the journal's note changed.
- **Warnings:** `UNSEALED_TAIL` (entries after the last seal: a pod killed between seals, or an admin run) and
  `UNCLOSED` (a process that stopped without closing its chain, such as a node lost). Expected after a crash; check
  each against the platform's record of pod terminations. `UNARCHIVED_TAIL`: entries older than `--stale`
  minutes (10) not yet copied: the archive's store is unreachable or refusing writes. Look for
  `audit.archive_failed` in the stages' logs and fix it the same day; until then those entries rest on the journal
  alone. Where the store refused, the line gives its HTTP status and error code (`service_status=403
  service_code=AccessDenied`: the stage's role or the bucket policy lacks the write).

Without `--archive` it can't show a whole chain deleted; with it, the archive shows that. The SIEM's copy can be
compared the same way, as a second check or where the archive's lock was waived: each of its events carries
`sdh.chain_id` and `sdh.audit_seq` ([security/AUDIT-EVENTS.md](security/AUDIT-EVENTS.md) §1). A chain the SIEM
has that `audit-verify` doesn't list was deleted; a gap in a chain's `sdh.audit_seq` at the SIEM is an event the
export lost, which the journal and the archive hold. Admin runs' chains are not sealed (the admin has no stage signing key), so they rest on the
hash chain and the archive's copy, written by the stage's pods, not by the admin.

### 3.3 Export and retention

`audit-export --from <date> --to <date>` prints the journal's events as JSON lines, with each entry's hash, for the
SIEM or a one-off copy. HIPAA sets no period for audit logs (HIPAA.md §3.1); counsel sets one, and it is the audit
archive's lock period (§3.4). The journal in Postgres need only hold what operators verify and search often, such
as the last 90 days:

```
audit-verify --from 2025-10-01 --to 2026-01-01 --archive   # whole, and wholly copied
audit-prune --before 2026-01-01
```

`audit-prune` removes whole chains last written before the time, so what is left still verifies. It refuses a time
less than 10 minutes ago, and, with an archive set, any chain it would remove that isn't wholly copied yet; it
notes the prune in the archive first, so `audit-verify --archive` doesn't take its chains for deleted ones. The
archive keeps them for its own period.

Pruning needs a second person. Through the control API, an audit admin asks (`POST /audit/prune`, with `before`
and a `reason`), and the answer is an operation awaiting approval. Another audit admin approves it
(`POST /operations/{id}/approve`, with a `reason`), and the control pod then runs it. The requester can't approve
their own request. A request not approved within 24 hours expires. Under the `hipaa` profile the CLI refuses
`audit-prune`, because it can't prove two people. If the control API can't be reached and a prune can't wait, the
security official may waive `cli-four-eyes` for that run (`--sdh.compliance.waive.cli-four-eyes="<reason>"`).
The waiver is audited.

### 3.4 The audit archive: what it guarantees, and the buyer's part

Since revision (jc) every stage copies its audit journal to an **audit archive**: an object store the buyer
chooses from those the pipeline supports for its tables, in a bucket or container the store keeps locked. It is
the record an auditor can rely on when the database's own copy can't be: no one who runs the pipeline or its
database can change or remove an entry once it is copied, and anything they change or remove in the journal
shows against it (§3.2).

**What it guarantees.**

- Every entry of every chain, with its hash and the stage's seal, is copied within about a minute of being written
  (`sdh.telemetry.journal.archive.interval`, 60 s), by the stage's running pods, sharing the work. Operator
  commands' chains are copied by the pods too.
- The copies are never overwritten or deleted by the pipeline. It writes new objects only, and its roles in the
  reference install have no delete right on the bucket. The store's lock is what makes that hold against
  everyone else, including the platform administrator.
- Nothing in it is PHI: IDs, codes, counts, positions and times, as in the journal (HIPAA.md §4.1).
- It can be read without the pipeline: gzipped JSON lines, one object for each run of a chain
  (`<location>/<schema>/<day>/<chain>/<from>-<to>.jsonl.gz`), a header line then one line an entry with its
  hash and seal. The hashes and seals check with the published algorithm (DESIGN §12.3) and the stage's public
  signing key.

**What it doesn't guarantee.** An entry is in the archive about a minute after it is written, so the last minute
before an attacker deletes rows rests on the journal alone (and on the SIEM, if its export got there first). If
the store refuses writes, entries wait in the journal, and `UNARCHIVED_TAIL` and `audit.archive_failed` say so:
they are not lost, but not yet protected. And the lock is only as strong as the store's: in a mode that an
administrator can bypass (S3 GOVERNANCE), or a policy left unlocked, the copies are as safe as that
administrator.

#### Setting it up

Settings, under `sdh.telemetry.journal.archive` on every stage of a pipeline (all may share one location; each
stage writes under its own schema): `location` (such as `s3://<bucket>/<pipeline>`), `properties` (the store's
file IO settings, as for the stage's catalog: `io-impl`, region, endpoint, credentials), `interval` (60s) and
`segment-entries` (20000).

| Store | Lock | The stage's rights | The profile's check |
|---|---|---|---|
| **AWS S3** | Object Lock on the bucket with a default retention, **COMPLIANCE** mode, counsel's period (the reference Terraform's `audit` bucket, `audit_archive_retention_days`, six years) | `s3:ListBucket`, `s3:GetBucketLocation`, `s3:GetBucketObjectLockConfiguration` on the bucket; `s3:GetObject`, `s3:PutObject` on its objects; no `s3:DeleteObject` | asks the bucket; passes with a default retention in either mode |
| **S3-compatible** (SeaweedFS) | the store's Object Lock, if it offers one with a default retention | as on S3 | asks the bucket as on S3. A store that can't answer is refused: lock it another way and waive `audit-archive-lock`, naming how |
| **Google Cloud Storage** | a retention policy on the bucket, **locked** (Bucket Lock) | `storage.objects.create`, `storage.objects.get`, `storage.objects.list`, `storage.buckets.get` | asks the bucket; passes only if its policy is locked |
| **Azure Data Lake Storage** | a time-based retention immutability policy on the container, **locked** | Storage Blob Data Contributor on the container, without delete (a custom role) | can't ask: waive `audit-archive-lock`, naming the container's locked policy, after checking it yourself |

Put the archive in a different account, project or subscription from the pipeline where you can, administered by
the security official's staff, so that the pipeline's administrators hold no right over it at all.

#### Operating it

- **Alerting** (NIST SP 800-53 AU-5): the gauge `sdh.audit.archive_lag` says how far the archive is behind, and the
  reference rule `SdhAuditArchiveBehind` pages when it passes ten minutes for five
  (`deploy/reference/prometheus-rules.yaml`). Name who it pages. `audit.archive_failed` in the stages' logs says
  why (it repeats each minute while the store is refusing writes).
- **Weekly:** `audit-verify --archive` (§3.2). Record the result.
- **Retention:** the lock's period is counsel's period for audit records. It can be lengthened, never shortened,
  in COMPLIANCE mode or once a policy is locked. Expire copies after it with the store's lifecycle rules.
- **Pruning** the journal in Postgres (§3.3) needs the archive to be current; it is what keeps the database
  small.
- **Keep every public signing key** a stage has used, current and retired (KEYS.md §5), for as long as the
  archive's period. Without them, the copies' seals can't be checked.

#### Moving it to another store

Moving a pipeline to another cloud or store (§7.3), or the archive alone:

1. Make and lock the new location first, and give the stages' roles their rights there.
2. Run `audit-verify --archive` against the old location, and record it.
3. Change `sdh.telemetry.journal.archive.location` on every stage at once, and roll them. The archiver starts the
   new location from each chain's next uncopied entry; what was copied before stays in the old location only.
4. **Keep the old location locked to the end of its period.** It is part of the record. Note in the register
   which spans each location holds. Copying the old objects to the new store is allowed (they are self-checking),
   but the old copies stay until their period ends.
5. From then on, `audit-verify --archive` checks against the new location: spans before the move are checked
   against the old one, by running it with the old location set (a one-off admin run).

#### Retiring the pipeline

At the end of a contract (§8), the audit archive outlives the pipeline:

- It isn't erased with the stage, and its bucket isn't deleted with the others: the lock forbids it until the
  period ends, and the record must last that long.
- Before the KEKs and signing keys are destroyed (§8 step 4), export every stage's public signing keys, current
  and retired, and keep them with the archive. The private keys can go; the public halves are what check the
  seals.
- Agree in the contract who holds the archive afterwards (usually the covered entity), and hand over read access
  and the location register. Run `audit-verify --archive` one last time and keep the result with the erasure
  certificates.

#### The SIEM, after this change

Wire a SIEM consumer anyway (§2.7): the archive is the evidence, the SIEM is the watch. What changes:

- The SIEM is no longer the only copy outside the database, so a gap at the SIEM (a lost OTLP batch) is no longer
  an audit gap: the journal and the archive hold the event.
- A SIEM is still where `compliance.*`, `admin.*`, `stage.message_rejected` and the other review events of §3.1
  raise alerts the same day, and where they are read next to the Kubernetes and cloud audit logs.
- The SIEM's retention can be shorter than counsel's period if the archive keeps it, where counsel agrees.

### 3.5 Pipeline accounting: every document accounted for (§ 164.312(c)(1))

Pipeline accounting shows, for a span of landing time called a period, that every document that arrived is
accounted for at every stage: passed on, refused, failed (open, declined or superseded) or still in progress, with
nothing lost and nothing made without evidence ([PIPELINE-ACCOUNTING.md](PIPELINE-ACCOUNTING.md) §2). It reads
counts, the product's own item IDs and digests of them, and never a record, so it needs no PHI permission.

**What is built so far, and what isn't.** Every 15 minutes each stage counts its own point of the period under
way and of each period that ended within the last 24 hours, and keeps the count. Anyone with `pipeline.view` reads
the periods counted and each period's report, balanced from those counts, so a report is the same whoever asks.
Once nothing of a period is in progress anywhere, the landing node **closes** it: it signs the period's report with
the pipeline's accounting key and keeps it, unchangeable, in the audit archive. A period not closed within 24 hours
of its end is **late**, alerted, and counted until it closes. A period closed with exceptions is **amended**, signed,
as its failures are resolved, and **acknowledged** by a reviewer under a ticket. Producers may **declare** what
they send (below), and the report checks what arrived against it. The buyer's FHIR loader may report what its server
did with each gold record (below), and the report checks gold against it.

**No producer needs to send anything** unless the intake is set to require it (`sdh.landing.declarations:
required`, below).

**Before the first count**, the platform administrator:

- applies the reference layout's accounting tables (`postgres-relayout.sql`,
  [security/UPGRADES.md](security/UPGRADES.md) §3.10);
- maps the identity provider's group of **accounting reviewers** to `accounting.acknowledge` (the reference
  `control-application.yml` names it `sdh-accounting-reviewers`): the operations lead, and the privacy official or a
  named delegate. At least two, so a period with an unexplained line can be acknowledged
  ([security/IDENTITY.md](security/IDENTITY.md) §4.2);
- sets `sdh.control.shared-schema` for every stage's control API, as `control-application.yml` does, **and for
  every stage's workers**, as the reference `*-application.yml` do. Without it on a stage's workers, that stage
  counts nothing on its schedule (its log says `accounting.no_shared_schema`), and every period stays `OPEN`
  with that stage not counted;
- has the key custodians make the pipeline's **accounting key** (`alias/sdh-<pipeline>-accounting` in the reference
  key layout, an ECC P-256 signing key that only the landing node's role may sign with), and sets it at the landing
  node as `sdh.accounting.key` (`kid` and `key-ref`, as the reference `landing-application.yml` does). Without it,
  periods are counted but never closed (the landing node's log says `accounting.no_key`). Keep its public half
  (`aws kms get-public-key`) with the pipeline's records: it is what a closed period's report is checked with;
- makes sure the **audit archive** is set at the landing node (§3.4) and its bucket's Object Lock retention is
  **at least six years**, or the buyer's longer rule: closed periods' reports are kept there. With the key set and
  no archive, the landing node refuses to start.

Accounting starts with the first whole period after the upgrade. A period from before it can't balance, because
the stages didn't yet note what they passed on.

**The settings**, on every stage's workers (`sdh.accounting.*`). The reference settings set them to the defaults:

| Setting | Default | Means | If changed |
|---|---|---|---|
| `zone` | `UTC` | The time zone whose days the periods divide | **The same at every stage**, or the stages count different periods and nothing balances. A zone with daylight saving has 23- and 25-hour days. |
| `length` | `1d` | How long a period is: a day, or minutes that divide one, such as `60m` | **The same at every stage.** Shorter periods show a loss sooner, for more counting. |
| `interval` | `15m` | How often each stage counts | Longer costs less and shows a loss later; `0s` turns counting on a schedule off, leaving only the commands below. |
| `deadline` | `24h` | How long after a period ends it has to close before it is late and alerted; it is counted until then, and a late period until it closes | Longer waits longer for slow documents before alerting. Registry retention (`sdh.stage.retention.after`), where set, must be at least the deadline and a day, or a record stage refuses to start; keep it a day under the stored data's retentions (seven days at the least). |
| `grace` | `1h` | How long a document may be in progress, since it landed, before it is late | |
| `stuck` | `6h` | How long before it is stuck | At least `grace`. |
| `stages` | all five | The points a period is balanced across, in order | Only for a pipeline without a transform stage: `[landing, split, convert]`, the same at every stage. Otherwise its periods never close. |
| `acknowledge-within` | `3d` | At the landing node only: how long a period closed with exceptions may go unacknowledged before it is alerted (`SdhAccountingPeriodUnacknowledged`) | Shorter if exceptions must be reviewed sooner, as a daily review would; `0s` alerts as soon as one closes. |
| `declaration-wait` | `6h`, or `deadline` if shorter | How long something a producer declared (a file, a pushed request, a batch's close, a queue message) may be still to come before it is an exception | No longer than `deadline`. Longer for producers that send a batch's files over hours; a declared file still missing keeps its period from closing until then. |
| `receipts` | `optional` | At the transform stage only: whether the buyer's loader must report its delivery of gold (below). `optional` closes a period without receipts, its delivery shown as not reported; `required` waits for every gold record's receipt | `required` once your loader reports, so a loader that stops is caught: every period then closes with exceptions. |
| `key` | unset | At the landing node only: the accounting key, `kid` and `key-ref` (or `pem`, `passphrase`, `public-pem` and `sha256` for a local key), held where the message signing key is (`sdh.crypto.sign-provider`) | Unset, periods are never closed. |

Each count reads the period's rows of the stage's registry, never a record. On a large feed (15 million documents a
day) that is a scan of the day's rows at each stage every 15 minutes; the first AWS run of it measures what it
costs ([PIPELINE-ACCOUNTING.md](PIPELINE-ACCOUNTING.md) §7). Only the pod holding a stage's duties counts.

**What producers declare** (the producer's control totals, [PIPELINE-ACCOUNTING.md](PIPELINE-ACCOUNTING.md) §14).
Without it, the count of what arrived rests on the producer's word. Agree with each producer which form it uses,
by intake:

| Intake | What the producer sends |
|---|---|
| Folder or bucket (directory, SFTP, SMB, S3, Azure Blob, GCS) | Beside each batch's files, in the same folder, a manifest named `<anything>.sdh-manifest`, as JSON ([schema](schemas/sdh-manifest.schema.json)): `{"batchId": "...", "files": [{"name": "a.xml", "size": 1024, "sha256": "...", "documents": 1}]}`. Only `name` is needed; give `size`, `sha256` and `documents` to have them checked. The manifest must match the intake's `include` pattern and be made ready as the files are (settled, or with its `.done` marker); it may come before or after its files. |
| HTTP push | On each request, `SDH-Batch: <batch ID>`, and `SDH-Document-Count: <n>` if known. Once the batch is sent, `POST /intakes/<intake>/batches/<batch ID>/close` with `{"requests": <n>, "documents": <m>}` (`documents` optional), with the same credentials as a push. The answer gives the requests that arrived; `409` means the batch was closed before with other totals. |
| Queue | On each message, the attributes (or headers) `sdh_batch` and `sdh_batch_count` (the batch's number of messages). |
| Iceberg table | Nothing: each append's own counts are checked. |

**A batch ID must never hold patient details** (no names, MRNs or dates of birth): it is 1 to 128 letters, digits,
`.`, `_`, `:` or `-`, kept in the clear and shown in reports. File names in a manifest are only hashed, never kept.
X12 and EDIFACT carry their own counts, checked at split as before; a CSV's rows can be declared only by a manifest
or `SDH-Document-Count`.

What the count shows, at the point named `producer`, which the landing node counts beside its own:

- **Arrived as declared:** each file, request or message declared and arrived, with the size, digest and documents
  declared. Balances.
- **Undeclared:** an item no producer declared. Balances, unless the intake requires declarations
  (`sdh.landing.declarations: required` on the landing node; `allowed` by default), when it is an exception once
  `declaration-wait` passes.
- **Not as declared** (`mismatched`): a declared file, request, message or close still missing once
  `declaration-wait` passes, a file whose size or SHA-256 differs, an item whose documents differ from those
  declared (found by split), or more messages than declared. The document is landed and processed all the same:
  nothing is refused or dropped for it. Its period **closes with exceptions**, to be reviewed and acknowledged
  (below) after asking the producer what was sent. A file that arrives after its period closed is counted in its
  own period; the closed one is not amended for it.

Where the pipeline's shared control schema isn't set, nothing is kept, and a manifest is landed as any other file.
A manifest that isn't valid is audited `accounting.manifest_refused` (why, never its content), declares nothing,
and is finished with at the source like a landed file.

**What the buyer's loader reports** (point F, delivery to your FHIR server, [PIPELINE-ACCOUNTING.md](PIPELINE-ACCOUNTING.md)
§15). Gold is the pipeline's end; loading it into your FHIR server is yours. Without receipts, the report shows
every gold record made, but not that your server took it. To close that gap, your loader, under a service identity
holding `accounting.deliver` and nothing else (`sdh-fhir-loader` in the reference role mappings; a client
certificate on the transform stage's mTLS control API, since a token needs a person's MFA), does this at the
transform stage's control API for each period:

1. `GET /api/v1/accounting/periods/{period}/gold` lists the period's gold records by record ID, a page at a time:
   pass each page's `next` as `after` until it is null. Add `zone` and `length` if your periods aren't UTC days.
2. It loads them, as it does now.
3. `POST /api/v1/accounting/periods/{period}/delivered`, with a `reason`, reports up to 10,000 records at a time:
   `{"receipts": [{"recordId": "...", "outcome": "accepted", "status": 201}, ...]}`, `outcome` `accepted` or
   `rejected`, `status` your server's HTTP status. **Never send your server's error message:** it may quote the
   record. A receipt sent again changes nothing, so your loader may retry; a later receipt of a record (a retry
   that was accepted) replaces its outcome.

**A record ID may be listed more than once.** Record IDs come from what the mapping made, so a document sent twice
(a producer's resend, or the same document from two sources) makes the same records with the same IDs. Each is one
resource to load: loading it again is an update to the same content. Report it once. Two receipts of one record ID
in a request keep only the last, so a loader that reports the copies as rejected and then accepted has reported it
accepted. The `delivered` point counts each gold record, as gold does, and every copy takes its ID's one receipt:
one rejected ID that gold holds twice is two records failed at `delivered`, and accepting it delivers both.

**Report every record of a period, or none.** Once any receipt of a period arrives, every gold record of it is
waited for, until an hour before the deadline (`deadline`, 24 hours by default). What the count shows, at the point
named `delivered`, after gold:

- **Accepted:** delivered. Balances.
- **Not reported,** where no receipt of the period was sent and `receipts` is `optional`: "not reported". Balances;
  the report says delivery wasn't checked.
- **Rejected,** or **not delivered** (not reported once the wait is over): an exception. The period closes with
  exceptions; fix the record or your server, load it again and report it. The new receipt comes in as the period's
  signed amendment, and the period goes back to `CLOSED` once none is left.
- **Reported but not one of the period's gold records** (the wrong period, or an ID mistyped): an exception, kept
  until the period is acknowledged.

Receipts sent after a period closed are amended into it the same way: a period that closed "not reported" and then
has every record reported accepted stays `CLOSED`, with an amendment saying so.

**Periods.** A period is named by its start, such as `2026-12-14T00:00:00Z`. An item belongs to the period it
landed in, read from the time in its item ID, so every stage puts it in the same period.

**Reading the books**, with `pipeline.view`, at any stage:

- `GET /api/v1/accounting/periods` lists the periods counted, latest first (31 by default, `?limit=` up to 366),
  each with its **standing**, its verdict, when it was last counted and why it isn't balanced. CLI:
  `accounting-periods --schema control_<pipeline>`.
- `GET /api/v1/accounting/periods/2026-12-14T00:00:00Z` is that period's report: its standing, its verdict, each
  stage's count and open documents, each stage set against the next, and each stage's **Merkle roots**; once
  closed, when it closed and the signed report's SHA-256 and place. CLI:
  `accounting-report --schema control_<pipeline> --period 2026-12-14T00:00:00Z`.

**A period's standing:**

| Standing | Means | What to do |
|---|---|---|
| `OPEN` | Not yet closed, within its deadline. | Nothing. |
| `LATE` | Past its deadline and not closed: documents of it are still in progress, or a stage hasn't counted it. Alerted (`SdhAccountingPeriodLate`) and audited `accounting.period_late`, once. It is still counted every 15 minutes, and closes on its own once settled. | Read its report for what holds it, by stage and count, and act on that stage as for `OPEN` below: count a missing stage, or run `stuck`. |
| `CLOSED` | Every document of it is accounted for: delivered or refused, nothing in progress, no failure open, and balanced. Its report was signed and kept, and audited `accounting.period_closed` with the report's digest. | Nothing. It is never counted again. |
| `CLOSED WITH EXCEPTIONS` | Settled, but with a failure open, or an unexplained line. Signed and kept the same way. As its failures are resolved it is amended (below), and once none is open, with no unexplained line, it becomes `CLOSED`. | Work its open failures ([STAGES.md](STAGES.md) §15) and, for an unexplained line, as for `UNEXPLAINED` below; then acknowledge it (below). Alerted (`SdhAccountingPeriodUnacknowledged`) if it is neither acknowledged nor back to `CLOSED` within `acknowledge-within`. |

A period closes once every stage has counted it at least a minute after it ended, nothing of it is in progress,
and two counts 15 minutes apart are the same, so a document between stages isn't taken for a loss: on a quiet
feed, about half an hour after the period ends.

**Checking a closed period's report.** The report is in the audit archive at
`<archive location>/control_<pipeline>/accounting/<period>.jws` (a JWS, ES256, signed by the accounting key; its
`kid` names the key), beside the same report unsigned as `.json`. Check that the `.jws`'s SHA-256 is the
`sdh.report_digest` of its `accounting.period_closed` audit event, and its signature against the accounting key's
public half. Without the right to read the archive, run `accounting-verify --schema control_<pipeline> --period
<start> --public-key <base64>` in the landing node's pod: it checks the report, its amendments and its
acknowledgement with the key you give it, and exits with status 1 if one is missing or wrong. The store's lock keeps both for its retention: nobody, the product included, can change or remove
them.

**After a period closes with exceptions.** Split, convert and transform watch its failures. Each time one changes
(a retry or resend passed, a decline, a reopen), the landing node signs an **amendment** at its next run: which
failures changed, from what to what, and how many are still open, by stage. It is kept beside the report as
`<period>/amendment-<n>.jws` (and `.json`), chained to the report and to the amendment before it by their SHA-256,
and audited `accounting.period_amended`. The report itself is never changed: a period's standing is its report and
its amendments, in order. Check an amendment as the report: its signature, and that its `previousSha256` is the
SHA-256 of the `.jws` before it (for the first, the report's).

**Acknowledging a period closed with exceptions.** Whoever reviews it (the operations lead, at the daily review)
reads its report and amendments, works or accepts each exception, and records it under a ticket, at the landing
node, with `accounting.acknowledge`:

- `POST /api/v1/accounting/periods/2026-12-14T00:00:00Z/acknowledge` with `reason` and `ticket` (a reference such
  as `OPS-1234`, never free text). CLI: `accounting-acknowledge --schema control_<pipeline> --period
  2026-12-14T00:00:00Z --ticket OPS-1234`.
- **An unexplained line** (a document lost or made without evidence between stages, or a gold record from a set not
  let in) may be a loss of PHI, so a breach for the privacy official to assess (HIPAA.md §6). Acknowledging such a
  period waits for a **second person** with the same permission to approve it (`GET /api/v1/operations`), and its
  ticket should be the one holding the privacy official's assessment. The CLI can't take it under the `hipaa`
  profile.
- Once a period: a second acknowledgement is refused. The landing node signs the acknowledgement at its next run and
  keeps it beside the report as `<period>/acknowledgement.jws`; the report then shows who acknowledged it, when,
  under which ticket, who approved it, and the signed acknowledgement's SHA-256.

**The Merkle roots** are a fingerprint of the set of documents each stage took in and passed on in the period. Keep
them with the period's records: a later count with the same roots counted the same documents, and one document's
presence can be shown from the 1-in-4,096 share of the period's item IDs in its bucket, without listing the rest.
They hold no PHI.

**To count and balance a period by hand**, for instance after counting on a schedule was off, or to count a period
again after its deadline:

1. **Count each stage**, with `pipeline.operate`, at landing, split, convert and transform. Through the control
   API, at each stage:

   ```
   POST /api/v1/accounting/counts   {"reason": "daily accounting", "period": "2026-12-14"}
   ```

   Or through the CLI, in the stage's pod (`kubectl exec <pod> -- java @/app/jvm.options @/app/container.options
   @/app/admin.args accounting-count --schema control_<pipeline> --period 2026-12-14 --operator <you>`). A count
   is an action, so under the `hipaa` profile the CLI runs it only with `--break-glass "<reason>"`, audited for
   review: use the control API where it can be reached.
   The transform stage counts its own point and gold's. A count again replaces the stage's last count of the
   period.
2. **Balance the period**, with `pipeline.view`, at any stage: `GET /api/v1/accounting?period=2026-12-14`, or
   `accounting --schema control_<pipeline> --period 2026-12-14 --operator <you>`, a query, which the CLI runs under
   any profile.

Without `--period`, both use the last whole period. Where the pipeline has no transform stage, give the CLI
`--stages` as the stages' `sdh.accounting.stages` (such as `landing,split,convert`); the control API uses the
stage's own setting. An item open longer than `--grace` minutes (60) since it
landed is counted as late, and one open longer than `--stuck` minutes (360) as stuck. **Give the same `--zone` and
`--length` as the stages' settings**, or the count is of another period than the scheduled ones.

**The verdict**, with each stage's count, and each stage set against the next:

| Verdict | Means | What to do |
|---|---|---|
| `BALANCED` | Every document is accounted for at every stage, and what each stage passed on is what the next took in, document by document. | Nothing. Keep the answer with the period's records. |
| `OPEN` | A stage hasn't counted the period, or documents are still in progress, late or stuck, or a total is still to come. An open failure doesn't hold a period open: it closes with exceptions. | Count the missing stages. For late or stuck documents, run `stuck` at that stage (§7.1 if the stage is paused). Count again later. |
| `UNEXPLAINED` | A stage's own count doesn't add up, or what one stage passed on differs from what the next took in while nothing is open: a document lost, or one made without evidence, including a gold record made by a mapping-set version the transform stage hadn't been deployed with at the time. | Treat it as a possible security incident (§6): the answer names up to 100 items by item ID, and the buckets where two stages differ; `accounting-bucket` at both stages names what differs ([ACCOUNTING-RUNBOOK.md](ACCOUNTING-RUNBOOK.md) §4). Run `lineage` or `status --item` on them, and open a debug case if the cause isn't clear ([DATA-FAULT-RUNBOOK.md](DATA-FAULT-RUNBOOK.md)). |

**Signed mapping sets.** With set signing on (`sdh.transform.wstl-signers` and `sdh.transform.wstl-signature`,
[WSTL-SET-KIT.md](WSTL-SET-KIT.md)), each gold record shows, in the clear, that the set that made it was signed. With
signing off, the period still balances, but the balance says how many gold records were made by an unsigned set:
nothing then proves which set made them beyond its digest. **Turn signing on before real PHI,** so a set changed
outside the release process can't start.

Each count, balance, list and report asked for is audited (`sdh.audit.admin.accounting_count`, `.accounting`,
`.accounting_periods` and `.accounting_report`, or `sdh.audit.control.*` through the API), with the stage, the
period and, for a balance or report, its verdict. A count on the schedule is not audited, since it reads no record
and changes nothing but the count: it is logged (`accounting.counted`, or `accounting.count_failed`). A period found
late, or closed, is audited (`accounting.period_late`, `accounting.period_closed`).

**The daily review, sign-off and drill.** Who reads the periods each day, what each exception means and who acts
on it, the privacy official's weekly review, and the quarterly drill that shows the report would catch a lost
document are in [ACCOUNTING-RUNBOOK.md](ACCOUNTING-RUNBOOK.md).

**Registry retention waits for the close.** Where a record stage's registry is pruned (`sdh.stage.retention.after`),
an item's rows are kept until its period has closed, whatever their age: they are what the period is counted
from. A period left late keeps its items' rows until it closes.

### 3.6 Quarterly: review the access log (PHIPA s. 10.1(1)(b), EHDS Annex II 3.3)

Where the access log is on, the privacy official reviews it each quarter, until the Ontario regulation sets another
cadence, on the transform stage:

```
cat privacy-reader-public.pem \
  | kubectl exec -i <transform-admin-pod> -- java ... access-log --review --operator <name> \
      --from 2027-01-01 --to 2027-04-01 [--threshold 50] [--purposes TREAT,HOPERAT] [--archive]
```

or `POST /api/v1/access-log/review` with `sealTo` and `reason`. It needs no second person and shows no patient: one
sealed summary (ACCESS-LOG.md §6.4) of the views counted and by purpose; principals who viewed more than the
threshold of people in a day; views with no purpose, ticket or debug case, and with another purpose than those
given; views under a debug case naming no grant; break-glass declarations and plaintext restores. Each finding names
its events (`stage:chain:seq`); follow one with `audit-find`, or a patient's log where the finding needs it.
A span is at most 92 days; one whose events name more than 100,000 items and records is refused, so review a
busy pipeline a month at a time. Record each review and what was done about each finding, as §3.1's.

## 4. Requests from individuals (Privacy Rule)

### 4.1 Finding a patient's records (§§ 164.524, 164.526, 164.528)

The privacy official logs the request, then asks a pipeline operator to run the lookup on the transform stage:

```
printf '%s\n' "$(cat privacy-reader-public.pem)" 'urn:oid:2.16.840.1.113883.19.5|998991' \
  | kubectl exec -i <admin-pod> -- java ... patients --operator <name>
```

- Standard input is the public key of the person who will read the result, then one identifier a line
  (`system|value`, or a value alone for any system). Identifiers never go in the arguments, which the platform logs.
- **The transform stage's patient index** finds the patient's records over all time, or `--from`/`--to` if given,
  reading only those records (DESIGN.md §11.4, `patients-index`). The output says from when the index holds every
  record: records written before then are found only once indexed (below). Without the index (another stage, or
  listing every record's patients for an incident), the span is at most 31 days: run it once a month of the period
  asked for, or by item with `--item-id`.
- **Index what came before the index.** A pipeline upgraded to a release with the index (2026-11-30) holds every
  record from its first start on that release. Once the last pod of the release before has stopped, a data admin
  indexes the records before, a span at a time, backwards from the time the lookup prints, under a change ticket:

  ```
  kubectl exec <admin-pod> -- java ... patients-index --operator <name> --from 2026-10-01 --to 2026-11-30
  ```

  It reads every FHIR record of the span (each read audited) and writes only keyed hashes of the identifiers; a
  span reaching the printed time moves it back to the span's start. Run it again over any span written while
  pods of the release before were still running, so their records are indexed too.
- **Allow for the deadline.** From 2027-07-19 an access request must be acted on within 15 calendar days, with
  one extension of up to 30 (§ 164.524(b)(2), 91 FR 74848; HIPAA.md §4.7). Through the index, a lookup reads only
  the patient's records; index the records before the index long before a request comes, since that reads every
  record once. The lookup finds the records; the copy for the individual is made
  from gold, or from the FHIR repository it feeds, in the electronic form asked for where it is readily
  producible. Record which layers hold your designated record set (§ 164.524(f)): normally gold, or what it
  feeds.
- The output shows only counts. The result is sealed to the key, on lines starting `sdh-export: `: JSON lines of
  item, seq, record ID and the patients' identifiers.
- Every record read is audited (`reader.record_read`, reader `sdh-admin`), and the run is audited with the key's
  fingerprint and the count, never an identifier.

With the item and record IDs, the privacy official's team reads the records from gold through its usual reader, and:

- **access:** provides them, or the FHIR repository's copy of them;
- **amendment:** amends in the FHIR repository, linking the amendment; nothing in the pipeline is overwritten
  (HIPAA.md §4.2);
- **accounting, and an audit report for the individual:** passes the item and record IDs the lookup found to
  `audit-find`, on each stage that holds them, over the span asked for:

  ```
  ( cat privacy-reader-public.pem; cut -f1,3 found.tsv | tr '\t' '\n' ) \
    | kubectl exec -i <admin-pod> -- java ... audit-find --operator <name> --from 2026-01-01 --to 2026-12-31
  ```

  It finds every journal event naming those items or records, and with `--archive` (31 days a run) those the
  journal has pruned but the audit archive keeps (§3.4). The result is sealed to the key, as the lookup's is: JSON
  lines as `audit-export` gives them, each with its hash, so they can be checked against `audit-verify`. From
  them, list the `reader.record_read` events with a purpose other than `TREAT`, `HPAYMT` or `HOPERAT` (the
  disclosures to account for), and add gold reads from the provider's data events. Events name the item and record,
  never the patient: the report ties them to the patient through the lookup, so the two are kept together under
  the request. This is the per-patient report ONC's 45 CFR 170.315(d)(3) and ASTM E2147 describe; the pipeline is
  not certified health IT, and a buyer who needs certification reviews the report's fields with counsel.
- **the access log, where the subject register is kept** (`sdh.compliance.jurisdictions` set, ACCESS-LOG.md): one
  step in place of the two, on the transform stage alone, which reads every stage's journal and both registers:

  ```
  ( cat privacy-reader-public.pem; echo 'urn:oid:2.16.840.1.113883.19.5|998991' ) \
    | kubectl exec -i <transform-admin-pod> -- java ... access-log --patient --operator <name> \
        --from 2026-01-01 --to 2026-01-31 [--archive]
  ```

  or `POST /api/v1/access-log/patient` with `sealTo`, `reason` and `identifiers`. It gives one sealed JSON line per
  event about the patient's records, naming the patient, the kind (handled, viewed, modified, disclosed), who and
  why, and the event's hash for `audit-verify`; records gold no longer holds, and records that failed after split,
  are still found, since the register outlives them. Its audit names counts and the key, never the patient.
  Each run is recorded under its own ID with the people it showed (`access_log.produced`), so the patient's next
  log shows that their log was viewed, and by whom. For a system that takes FHIR (a health data access service, an
  EHDS reviewer), add `--form balp` (`"form": "balp"`): one FHIR AuditEvent a line, after IHE BALP's patterns
  (ACCESS-LOG.md §6.2, which lists what BALP's own profiles would need that the pipeline lacks). The events claim
  no BALP profile, and there is no feed to an Audit Record Repository: if your EU obligations require either,
  see HIPAA.md §8.7 and [BALP-FUTURE-WORK.md](BALP-FUTURE-WORK.md), which is future work and not in this release.
- **an incident or a review over many patients:** the access log of a span of at most 31 days, every event naming
  an item or record with everyone those are about, through `POST /api/v1/access-log/span` with `sealTo`, `reason`,
  `from`, `to` and the incident's or review's `ticket`. A second person with `phi.export` approves it; once run,
  the requester fetches the sealed result once from `GET /api/v1/operations/{id}/result`, within the break-glass
  TTL. A span whose events name more than 100,000 items and records is refused: ask for shorter spans. The CLI's
  `access-log --from … --to … --ticket …` is refused unless `cli-four-eyes` is waived.

### 4.2 Minimum necessary

The data consumer owner gives each reader the `gold-reader` grant only for the pipeline it needs, and reads only the
records its purpose needs. Each pipeline has its own keys, so a reader of one can't read another (HIPAA.md §8.1
item 9).

### 4.3 Requests to restrict use or disclosure (§ 164.522, 42 CFR Part 2, PHIPA lockbox)

A person may ask that their records not be used or disclosed, to some recipients or all: an agreed restriction under
§ 164.522(a), a Part 2 restriction or consent, a lockbox under PHIPA, or a restriction under GDPR Art. 18 or EHDS
Art. 8. The pipeline holds them in its restrictions register at the transform stage, and every reader of gold and
every operator view applies them (LOCKBOX.md).

**The covered entity's part, which the product doesn't do:**

- **Deciding whether to agree.** Under § 164.522(a)(1)(ii) a covered entity need not agree to most requests, but
  must agree to one not to disclose to a health plan what the person paid for in full (§ 164.522(a)(1)(vi)). Under
  PHIPA the custodian must act on an express instruction, within the limits the Act gives.
- **Checking who is asking** (a substitute decision-maker, a personal representative), helping word a request the
  pipeline can carry out (§5.5 of the runbook lists what it can't), and confirming it to the person.
- **Documenting it** (§ 164.522(a)(3), § 164.530(j)): the request, the decision and its date, in the covered
  entity's own records. The register keeps what it was sent, and every version, for as long as the records it
  covers (RETENTION.md).
- **Ending it** when the person asks, or as § 164.522(a)(2) lets the covered entity, and telling the person.
- **In Canada,** every notice to the person, a recipient or a regulator (§6.2).

**The pipeline's part:** the custodian's consent system sends each restriction as a signed FHIR Consent, or the
consent desk adds it by hand (`consent.manage`). It holds back what it finds at once, and is `active` within
minutes, once tested, or at the latest about an hour later. Every step is in [PRIVACY-RUNBOOK.md](PRIVACY-RUNBOOK.md) §5. A restriction limits use and
disclosure by others, not the person's own access: §4.1's lookup and the access log are let through.

## 5. Emergency access: break-glass restore (§ 164.312(a)(2)(ii))

`restore` on the split stage decrypts a landed item from bronze, checks its digest, and writes it out. It is the way
to get a source document back when the pipeline can't process it.

1. **Ticket:** the pipeline operator opens a change or incident ticket. The security official approves it.
2. **Sealed (the default):**

   ```
   kubectl exec -i <admin-pod> -- java ... restore --operator <name> --item-id <id> --to /tmp < operator-public.pem
   ```

   writes `/tmp/<id>.jwe`: one JWE a line, each a part of up to 8 MiB in order, its protected header naming the
   item, the part number, its offset and whether it is the last. Copy it out through a debug container
   (`file-connector` README), decrypt each line on the workstation, join them, and delete `/tmp/<id>.jwe`.
3. **Plaintext, only if needed** (a tool must read it), and only with a second person:
   - **Through the control API:** the requester, who holds `phi.break-glass`, sends
     `POST /items/{itemId}/restore/plaintext` with the `ticket` and a `reason`. The answer is an operation awaiting
     approval. A second person with `phi.break-glass` checks the ticket and approves the operation
     (`POST /operations/{id}/approve`). The control pod restores the item and holds the plaintext, encrypted under
     the stage's records KEK. The requester then fetches it once, within an hour, from
     `GET /operations/{id}/result`, and it is deleted. If the fetch breaks part way, ask again. A request not
     approved within an hour expires.
   - **Through the CLI**, only when the API can't be reached: `restore --plaintext --ticket CHG-1234 ...`. Under
     the `hipaa` profile the CLI refuses this unless the security official waives `cli-four-eyes` for the run,
     because it can't prove two people. The ticket and the waiver are audited. The file is the operator's to
     delete when done; the security official checks it was.
4. **Close the ticket** with the time of the `admin.restore` or `control.restore` audit event. Through the API, use
   the time of `control.operation_result` too.

`status` and the audit commands work when the KMS can't be reached; `restore` needs it.

**Break-glass and the lockbox are separate.** A break-glass restore of an item any of whose records a person's
restriction holds back is refused, sealed or plaintext, with `outcome` `lockboxed`; so are a debug case's tier 1 and
2 views of it. The way to such a record in an emergency is a lockbox override, on a ground the restriction's basis
gives, for one named person and a few hours, reviewed afterwards ([PRIVACY-RUNBOOK.md](PRIVACY-RUNBOOK.md) §6). A
break-glass approver can't grant one: it needs `restriction.override`, and four eyes on some grounds.

## 6. Security incidents and breaches (§ 164.308(a)(6), Subpart D)

1. **Detect:** the SIEM reviews (§3.1), `audit-verify` (§3.2), the platform's own alerts.
2. **Scope by ID:** the audit events name the items, tables and records an incident touched; the provider's data
   events show whether a KEK decrypted anything. None of this needs PHI.
3. **Name the individuals** (§ 164.410(c)(1)): run `patients` with `--item-id <the items>` or the incident's span
   and no identifiers. It lists every record with its patients' identifiers, sealed to the privacy official's key.
   For who read them, search `reader.record_read` for those record IDs.
4. **Assess:** the privacy official assesses the four factors of § 164.402(2) with counsel. Encrypted data with an
   unbreached key is secured (HIPAA.md §5).
5. **Notify:** the covered entity's notices (§§ 164.404–408), or, for a business associate, notice to the covered
   entity within 60 days (§ 164.410). Keep the audit export, the `audit-verify` result and the KMS logs: § 164.414(b)
   puts the burden of proof on the operator. In Canada, the buyer tells the people affected (§6.2).

**Incidents particular to labels and the lockbox** ([PRIVACY-RUNBOOK.md](PRIVACY-RUNBOOK.md) §8):

- **An override whose ground doesn't hold up** at its review: a use of PHI the restriction forbade. Treat it as a
  possible breach from step 2, with the grant's audit events (`restriction.overridden`, the reads under it) as the
  scope. PHIPA s. 12(2) has its own notice, and Part 2 records the breach rule § 2.16 applies to them
  since 2024; the privacy official decides with counsel.
- **The consent feed's signing key exposed:** remove it from the signers at once (runbook §7.4), and check every
  file it signed since the exposure against the consent system's own record. A forged file could only add or
  withdraw restrictions: a withdrawal it made may have let records out, and is assessed as above.
- **A feed or facility found to be Part 2 or specialty after its records reached gold, undeclared:** its records
  went to readers without those labels. Declare it (runbook §7.1), find who read them (`reader.record_read`), and
  assess as above.
- **The register out of reach** (`SdhRestrictionsUnavailable`): readers refuse every record. An availability
  incident, not a disclosure (§7).

### 6.1 Rotating a KEK and re-keying what is stored (§ 164.308(a)(6), § 164.312(a)(2)(iv))

Rotate when a KEK may be compromised, when a key custodian leaves, or on the covered entity's schedule. A KMS's
own automatic rotation (a new version of the same key) needs none of this: old versions still decrypt. These
steps move a stage to a different key. Each stage is a scope of its own (`<stage>/<connector ID>`, or
`landing/<connector ID>`), with its own KEK: the records KEK for the split and convert stages, the FHIR KEK (its sink's) for the transform
stage, the landed items KEK for a landing node. Every key, who holds it and its key policy are in
[security/KEYS.md](security/KEYS.md); replacing a signing key or an inbox key pair is its §5.

1. **The key custodians** create the new KEK and grant it, to wrap and unwrap, to the stage's own identity, and,
   to unwrap, to everything that reads the stage's tables: the split stage reads `landed_items`, the convert stage
   `split_records`, the transform stage the convert stage's records, and gold's readers (§2.5) the transform
   stage's. With local keys (`wrap-provider: local`), the platform administrator adds the new KEK to
   `sdh.crypto.keys.other-keks` of the stage and of each reader, and restarts them.
2. **Rotate**, with `keys.admin`:

   ```
   POST /api/v1/keys/rotate   {"kek": "alias/sdh-<pipeline>-records-2", "reason": "INC-1234 key rotation"}
   GET  /api/v1/keys
   ```

   The stage checks it can use the KEK first and refuses one it can't. Within seconds each pod checks it again
   and wraps its next batch with it. A pod that can't use it keeps the old KEK and records `keys.kek_refused`:
   fix its grant, and it takes the new KEK at its next read. From now, nothing new is under the old KEK.
3. **Re-key** what is stored, with a second key admin's approval:

   ```
   POST /api/v1/keys/rekey    {"from": "alias/sdh-<pipeline>-records", "to": "alias/sdh-<pipeline>-records-2",
                               "reason": "INC-1234 re-key"}
   POST /api/v1/operations/{id}/approve      (another key admin)
   GET  /api/v1/keys                         (its progress)
   ```

   The stage's maintenance does it, on the pod holding its duties, up to 4 GiB of each table every maintenance
   run (5 minutes), so a large stage takes hours. Table maintenance must be on. The stage keeps working
   meanwhile. The operation is `done` only once nothing the stage stores is under the old KEK: its tables' rows,
   its database rows (failures, corrections, reprocess runs, release acceptances) and its ID keys. After 12
   failed runs in a row it is `failed`, with the failure's class: fix the cause (often a KMS grant) and ask
   again.
4. **Disable the old KEK** once `GET /keys` shows no rows under it on every stage that used it, and at least an
   hour after the last re-key, when the control API's held results have expired. The product never disables or
   destroys a KEK: the custodians do it in the KMS, two people, and keep it disabled, not deleted, for as long as
   backups made before the re-key are kept, since those are still under it.

The same through the CLI, in the stage's pod: `keys`, `rotate --kek <reference>`, and `rekey --from <reference>
--to <reference> [--wait <minutes>]` (refused under the `hipaa` profile, which needs two people). Each is audited
(`sdh.audit.control.rotate`, `.rekey`, with `sdh.kek_from`, `sdh.kek_to`); the pods record `keys.kek_active`,
`keys.kek_refused`, `keys.rekeyed` and `keys.rekey_failed`.

### 6.2 In Canada: telling the people affected is the buyer's duty

**The product never contacts a patient, a regulator or another organisation.** It gives the evidence: who was
affected, what was read, by whom and when. In a Canadian jurisdiction the buyer sends the notices:

| When | Who must be told | Law |
|---|---|---|
| Personal health information is stolen, lost, or used or disclosed without authority | the person, at the first reasonable opportunity, with a statement that they may complain to the Commissioner; the Commissioner too, in the prescribed circumstances | PHIPA s. 12(2), (3) |
| A consent directive in Ontario's provincial record is overridden | the person, at the first reasonable opportunity; for a risk to others, the Commissioner too, in writing, with no one identified | PHIPA s. 55.7(7), (8) |
| Restricted records make a disclosure for care incomplete | the recipient. The supplied reader gives the signal; the buyer's application must show it | PHIPA ss. 20(3), 38(2), 50(2) |
| A breach creates a real risk of significant harm | the person and the Privacy Commissioner of Canada, as soon as feasible; any organisation that could reduce the harm | PIPEDA ss. 10.1, 10.2 |
| Information is disclosed without consent in an emergency | the person, if alive, in writing without delay | PIPEDA s. 7(3)(e) |
| A person withdraws consent | the person, of what withdrawing means | PIPEDA Schedule 1, 4.3.8 |

- **A buyer that isn't the custodian,** but its agent or its provider, tells the custodian, at the first reasonable
  opportunity, and the custodian tells the person (PHIPA s. 17(4)(b); O. Reg. 329/04 s. 6(3) for a health information
  network provider). Under PIPEDA the duty is that of the organisation in control of the information. The contracts
  say who does what.
- **Under a managed service** the vendor tells the buyer, and the buyer still tells the people affected, unless
  their agreement says otherwise.
- **Other provinces and territories** have their own rules, not read yet (DATA-BOUNDARY.md §2): the buyer's counsel
  confirms them.
- **To do it:** decide before real PHI who writes and sends each notice. Steps 2 and 3 above name the people
  affected; the override review list names each override to be told of
  ([PRIVACY-RUNBOOK.md](PRIVACY-RUNBOOK.md) §6.4). Keep the notices with the incident's records: PIPEDA asks for a
  record of **every** breach (s. 10.3), notified or not.

## 7. Backups, recovery and contingency (§ 164.308(a)(7))

How to back up a pipeline and restore it so that nothing landed is lost and nothing is stored twice (DESIGN.md §18;
HIPAA.md D8). The backups are the platform administrator's; the product's part is the order of the restore and the
check after it.

### What to back up

| What | Where | How | Kept for |
|---|---|---|---|
| The catalog, registries, leases, control state, operators' sealing keys and the audit journal | The pipeline's Postgres database | Point-in-time recovery: WAL archiving, or the cloud database's own (RDS, Cloud SQL, Azure Flexible Server) | Your recovery window: 7 to 35 days |
| Every table's data, manifests and metadata: bronze above all, since once an item has landed it is the only copy | The object store | **Versioning on** for every bucket, with noncurrent versions kept at least as long as the database's window; object lock against deletion; replication to another region **inside your data boundary** for a region's loss (below) | At least the database's window |
| KEKs, signing and ID keys | The KMS, or Vault's storage | Never deleted while any backup needs them; multi-region keys for a region's loss, replicated only inside your data boundary; Vault: snapshots off the cluster (below, "Self-hosted stores") | As long as any backup encrypted under them |
| The stage's settings and secrets, and the deployment's manifests | Your configuration management | Yours | |
| The audit archive: every stage's journal, copied each minute | The archive's store (§3.4), outside the database | The stages write it; **it is itself the journal's backup**, locked. Replicate it to another region inside your data boundary (S3 Cross-Region Replication with Object Lock on the replica, GCS dual-region, Azure GRS) for a region's loss | Counsel's period, six years by default, by the store's lock |
| Exported audit events | Your audit store (§2.7) | Yours | Six years |

**Choose the recovery region inside your data boundary.** A copy in another region is held there, and a multi-Region
key can be used there, whether or not you ever fail over. If your law, contracts or policy keep the data in one
country, every copy stays in it: the store's replicas, the database's backups and their copies, the audit archive's
replica, and each KEK's replicas. On AWS, `ca-central-1` pairs with `ca-west-1` in Canada, and `us-east-2` with
`us-west-2` in the United States; `ca-central-1` with `us-east-1` crosses the border. Some choices take the region for
you: read where a dual-region or geo-redundant store keeps its second copy before turning it on. If the country has
only one region, use a second account and more zones there, or record the crossing and what allows it. The settings'
own check (`sdh.compliance.boundary`, [CONFIGURATION.md](security/CONFIGURATION.md) §1.1) asks AWS for a bucket's
replicas and a key's, but sees no database backup, nor an Azure account's second copy: write down where each is
([DATA-BOUNDARY-GUIDE.md](security/DATA-BOUNDARY-GUIDE.md) §4).

Not backed up: Kafka's messages, which the stages rebuild from the tables. Iceberg snapshots are not a backup: they
expire after `snapshot-retention` (an hour), in the same bucket.

**Versioning, once on, can't be fully turned off on S3:** a bucket can only be suspended. Its versions are kept,
and from then on an overwrite or a delete replaces the single "null" version, so nothing written later can be
restored. Object Lock needs versioning on for good. GCS and Azure Blob versioning can be turned off, and keep the
versions already made. Plan the noncurrent-version lifecycle rule before you turn it on: until a rule removes
them, every version deleted or overwritten is stored, and paid for, at the bucket's usual price. A pipeline's
maintenance deletes files every day (compaction, snapshot expiry), so noncurrent versions grow with the load,
not only with what was landed.

**The audit journal now has two copies with different jobs.** The database's backups restore the journal with
the rest of the database, to a point in time; the audit archive keeps every entry written, locked, whatever the
database later loses. A restore of the database to T takes the journal back to T, and the archive still holds
what was written after it (below, "The audit journal goes back to T", says how to record that). Losing the database whole loses no audit
entry older than about a minute: `audit-export` can't read them then, but the archive can, with the
stages' public signing keys (§3.4, "Reading it without the pipeline").

**Take base backups often enough for a restore to fit.** A point-in-time restore replays every WAL segment
since the base backup before T, and those segments have to be stored beside the database's data while it does.
After a heavy load the WAL can be as large as the data: the PoC's drill of 2026-12-15 couldn't restore to the
middle of a load from a backup taken before an earlier one (4.8 GB of WAL beside 4.8 GB of data on a 10 GB volume).
Take a base backup daily, and before and after any large load or reprocess; managed services (RDS, Cloud SQL,
Azure) do this for you and replay from their own storage.

### Protecting the backups

The backups are a second copy of the PHI and of what protects it: the object store's versions hold every
encrypted object, and the database's backups hold the catalog, the registries, the audit journal and the
operators' sealing keys. They are only as safe as the identities that can change them. **The gap:** the product
neither makes the backups nor can check who may change them. Out of the box, two exposures are likely:
- **The database's backup identity can usually overwrite what it wrote.** A WAL archiver or backup agent needs to
  write; if the same identity may overwrite or delete, an attacker holding it (or a fault in it) can destroy the
  restore points without anyone deleting the database. Where the archiver runs beside the database (a sidecar in
  the database's pod, for instance), every container in that pod usually gets its credentials too.
- **Administrators can delete versions.** Versioning protects against the stages' mistakes and an operator's
  delete, not against an identity allowed `s3:DeleteObjectVersion`, `s3:PutBucketVersioning` or
  `s3:PutLifecycleConfiguration`: such an identity can remove every version at once, or suspend versioning.

To close or narrow them:
- **Write once.** Turn on S3 Object Lock in compliance mode (or GCS bucket retention with a locked policy, or
  Azure immutable storage) on the buckets and the backup store, with a retention at least the recovery window.
  Iceberg's deletes still work, as delete markers; no one can remove a version early, an administrator included.
  At the least, deny overwrites of backup files: a bucket policy that refuses `s3:PutObject` without
  `If-None-Match`, or a versioned backup bucket.
- **Backups out of reach of the production identities:** a backup vault or bucket in another account (AWS Backup
  with Vault Lock, or replication to a bucket the production account can't change), and another region
  inside your data boundary for a region's loss.
- **Least privilege:** the database's backup identity may write new backups and read them, never delete them; no
  stage, operator or deployer role in production has `DeleteObjectVersion`, `PutBucketVersioning` or
  `PutLifecycleConfiguration` on the pipeline's buckets. Keep those for a break-glass role, used with a ticket.
- **MFA delete** on the versioned buckets (S3), where Object Lock isn't used.
- **Alerts** on `PutBucketVersioning`, `PutBucketLifecycleConfiguration`, `DeleteObjectVersion`,
  `PutBucketPolicy` and `PutObjectLockConfiguration` (CloudTrail management and data events, to the SIEM), and on a
  backup that didn't arrive (§7.2).
- **The audit archive** follows the same rules, more strictly: compliance-mode lock for counsel's period, no
  delete for anyone, its own key, in another account where it can be. Alert on the same calls against its bucket,
  and on `SdhAuditArchiveBehind`.
- **A restore test** proves the backups (below); record in the risk analysis which of these are in place.

### Restoring the database to an earlier point

For a corrupt or deleted database, a bad migration, or rows changed in error. **The object store is not rolled
back:** it holds everything landed since, which the intakes no longer have. Open a ticket first, and record in it
the time T restored to; every step below is audited under it.

1. **Stop every stage's workers** (scale their Deployments to 0, and pause KEDA: §7.1), and leave the control API
   Deployments running. Wait for their leases to end: on the way out, or after their TTL (60 s by default).
2. **Restore the database to T,** as a new instance, and point the stages' settings at it. If the catalog is in a
   database apart from the registries, restore both to the same T: the check can't tell a catalog newer than its
   registries.
3. **Check that versioning is still on** for every bucket of the pipeline, and its noncurrent versions kept, and
   leave the store as it is. Under the hipaa profile a stage won't start on a bucket without versioning
   (`store-versioning`); the lifecycle rule is yours to check.
4. **Restart the control APIs** on the restored database, then, on each stage, with `data.admin`, the check
   below. **If a stage was upgraded since T,** its current release is one the restored database never let in: its
   control pods answer `/readyz` with `503`, audit `control.version_held`, and refuse every call but
   `GET /version` (the AWS drill of 2026-12-02, INSTALL-AWS.md §7 step 3). Accept the current release on the
   restored database, once per stage, with the ticket as the reason: `version --accept`, run by the CLI in one of
   the stage's control pods (under the hipaa profile with `--break-glass <ticket>`, since the held pod's API
   can't be reached; `version` without it lists the releases the restored database let in, newest first). It is
   audited `stage.version_forced`; within a minute each control pod audits `control.version_matched`
   (`let_in_by` `accepted`) and serves, and at step 8 the same acceptance lets in the stage's workers. Since
   2026-12-02 (DESIGN.md (hi)); with a release before that, a control pod ignores an acceptance: deploy the
   control Deployments, and at step 8 the workers, from the release that ran at T, and upgrade again
   (UPGRADES.md §3) once the pipeline has caught up. A release from before 2026-12-02 doesn't bring back a
   table's metadata file itself either (below). The check:

   ```
   GET  /api/v1/restore/check
   ```

   It changes nothing, and refuses `400` while a lease the pipeline holds is live, the landing node's included (the
   AWS drill of 2026-12-14): stop the landing node too, with the stages' workers. It answers, for each table the stage
   writes, the files its metadata needs and whether they are there, the files nothing references, and, for the
   landing node, the newer metadata its tables will be brought forward to; then the control changes made since T
   that the database lacks, each KEK and whether it can be used, and `whole`. Names, counts and times only: no
   record or value. While files are missing it also says the KEKs the tables record can't be read: the repair
   clears that. Expect Iceberg's `Unclosed input stream` warning, with a stack, in the CLI's output when a
   table's metadata file is gone: it is harmless. Before repairing:
   - a table `unloadable`: its current metadata file is gone, as after an erasure made since T (§8). Its location
     is the catalog's row for the table (`metadata_location` in `iceberg_tables`, under the stage's catalog name);
     restore that object to its last version with the store's tools, and check again. The repair brings back the
     rest. **Expect this for every table, not only after an erasure:** each table keeps its last 100 metadata files
     and deletes older ones as it commits, so on a busy pipeline T's are gone minutes after T (the AWS drill of
     2026-12-01, INSTALL-AWS.md §7 step 3: five tables of six). The catalog is one `iceberg_tables` table, gold's
     under its own catalog name; read it with a stage's login, read-only. On S3 the object's current version is a
     delete marker over the one kept: deleting that marker (`aws s3api delete-object --version-id <the marker's>`)
     brings the file back as it was. Since 2026-12-02 (DESIGN.md (hh)) the check reports such a table
     `metadata-missing`, with that file among its `missing`, and the repair brings it back itself, from the
     store's versions, as it does the data files; the step by hand is for a release before that, or a file with no
     version left;
   - files `missing` on GCS or Azure Blob: the product brings back deleted files on S3 only; restore those with
     the store's tools, and check again. A file whose versions have expired can't be brought back: restore to a
     later T, or contact support;
   - `rivals` on the landing node: two newest metadata files of one table, both complete; contact support, who
     will help choose;
   - a KEK that can't be used: the key custodian enables it again (a re-key since T had it disabled, §6.1).
     A KEK destroyed since T, at the end of a contract (§8), can't be: that stage's control API and workers
     refuse to start ("KEK … is not usable"), and nothing of it can be read. Don't restore an erased pipeline; if
     it was, delete its schemas again (§8, step 5).
5. **Repair each stage,** with four eyes and the ticket:

   ```
   POST /api/v1/restore/repair   {"reason": "INC-1234 restore to T", "ticket": "INC-1234"}
   ```

   A second data admin approves it (`POST /api/v1/operations/{id}/approve`). It brings back from the store's
   versions every file the restored catalog needs that was deleted since; points the landing node's tables at their
   newest metadata, so no item landed since T is lost, and raises its leases' epochs to match; keeps every file
   nothing references, which are the work done since T and still PHI under the pipeline's keys, until step 9; asks
   again the purges made since T, so purged records stay purged, and marks again an erasure made since; and tries
   each KEK. Its result is the report of step 4: go on only when it says `"whole": true`.
6. **Make again what the repair reports `to-redo`:** each key rotation, re-key or retention change made since T
   (only the latest of each kind counts), once the stage is running. A stage erased since T is erased again and its
   pods refuse to start: ask `erase` again (§8) to drop its tables.
7. **Pause or resume** each stage as wanted: the report says whether it is paused as restored (pauses aren't kept in
   the store).
8. **Start the workers,** and resume KEDA. The stages do the work since T again, from the tables: the split
   stage splits each landed item it doesn't know, and each sender sends again the item ends it hadn't announced. A
   record stored in gold since T is stored again with the same record ID and version: tell the owners of gold's
   readers to take a record ID and version they have seen as a repeat. Watch `/status` and `/stuck` until every
   item is complete. With the default settings, this takes a while: the split stage takes an item without its message
   once it landed more than `sdh.landing.reconcile.grace` (10 minutes) ago, at runs `sdh.landing.reconcile.interval`
   (15 minutes) apart, so an item landed just before T may wait 25 minutes; the convert and transform stages first
   wait `sdh.reconcile.backlog-quiet` (15 minutes) for their queues, then use their own grace and interval
   (DEPLOYMENT.md, "Keeping items from being stranded"). Each stage's reconciler sends what it finds to the stage's
   own input, so its whole pool redoes it (since 2026-12-14, DESIGN.md (iy)). At size the redo is quick: on AWS
   (2026-12-20, 35,000 items, T 200 s into a 100-a-second load) every stage redid all but 2,657 items within about
   15 minutes of the resume. Those last items, whose ends the restore lost, are ended by the reconcilers one cycle
   at a time, about 15 a minute with a stage at one pod: they took 75 minutes more, and 68 on 2026-12-27. Since
   2026-12-28 an item's end is asked for as soon as its records are redone, which should about halve that (16
   minutes for 300 items on the sandbox); it hasn't been timed on AWS yet (KNOWN-GAPS.md §5). The
   pipeline's accounting shows them in progress until then; wait for the period to balance before step 9. A stage without its own input
   (`sdh.stage.reprocess` unset) redoes it one item at a time on its duties pod, which at size is slow: on AWS, about
   8 s an item at split, so a T with 20,000 items in flight would take about two days. Give every stage its own
   input before relying on a restore at size.
9. **Release the kept files** once the pipeline has caught up, with four eyes and the ticket:
   `POST /api/v1/restore/release`. Each stage's maintenance removes, at its next run, the files nothing references.
10. **Record the result** in the ticket: T, the counts each report gave, and how long each step took.

**The audit journal goes back to T with the database:** every event between T and the restore is then in the audit
archive (§3.4) and in the exported audit events (§2.7), no longer in the journal. Keep both for the review of the
incident, and run `audit-verify` on each stage after the restore: its chains check out as at T. `audit-verify
--archive` will report each chain written after T as `CHAIN_DELETED`, and chains open at T as `ARCHIVE_AHEAD`: the
restore took them out, as expected. Record their IDs in the ticket with T, so that a later review can tell them
from a real deletion; the archive keeps their entries for the rest of its retention.

The same through the CLI, in a pod of the stage's control API: `restore-check`, `restore-repair --ticket <ref>`
and `restore-release --ticket <ref>`; under the hipaa profile the CLI refuses the last two unless `cli-four-eyes` is
waived.

**What it gives:** no item that landed is lost, whatever T is, and work since T is done again exactly once. How
long it takes is the database's restore, then each stage's check (a walk of every table's files), then the
pipeline's catching up. Measured on AWS on 2026-12-14 with 35,000 items loaded and T in the middle of the load: the
database's restore 3 min 47 s; the checks about a minute for all four stages; the repairs, each in a one-off pod, landing
52 s, convert 46 s, transform 28 s, split 10 min 12 s (38,000 files); the redo of the work since T, then serial, about 8
s an item (step 8; since DESIGN.md (iy) the stages' pools share it). Measured again the same day (DESIGN.md (ja)): the
restore 2 min 21 s, checks and repairs 13 minutes, split's redo of 35,000 items under 20 minutes; convert's and
transform's redo about 20 items a minute, not yet fit for a restore at size.
Measured again on 2026-12-20 (DESIGN.md (jh)), with a split pod force-killed mid-load: the restore 3 min 24 s; the
checks 1 min 26 s; the repairs landing 52 s, convert 48 s, transform 84 s, split 8 min 37 s (about 10,400 files);
the resume 2 min 46 s, 20 minutes from the stop to the resume in all; the redo of all but 2,657 items about 15
minutes, and those last items 75 minutes more; nothing lost, and the pipeline's accounting balanced at every hop
after it. Measured again on 2026-12-27 with privacy on (PERFORMANCE.md §17): the restore 6 min 56 s, from a base backup
3 h 13 min older than T; the checks 39 s; the repairs 3 min 49 s in all, split's 64 s; the resume 6 min 18 s, over 3
minutes of it waiting for nodes; 17 min 43 s from the stop to the resume in all. Take the RTO from your own drill: it
grows with the log since the last base backup, with the files in the tables, and with what was in flight at T. Tables
made before DESIGN.md (kz) take longer to check, as every data file is opened: about 9 minutes for split's 28,500 files.

**Before an upgrade, repair and finish first.** A new release of a stage that changes how it works doesn't start while
the old one has unfinished items (`stage.version_blocked`). If a table is missing a file (`restore-check` says `NOT
whole`), repair it and let the stuck items end on the old release, then upgrade.

**The lockbox after a restore** (LOCKBOX.md §6.11, built 2026-12-22; PRIVACY-RUNBOOK.md §9): the restrictions register, its override
grants and the consent feed's ledger are in the database, so they go back to T with it. Every change to them is also
kept in the transform stage's control log in the store, so the transform stage's `restore-check` reports those the
database lacks and `restore-repair` puts them back: restrictions added, changed or withdrawn since T, each one's
first pass run; grants rejected, revoked, expired or reviewed since T. For the operator:

1. **Before the database is restored, stop every application that reads gold** (§2.5), and start them again only
   after the transform stage's repair reports it `whole`. Until then the register is as at T, and a restriction made
   since isn't applied.
2. **Grants asked for or approved since T are not made again** (`not-regranted` in the report): ask for any still
   needed again.
3. **A `diverged` restriction** (the database holds that version with another Consent, which only a change made
   between the database's restore and the repair could do): compare the two in the audit archive and take the right
   one again with `restriction-add`; the stage isn't `whole` until then.
4. **A label waiver since T is gone:** the stage won't start until it is given again.

Record each step in the ticket with T.

### Other losses

| Loss | What to do |
|---|---|
| Objects deleted from the store, the database whole | Steps 1 and 4 to 9 above, without restoring the database, the landing node stopped with the workers so the check can run (the AWS drill of 2026-12-14: six data files deleted by hand from three tables, each named by the check and brought back by the repair): the repair brings back each deleted file the catalog needs from its versions. An overwritten object is restored to its last good version with the store's tools. |
| A region | In a region inside your data boundary: the database from its cross-region copy, the store's replica and multi-region keys, then the steps above in the other region. The replica must be reached under the bucket names the catalog holds, since it names each file by its full path: on AWS, through a Multi-Region Access Point (§7.3, "A region on AWS"). Plan this before you need it; it is untried, and the `store-versioning` check doesn't yet follow the access point. Items landed within the replication's lag whose intake was in the lost region may be lost. |
| The audit archive's store, for a while | Nothing is lost: each stage keeps journaling into the database and copies what it missed once the store answers again; `SdhAuditArchiveBehind` pages after 10 minutes. Don't prune (`audit-prune` refuses what isn't copied), and run `audit-verify --archive` once it has caught up. |
| Kafka | Make the topics again and start the stages: the reconcilers rebuild what was in flight. |
| A KEK destroyed | Nothing under it can be read again. Keys are never deleted while a backup needs them (§8). |

**Test a restore once a year,** and after each upgrade that changes a table or the registries, and record the
result. `scripts/harness.sh testcontainers restore` runs the steps above on a throwaway pipeline.

### Self-hosted stores

The steps above assume a cloud's managed services, which do most of the backing up. Where the pipeline runs on
stores you operate yourself (on premises, or your own clusters in a cloud), the same three things must be
recoverable, and recoverable together: the object store, the database, and the keys. Losing any one of them loses
the pipeline. What follows is guidance, not a tested procedure: the product's restore has been run on the
sandbox's SeaweedFS, Postgres and Vault (DESIGN.md §18, revision (fl)), but not their backups to another site.
Choose your own tools; the ones named are examples.

**The object store (SeaweedFS, the only S3-compatible store the product is tested with).**
- **Turn versioning on in every pipeline bucket** before the pipeline writes to it, with S3 `PutBucketVersioning`
  through SeaweedFS's S3 gateway. Under the `hipaa` profile the stages refuse a bucket that doesn't keep versions
  (`store-versioning`, step 3 above), and the repair (step 5) brings files back from versions through the S3
  API, as on S3.
- **Object Lock can only be turned on when the bucket is made** (it turns versioning on with it). Decide before
  the first write; an existing bucket's data must be copied to a new one to get it. The audit archive's bucket
  must have it (§3.4): SeaweedFS accepts a bucket made with Object Lock through its S3 gateway (tried 2026-12-14,
  DESIGN.md (jc)); whether it refuses deletes before the retention ends, as S3 does, is untried, so test that
  before relying on it, and keep the archive's copy at another site under a lock you have tested.
- **Plan the expiry of noncurrent versions** as above: SeaweedFS stores every version a compaction or snapshot
  expiry deletes until a lifecycle rule or your own job removes it. Check what your SeaweedFS version's lifecycle
  rules support before relying on them.
- **Replication within a cluster is not a backup.** Volume replication (for example `-defaultReplication=010`,
  a copy on another rack) survives a lost disk or server; a delete, an overwrite or a lost site reaches every
  copy.
- **Copy to another site** with `weed filer.backup` (continuous, to another SeaweedFS or a cloud bucket) or
  `weed filer.sync` (active-passive to a second cluster). **Test whether the copy keeps versions, delete markers
  and locks:** their documentation doesn't say, and a copy that keeps only the current objects can't restore a
  file the catalog still names after a delete.
- **Run it with durable writes.** With its defaults SeaweedFS can lose its last acknowledged writes in a host
  crash, while Postgres keeps them, so the catalog can name files the store no longer has (SANDBOX.md, "Object
  storage can lose its last writes"). Use replicated volumes on disks that survive a power loss, and run the
  check (step 4 above) after any crash of the store's hosts.

**The database (Postgres you run).**
- **Point-in-time recovery needs two things:** regular base backups (daily or weekly) and every WAL segment since,
  archived as it fills. pgBackRest, Barman and WAL-G do both; on Kubernetes, an operator such as CloudNativePG
  runs one of them for you.
- **Keep the archive in another failure domain:** another site or a cloud bucket, never the database's own disk or
  cluster, and write-once where the target allows (as above, under "Protecting the backups").
- **Watch it:** alert when the archive falls behind (`pg_stat_archiver`'s `failed_count`, the age of
  `last_archived_time`) or a base backup is missed; a gap in the WAL ends the window at the gap. Check each
  backup with the tool's own verify (`pgbackrest verify`, `barman check`).
- **A streaming replica is not a backup:** it takes a dropped table or a bad migration within a second. It
  shortens the outage when a server is lost; the archive is what restores to an earlier point.
- **Restore the whole database to one time T,** as step 2 above: the catalog, the registries and the leases are
  in one database so that they agree, and a restore of some of them alone breaks that.

**The keys (Vault Transit).**
- **Vault's storage holds every KEK and signing key.** Lose it and every landed item, every record and every
  backup of them can't be decrypted again (the last row of "Other losses"). It needs a backup as much as the data
  does, and to be restorable at the second site before the data is any use there.
- **Take snapshots off the cluster:** `vault operator raft snapshot save` with integrated storage, on a schedule
  (Vault Enterprise can schedule them itself, to a cloud bucket or a local path), kept in another site and
  write-once where the target allows. The snapshot is encrypted by Vault's own keys, but treat it as
  sensitive. Back up the server's configuration with it, and keep any token or TLS key in that configuration
  as a secret.
- **The unseal (or recovery) keys** are what open a restored Vault. Give the shares to named custodians, keep
  them apart from the snapshots, and record who holds each. A snapshot without them, or an auto-unseal KMS key
  that has been deleted, can't be opened.
- **Keep snapshots as long as any backup encrypted under their keys:** Transit keys deleted later are still in
  older snapshots. That is what makes a restore possible, and why destroying a key means destroying those
  snapshots too ([security/RETENTION.md](security/RETENTION.md) §4).
- **Test a restore** to a new cluster (`vault operator raft snapshot restore -force`, then unseal), and check that
  a stage can unwrap with the restored keys. Snapshots don't replace a highly available cluster; Vault
  Enterprise's disaster-recovery replication is the alternative to restoring from them.
- With another KMS, its own backup and replication apply; a hardware security module's keys need its
  vendor's backup procedure.

**Choosing the RPO and RTO.** What you can lose and how long you can be down are yours to set, in the contingency
plan; the pipeline decides what each costs.
- **The RPO** for a lost database is nothing landed ("What it gives", above), whatever the restore point. For
  a lost site it is the longest lag of the copies to the other site: the store's (`filer.backup` or
  `filer.sync`), the WAL archive's (`archive_timeout` bounds a quiet database's), and the key snapshots'
  interval. A key made or rotated since the last snapshot is lost with everything under it, so take a snapshot
  after each rotation.
- **The RTO** is the time to bring the store, the database and Vault up at the site, then the restore of steps 1
  to 10: the database's replay of WAL since its base backup, each stage's check (a walk of every table's files),
  and the pipeline's catching up. None of these has been measured at size (DESIGN.md §18.8; HIPAA.md §11.4, A3):
  time your own drill and set the RTO from it.

**A second site.** Keep at least three copies, on two kinds of media or systems, one of them off site (the
"3-2-1" rule), for each of the three. The second site needs all of them from about the same time: the store's
copy, a base backup and the WAL since it, and a Vault snapshot no older than the newest key. Bring Vault back
first, then the store and the database, then steps 1 to 10. Rehearse it at least once a year, as above, and
record what it took.

### 7.1 Pausing and draining a stage (§ 164.308(a)(7)(ii)(C))

Pause a stage to keep it from taking new work while something is wrong downstream, during maintenance, or before
an upgrade. A pause is kept in the database, so pods that restart or are added stay paused until someone resumes.
What a pod had already taken finishes and is stored, and nothing is dropped. Messages wait on the broker; a landing
node lists nothing and answers pushes `503` with `Retry-After`, so senders try again later.

Through the control API, with `pipeline.operate`:

```
POST /api/v1/pause      {"reason": "INC-1234 FHIR server down"}
GET  /api/v1/control-state
POST /api/v1/resume     {"reason": "INC-1234 resolved"}
```

Each action needs an `Idempotency-Key`. The same through the CLI, run in the stage's pod:

```
pause < reason.txt
control-state
resume
```

Before stopping the split, convert or transform stage, drain it: `POST /api/v1/drain` (or `drain` in the CLI)
pauses it, then its operation record is `done` once no pod holds a claim. The CLI waits up to `--wait` minutes (10)
and exits 1 if the stage isn't drained by then. The stage stays paused after a drain: resume it once the work is
done. **To change a stage's version, pause the stage before it instead,** and let this one empty its queue: a
paused convert or transform stage leaves an item's queued records where they are, so its new pods stay held
until it is resumed ([security/UPGRADES.md](security/UPGRADES.md) §3).

KEDA keeps adding pods while a paused stage's backlog grows, and the control API can't stop it. While a stage is
paused for longer than a few minutes, the platform administrator pauses its autoscaling too
(`kubectl annotate scaledobject <stage> autoscaling.keda.sh/paused="true"`), and removes the annotation after
the resume. Otherwise the stage grows to its maximum pods, all idle.

Each pause and resume is audited (`sdh.audit.control.pause`, `.resume`, or `sdh.audit.admin.*` from the CLI),
with who and the reason, and each pod records when it paused and resumed (`stage.paused`, `stage.resumed`).

### 7.2 Watching the database's capacity (§ 164.308(a)(7)(ii)(B), § 164.312(c)(1))

A database whose storage fills stops taking writes: Postgres stops when it can't write its WAL. The stages then
fail and retry, as in a database outage. Nothing landed is lost, but nothing moves until there is room again, and
the audit journal waits too. The product doesn't watch the database's storage: that is the platform team's.
WAL archiving makes it likelier: if the archive can't be written, Postgres keeps every segment until it can, and
they fill the same storage.

Monitor, and alert on:

| What | Where | Alert |
|---|---|---|
| Free storage | The volume's free bytes (the node exporter or kubelet volume stats); RDS `FreeStorageSpace`; Cloud SQL `disk/utilization`; Azure `storage_percent` | Warn at 25% free, page at 10%, and on a fall that would fill it within a day |
| WAL kept back | `pg_wal`'s size (`pg_ls_waldir()`), and WAL kept for replication slots (`pg_replication_slots`) | More than a few times `max_wal_size` |
| The archive | `pg_stat_archiver`: `failed_count` rising, `last_failed_time`, and `last_archived_time` older than `archive_timeout` plus a few minutes | Any failure that lasts; no archive for 15 minutes while the pipeline runs |
| Base backups | The newest base backup's time, in the backup store | Older than your schedule allows |
| Growth | Each pipeline database's size (`pg_database_size`) over weeks: registries and the journal grow with every item until retention trims them (§8) | Its forecast, to size the storage ahead |

Then:
- **Leave room:** size the storage for the database, plus the WAL a day's archive outage would keep, plus a
  base backup if it is made on the same storage. Turn on storage autoscaling on a managed database (RDS storage
  autoscaling, Cloud SQL automatic storage increase, Azure storage autogrow), with a ceiling.
- **Hold writes before it fills,** if you can: making the database read-only (`default_transaction_read_only`)
  below a threshold stops the WAL growing, and the stages wait as in an outage; it is easier to recover from than
  a full volume. The AWS PoC does this with a sidecar (AWS-POC.md §8.1); on a managed database, autoscaling and the
  alerts above take its place.
- **When it alerts:** find what is taking the space (an archive that can't be written, a replication slot no one
  reads, a base backup left behind, or growth), fix that, and only then add storage. Don't delete WAL by hand:
  segments not yet archived are restore points lost.
- **Review** the capacity with the weekly checks (§3), and record each review.

### 7.3 Keeping the keys, and moving a pipeline (§ 164.308(a)(7), § 164.312(a)(2)(iv))

> **Warning: losing a key loses the data, for good.** Everything the pipeline stores is encrypted under KEKs held
> in your KMS: bronze, silver and gold, every version and every backup. The product keeps no copy of any KEK, and
> neither does the vendor. A KEK that is deleted, that a key policy locks everyone out of, or that goes with its
> KMS (a closed cloud account, a lost Vault) leaves everything under it unreadable, and no one can recover it.
> Before you delete or disable a key, or move or close a store, a database, a KMS or a cloud account, read this
> section.

**The keys that can't be made again.** Each is needed for as long as anything encrypted, signed or checked with it
is kept, backups included:

| Key | Lose it and | Keep it until |
|---|---|---|
| Each stage's KEK, and every KEK a re-key retired | everything stored under it can't be read: tables, versions, backups | the last backup under it has expired, and nothing is left under it (`GET /keys` on every stage) |
| The ID keys (stored wrapped in a table property, under the KEK) | lost with the KEK; they can never be replaced (KEYS.md §2), so record IDs and deduplication break even for data you still hold | as the KEK |
| Vault's storage and its unseal or recovery keys, where Vault Transit holds the KEKs | every KEK in it | as the KEKs (§7, "Self-hosted stores") |
| An auto-unseal key, where Vault unseals with a cloud KMS | Vault itself, and every KEK in it | as Vault |
| Each stage's signing key's **public** half, after the key is replaced | `audit-verify` of the journal it sealed, and checks of the erasure certificates it signed | as the audit archive: six years (§3.3) |
| The operators' private keys | the results sealed to them, which were meant to be short-lived | the person leaves (§8) |

**How a key gets lost without anyone deleting it:**
- **A key policy that locks everyone out.** On AWS KMS, a key policy that grants no one `kms:PutKeyPolicy` can't be
  changed again without AWS Support, not even by the account's root user. Never bypass KMS's lockout safety
  check; the PoC's deployer is denied it (deploy/aws/iam/README.md).
- **A closed account, project or subscription.** Closing an AWS account, shutting down a Google Cloud project or
  cancelling an Azure subscription ends its keys after the provider's grace period, whatever their own deletion
  settings say. Re-key everything, backups included, to keys in another account first (below).
- **A KMS left unbacked-up:** Vault, or a hardware security module, whose storage is lost (§7, "Self-hosted
  stores").
- **A scheduled deletion nobody watched.** AWS keeps a key for 7 to 30 days after `ScheduleKeyDeletion`, Google
  Cloud a destroyed version for its `destroy_scheduled_duration`, Azure a deleted key for its soft-delete period;
  then it is gone. Alert on these calls (§7, "Protecting the backups") and on a key's state changing.

**Before disabling or deleting any KEK, the custodians check, in the ticket:**
1. `GET /keys` on every stage that used it shows nothing under it, and the last re-key from it ended over an hour
   ago (§6.1).
2. Every backup made while anything was under it has expired: the database's recovery window, the store's
   noncurrent versions, any off-site or snapshot copy, Vault snapshots included.
3. Nothing the covered entity must keep or get back is still under it: the export at the end of a contract (§8)
   is complete, and the receiving party has confirmed it can read what it got.
4. Disable it first, and keep it disabled, not deleted, until 1 to 3 have been true for a full recovery window.
   A disabled key can be enabled again; a deleted one can't.

The one deliberate exception is the cryptographic erase at the end of a contract (§8), whose whole point is that
nothing can be read again. Do it last, after the export.

**Moving a pipeline.** The pipeline's three parts move together, paused and drained (§7.1), and its keys move
last, after everything is re-keyed:

| Moving | How | Watch for |
|---|---|---|
| **To a new KEK in the same KMS provider** (another key, account or region) | Rotate and re-key, as §6.1, with the new key granted to the stage and its readers; then the checklist above for the old one | A KEK in another account or region has not been tried with the re-key; try it on a throwaway pipeline first |
| **To another KMS provider** (AWS KMS to Vault, say) | **Not supported:** a stage wraps with one provider (`sdh.crypto.wrap-provider`), so a re-key can't cross providers | Keep the old provider, and its keys, for as long as anything is under them |
| **The database** (another server, a managed service, a major version) | Pause and drain every stage; a full dump and restore, or the provider's own migration; point the stages at it; then `restore-check` on each (§7, step 4) | The database and the store must be from the same moment: move it with every stage paused, and keep the old one until the check passes |
| **The object store, to another region on AWS** | Through a Multi-Region Access Point, below: the tables keep their paths | Untried; the restore repair can't list versions through the access point |
| **The object store** (another bucket, store or cloud) | **Not supported yet:** Iceberg's catalog and metadata name each file by its full path, bucket included, so tables copied to another bucket aren't found at the new name. A `relocate` command is planned (below) | Keep the same endpoint name and bucket names at the new store, where it allows that (a self-hosted store behind the same DNS name); otherwise ask the vendor |
| **To another cloud account** | The three rows above, in order: database, store, then the keys re-keyed into the new account | Close the old account only after the checklist above passes for every key in it |

**Check the place against your data boundary first** (§7, "Choose the recovery region inside your data boundary"):
moving a pipeline, or a copy of it, to another region, account or cloud moves the data.

A copy of a pipeline's data elsewhere (a store replica, a database copy, a backup taken off site) is still under
the same KEKs. It is only as recoverable as those keys are where you would restore it: grant them, or replicate
them (multi-Region keys, Vault snapshots), to every place you might restore to.

**A region on AWS.** S3 bucket names are global, so a bucket in another region always has another name, and a plain
copy leaves every path in the catalog pointing at the old bucket. The way round it is to leave the paths alone and
change where they lead:
1. Replicate each pipeline bucket to a bucket in the other region, itself inside your data boundary, with S3 Cross-
   Region Replication, **both ways**, with delete markers and replica modifications replicated, so that whichever
   region is live, the other gets its writes, deletions and versions.
2. Put a Multi-Region Access Point in front of each pair, with failover controls (one region active, the other
   passive), and the multi-Region KEKs (above) in both.
3. In each stage's catalog properties, map each bucket name to its access point:
   `s3.access-points.<bucket>: <access point ARN>`, and `s3.use-arn-region-enabled: true`. The stages pass these
   to Iceberg's S3FileIO as they are, so the tables' files are reached through the access point under their old
   names.
4. To fail over, shift the access point's traffic to the other region, bring up the database there (§7,
   "Other losses"), and start the stages.

**The `store-versioning` check** follows the mapping (DESIGN.md (ge)): a Multi-Region Access Point accepts neither
`GetBucketVersioning` nor `ListObjectVersions` (AWS's list of the operations it takes), so the check finds the
buckets behind it through S3 Control and asks each, active and passive, in its own region. Each stage then needs
`s3:GetMultiRegionAccessPointRoutes` on the access point (`s3:GetAccessPoint` for a single-region one) and
`s3:GetBucketVersioning` on every bucket behind it. The routes are asked of the five regions that answer for them
in turn (US West (Oregon), US East (N. Virginia), Europe (Ireland), Asia Pacific (Sydney) and (Tokyo)), so one
region's loss doesn't stop it.

**Not yet tried.** The check against a real access point, and a failover, are for the AWS session (KNOWN-GAPS.md
§6). One thing is known to fail: the restore repair lists object versions through the FileIO, and a Multi-Region
Access Point doesn't accept `ListObjectVersions`, so a restore repair through one fails: the tables' paths name the
first region's bucket, which only the access point reaches. Until the repair lists versions in the live region's
bucket itself (KNOWN-GAPS.md §5), a restore that needs repair after a failover is the vendor's to help with.

**Another bucket, store or cloud (planned).** A move to a place with other names needs each table's metadata
rewritten with the new paths. The plan is a `relocate` command on each stage, in pipeline order, with four eyes:
pause and drain the stage; rewrite each table's metadata with Iceberg's own path rewrite (`RewriteTablePathUtil`,
in the library the stages already use), which also lists the files to copy; copy them with the store's tools or
the command; point the catalog and the stage's `warehouse` at the new place; `restore-check`; resume. Nothing is
encrypted again: a chunk's encryption binds its item, record and chunk, not its path. Until it is built, ask the
vendor. Whichever way a store moves:
- **Old versions don't move.** The new bucket starts with no history, so the database's point-in-time window
  starts again at the move: keep the old bucket, its versions and its keys for a full recovery window.
- **A move to another cloud is usually a move to another KMS provider too**, which a re-key can't do yet (above).

## 8. Retention, disposal and end of contract (§ 164.310(d), § 164.504(e)(2)(ii)(J))

What each removal deletes, what it leaves (versions, backups, topics, delivered copies) and how destroying the
keys ends the rest is [security/RETENTION.md](security/RETENTION.md) (D9); the steps are here.

- **Retention** is off by default; each table keeps rows forever until a period is set (DESIGN §8.4, §5.3.13). The
  security official sets it from state law and contracts. Retention deletes whole days and their files, audited.
  - Before real PHI, set the bounds a law or contract allows on every stage:
    `sdh.maintenance.retention-bounds.minimum` and `.maximum` (a maximum forbids keeping rows forever). A setting
    outside them refuses startup.
  - A data admin (`data.admin`) reads it with `GET /retention` and sets it with `PUT /retention` (`days`, or
    `forever`), per stage, within the bounds. It takes effect at the stage's next maintenance run, which removes
    older rows for good: check `days` against the contract before sending. Audited with `sdh.retention`.
- **Purging one item** (an individual's request the covered entity has granted, or data sent in error):
  1. Find the item's ID (§4.1) and open a ticket.
  2. At the landing node, a data admin asks `POST /items/{itemId}/purge` with the ticket and a reason; a second
     data admin approves it (§5's flow). The stages after it that read the landing node's purges
     (`sdh.maintenance.purges-from`, as `deploy/reference/` sets it) take it up (`data.purge_adopted`); ask any
     other stage the item passed through yourself.
  3. The stage's maintenance rewrites each file holding the item's rows without them and deletes the old files,
     then deletes its corrections. `GET /purges` shows each purge's state; the operation's record ends `done`
     only once no table holds a row of the item, audited as `data.purged`.
     An item purged before its accounting period closes shows in that period's report as `purged`, not as lost: it
     isn't an exception. The period stays open while the purge is under way. If the purge ends `failed`, its records
     show as unexplained until you ask for it again and it is done.
  4. Kept: the item's failures (codes and states, without operators' reasons), the landing ledger (sizes and keyed
     digests, without the item's SHA-256), the registry's IDs and the audit journal. Copies already delivered (a FHIR server, a reader's store) are the receiver's to purge.
- **Audit journal:** §3.3; its archive, §3.4.
- **The lockbox's register** (at the transform stage, where `sdh.crypto.keys.restrictions-kek` is set): keep each
  restriction, withdrawn ones too, for as long as any record it covers, and then as long as the audit journal
  (LOCKBOX.md §6.9). Retention of the tables doesn't reach it. A purge removes the register's rows for the purged
  item's records once its files are rewritten (counted in `data.purged`); the restriction itself stays.
- **End of contract, or a pipeline retired:**
  1. Export what the covered entity must get back, through its readers.
  2. Run `audit-verify --archive` on every stage, and keep the result. The audit archive stays, locked, to the end
     of its period, and is handed to whoever the contract names (§3.4, "Retiring the pipeline"); `audit-export`
     everything too if the covered entity wants a copy of its own.
  3. Pause every stage (§7.1), and drain those that drain. Then, at each stage, a data admin asks `POST /erase`
     with the ticket and a reason, and a second approves it. It is refused until the stage is paused and settled.
     The stage's tables are dropped with their files, its database rows with wrapped keys are deleted, and its
     pods refuse to start from then on. Keep the result: an erasure certificate, a JWS signed with the stage's
     key (check it with its public key), listing the tables, objects and rows removed, the KEKs and signing key,
     and the journal's last heads.
     It leaves the stage's control log (`_control/` beside its tables: operation IDs, item IDs, tickets,
     principals and times, no PHI), so that a restore of the database to before the erasure erases again (§7);
     step 5 deletes it with the buckets.
  4. First export every stage's public signing keys, current and retired, and keep them with the audit archive
     (§3.4). Then the key custodians schedule deletion of the KEKs and signing keys each certificate names, its
     `retiredKeks`
     too, and any other KEK the key register lists for the pipeline (two people), only once the covered entity has
     confirmed it can read the export of step 1 (§7.3).
     Everything the pipeline stored, backups included, becomes unreadable: a cryptographic erase.
     The platform administrator destroys the stages' inbox key pairs and their passphrases, and the data
     consumer owner the gold readers' key pair, which open what is left on the broker's topics
     ([security/KEYS.md](security/KEYS.md) §7).
     **Also the lockbox's and the access log's keys,** `restrictions-kek` and `access-subjects-kek`, where they
     were set: the transform stage's erasure deletes the register's rows and the consent feed's sealed files and
     names `restrictions-kek` in its certificate; destroying the key makes the copies in backups and the control
     log unreadable. The consent system's signing key is the custodian's to retire.
  5. The platform administrator deletes the buckets, the Postgres schemas and the topics, and records the
     provider's media destruction terms (NIST SP 800-88). Not the audit archive's bucket: its lock keeps it to the
     end of its period, and the lifecycle rule removes its copies then.
- **Operator key pairs** are revoked when a person leaves: the security official removes the fingerprint from the
  register, and sealed files on that person's workstation are destroyed.

## 9. Support and diagnostics

Support never needs PHI. What a support case needs comes from five queries on each stage's control API, all
`pipeline.view`, also on the CLI (`health`, `settings`, `compliance`, `locations`, `support-bundle`):

- `GET /health`: whether the control pod reaches the database, the store, the KMS, each broker and the
  collector, each in 10 seconds, with the failure's class when not.
- `GET /settings`: the settings in force, each password, token, key, JAAS configuration and URI user information
  replaced by `<redacted>`.
- `GET /compliance`: the profile's outcome, with each waiver and its reason, and the data boundary, or that none is
  set.
- `GET /locations`: where the whole pipeline's data is, from any one stage: each destination's region or country, who
  said so, how it stands to the data boundary and what goes there; whether every stage has the same boundary; and what
  the product can't see ([CONFIGURATION.md](security/CONFIGURATION.md) §1.1). It names hosts, buckets and keys.
- `GET /support-bundle`: all of these as one JSON document, with the build, the control state, the stage's
  status and its last 50 operations (who and when, no parameters or reasons). It holds IDs, counts, codes and
  settings, and no document content.

Before a bundle leaves the organization:
1. Ask for it per stage, as the person who opens the case; the request is audited with the caller.
2. Read it, or run it through the organization's DLP check: secrets are removed by name and by form, so a secret
   kept under an unusual setting name could remain. Remove anything that should not go.
3. Send it over the channel the support agreement names, and record the case in the ticket.

A support engineer of the vendor is never given a role on the API, nor a sealing key, except as a debugger in a
debug case the buyer has decided needs them, as access-based support under a BAA ([SUPPORT-AND-DEBUG-ROLES.md](security/SUPPORT-AND-DEBUG-ROLES.md)
§4).

**Diagnosing a record without its content:** `shape` (`data.shape`, on the convert and transform stages) gives a
failed record's structure and the forms of its values, every value masked, sealed to the caller's key
([DEBUG-ACCESS.md](DEBUG-ACCESS.md) §5.1, §13.1). It is how a record that breaks a stage is diagnosed first, before
anyone needs `export`. For a record mapped wrongly without failing, `coverage` (`data.shape`, the transform stage)
maps an item's records again, storing nothing, and says which input paths were read, where their values went, and
what the output holds, no value shown (§13.2). Both can still be PHI: keep what they give inside the organization,
and don't add it to a support case. For the vendor's support they leave only in their export form, tier 0x
(`exportForm`; DEBUG-ACCESS.md §5.2, §13.15): refused until the privacy official has signed the form off and its
reference is set as `sdh.control.debug.export-sign-off`, then carrying that reference, audited
(`sdh.tier=0x`, `sdh.sign_off`); read it or put it through DLP before it is sent, as the sign-off says
([agreements/TIER-0X-SIGN-OFF.md](agreements/TIER-0X-SIGN-OFF.md), a draft for counsel). A record
with a restrictive security label is refused. For a pattern across many items, both take a span instead (`--from`,
`--to`, at most 31 days) and sum it, leaving out what fewer than 11 records or items have (§13.3). To start from a
reader's report, `find-items` (`data.shape`) gives the records naming a patient, or holding a FHIR resource, by item
and record number, sealed. Run it for a reported fault only: which items name a patient is PHI.

**Debug cases** ([DEBUG-ACCESS.md](DEBUG-ACCESS.md) §6, §7, §13.4; who holds which role,
[SUPPORT-AND-DEBUG-ROLES.md](security/SUPPORT-AND-DEBUG-ROLES.md)) are where access beyond tier 0 is given: a
grantee with `phi.debug` reads, under an active grant, each stage's forms of an item with `lineage`, at tier 1
(codes only) or tier 2 (as stored), sealed to their key, each read recorded under the grant (DEBUG-ACCESS.md §13.6),
and, under a tier 2 grant, the transform stage's `replay`: the item's records mapped again in the control API's pod
with a full trace, sealed, and with an unsigned set under a fix check's grant to try a fix on the real records
before it is signed, the set's digest audited (§13.9). A record with a restrictive security label is read this way
too. The security
official, or a delegate with `debug.approve`:
1. **Approves each case** opened with `debug.request`: its ticket, reason and items (at most 100). Nobody approves
   their own.
2. **Approves each grant**: one person, one tier, one phase, 8 hours unless asked, 24 at most; a tier 2 grant by
   someone other than who asked for it. Whoever approves in a case can't later hold a grant in it.
3. **Reviews each open case** at least every `sdh.control.debug.review` (30 days at most; shorter to match the
   buyer's service levels): `POST /debug-cases/{id}/review`. A case whose review is overdue gives no grant
   (`debug.case_review_overdue`).
4. **Attests each ended grant that read something**, after checking its grantee deleted their copies, as for a
   break-glass result (§5): `POST .../grants/{id}/attest`. The case can't close until each is attested.
5. **Waives `debug-separate-verifier`** for a case only where the buyer has no second qualified person, with the
   reason; the waiver is in the case's summary.
6. **Closes the case** once the signed fix is deployed and the buyer's verifier has done the final test: a holder
   of `debug.approve`, which may be the verifier, never whoever diagnosed or checked the fix. Attach the summary
   (`GET /debug-cases/{id}`) to the ticket: it lists every grant, read, attestation and waiver, for the accounting
   of disclosures where the vendor was a grantee.

### 9.1 A debug case, step by step

For a record a stage fails, or maps wrongly, that tier 0 can't explain. Each step is a control API call, through
any stage's control API (a case and the sealing keys are the pipeline's), or a person's decision; nobody has more
than tier 0 between grants ([DEBUG-ACCESS.md](DEBUG-ACCESS.md) §7.1). The harness's `debug` scenario runs it on the
split and convert stages at each of its levels, and `scripts/sandbox.sh debug-access-check` on the transform stage
with the replay (§13.10, §13.11).

1. **Tier 0 first** (`data.shape`, no case): `shape` of the failed record, or `coverage` of the item mapped wrongly;
   `find-items` to go from a reader's report to the items. Stop here if it explains the fault.
2. **The debugger opens a case** (`debug.request`): `POST /debug-cases` with the ticket, the reason, the stages and
   the items (at most 100). A sealing key of their own is registered first, by a `keys.admin` holder (§2.3).
3. **An approver approves it** (`debug.approve`, not the opener): `POST /debug-cases/{id}/approve`.
4. **Diagnose:** the debugger asks for a grant, `POST /debug-cases/{id}/grants` with tier 1 (codes only) unless
   values must be seen, phase `diagnose`, and the fewest hours that will do; another approver approves it. Where the
   pipeline has a data boundary, the request says where the debugger will read from (`granteeLocation`), and what
   allows it if that is outside (`locationBasis`); the approver checks both. Under it,
   `lineage` at each stage the case names gives the item's forms, and at tier 2 the transform stage's `replay` maps
   the records again with every call and value traced. Everything comes sealed to the debugger's key: open it on
   their own machine, keep it there, and nowhere else.
5. **End the grant** as soon as it has served: the approver revokes it (`.../grants/{id}/revoke`), the debugger
   deletes every copy of what was read, and the approver attests that (`.../grants/{id}/attest`). One grant a person
   at a time in a case: a next phase's grant is asked for only once this one has ended.
6. **Reproduce and fix with no access:** from what was read, the debugger writes a synthetic document showing the
   fault; the developer fixes the WSTL set against it.
7. **Check the fix on the real records** before it is signed: a tier 2 grant, phase `fix-check`, for the debugger,
   and `replay` with the unsigned set (`set`, its `.tar.gz`, base64). The set is used for that call only; its digest
   is audited. End the grant as in step 5.
8. **Sign, release, deploy, reprocess** through the usual release ([security/UPGRADES.md](security/UPGRADES.md)); no grant.
9. **The final test is the verifier's,** a person who held no diagnose or fix-check grant in the case: `coverage`
   at tier 0 first; a `verify` grant (tier 1 unless values must be seen) only if it isn't enough. End it as in
   step 5. Where the buyer has no second qualified person, the security official waives
   `debug-separate-verifier` for this case, with the reason, before the verifier's grant is asked for.
10. **Close the case** (`POST /debug-cases/{id}/close`, `debug.approve`; item 6 above): refused while a grant's
    reads are unattested (`409`). Attach the summary to the ticket.

What each refusal means: `403 no-active-grant` (no active grant naming the caller, of the tier, in an open case
naming the stage and covering the item; or, for an unsigned set, not a fix check's), `403 not-for-yourself` (an
approval of one's own case or grant), `403 separation-of-duties` (an approver asking for a grant, or someone who
approved in the case), `403 separate-verifier` (the debugger asking to verify), `409 grant-pending` (a grant of
that person's still waiting or active in the case), `409 attestation-owed` (a close before every read is attested).

The whole path, from a reported problem to a verified fix in service, stage by stage and for the transform stage
in detail, is [DATA-FAULT-RUNBOOK.md](DATA-FAULT-RUNBOOK.md).

## 10. What stays the customer's, with no product feature

BAAs or MOUs with every provider (cloud, KMS, broker, SIEM); the risk analysis and risk management; a named security
official; workforce policies, training and sanctions; MFA and access reviews; the reviews in §3; the incident
response plan and breach notices (in Canada, §6.2); contingency plans and their tests; the retention periods;
responses to individuals' requests; the penetration test and its fixes (§11); evaluating again after each
operational change, such as a new intake or WSTL set, with its change ticket (security/UPGRADES.md §3.4, §3.5);
deciding whether the clearinghouse and Part 2 rules apply (HIPAA.md §1, §4.5); and keeping this documentation for 6
years from when it was last in effect (§ 164.316(b)(2)(i)).

## 11. Penetration testing: the customer's, and what to secure first

Where the test falls in setting up an environment, its scope, rules of engagement and retest, are
[security/ENVIRONMENT-SETUP.md](security/ENVIRONMENT-SETUP.md) §8.

**The penetration test is the customer's to commission,** by a third party of their choosing, against their own
deployment: the proposed Security Rule asks for one every 12 months (HIPAA.md §7), and buyers expect one before
real PHI. The product's vendor does not test a customer's deployment, and has not had the product itself tested by
a third party (HIPAA.md §11.1, P13). Test a deployment built as it will run, from `deploy/reference/` with the
profile on and nothing waived, holding **synthetic data only**; follow the cloud provider's policy on penetration
testing, and tell the SIEM's watchers, or don't, as the rules of engagement say.

**Secure these before the test,** since they are where a tester will look and where the product relies on the
platform. Each names what the product provides and what is the customer's; HIPAA.md §11.2 lists the reference
documents still owed for several of them (D1 to D4, D6, D13).

| Area | Secure before the test | The product provides |
|---|---|---|
| **Network** | Private subnets, no public endpoints. The one ingress is HTTP push behind TLS or mTLS (or the file and table intakes' own sources). The control API reachable from the operator's path only (VPN, bastion or zero-trust access), never the internet. Default-deny network policies in every namespace; egress only to DNS, the KMS, the object store, the broker, the database and the collector, over private endpoints. A current network map. [security/NETWORK.md](security/NETWORK.md) (D1) sets these out. | Example network policies per stage (`deploy/`); the control API's policy in each stage README; no listener on a worker but its health port, and the landing node's push port. |
| **Push ingress** | The TLS certificate and its renewal; with mTLS, the producers' certificates: who issues them, the subjects allowed (`sdh.landing.push.*`), and their revocation. Rate limits and request size at the load balancer. | mTLS with an allowed-subject list; the landing node answers `503` while paused (§7.1). |
| **Control API** | TLS; the identity provider: issuer, audience, signing keys and token lifetime; the mapping of the customer's roles to the API's permissions (§1, §2.4); mTLS client certificates if used; operators' sealing keys registered by someone else (§2.3); approvers distinct from requesters (§5). In scope for the tester: authentication and permission bypass, reaching another pipeline's or another item's data, sealed results, replayed requests. | A permission per operation, checked on every call; every call audited with its principal, the denied ones too; PHI results sealed to the caller's registered key; four eyes for break-glass and audit prune; an OpenAPI contract to test against (`/openapi.yaml`). |
| **Identity and access** | A workload identity per stage, no static keys; each stage's role allowed only its own buckets, keys and topics; human access through SSO with MFA; `kubectl exec` (which reaches the stages' CLI) granted per namespace to named staff only (§2.4); break-glass accounts; leavers removed. | Stages that need no static credentials on AWS, GCP or Azure; the CLI audits its operator (`--operator`). |
| **Kubernetes** | The restricted Pod Security Standard; Secrets encrypted at rest, or an external secret store; the API server's audit log to the SIEM; admission only of signed images by digest; a private API endpoint; nodes to a CIS benchmark, patched. [security/HARDENING.md](security/HARDENING.md) (D4) sets these out, with the database's, broker's and object store's. | Images that run as non-root with a read-only root filesystem and no shell; manifests with those settings; signed images and SBOMs (DESIGN §14.4). |
| **Database** | TLS with `verify-full`; a database per pipeline with only its stage roles connecting (§2.8); encryption at rest; no public address; backups encrypted. | `deploy/reference/postgres.sql` (roles and grants); the profile refuses a connection without TLS. |
| **Broker** | `SASL_SSL`; an identity per stage and ACLs giving each only its topics (`deploy/reference/kafka-acls.sh`); encryption at rest; no public listener. | The profile refuses plaintext; messages signed per stage and checked on receipt, so a forged message is rejected. |
| **Object store** | Bucket policies refusing plaintext and public access; each stage's role on its own buckets only; versioning, or object lock, on bronze at least; KMS encryption; data events to the SIEM (§2.6). | Every object envelope-encrypted under the stage's KEK before it is written. |
| **Keys** | KMS keys, never a local keystore; key policies naming each stage's identity; rotation on; key administrators other than the pipeline's operators. | Rotation and re-keying through the API (§6.1); erase certificates naming the KEKs to destroy (§8). |
| **Audit and monitoring** | The collector to a store the pipeline's staff can't change (§2.7); the SIEM's alerts (§3.1) in force, so the test also shows what was detected. | Every stage's audit events over OTLP; the hash-chained audit journal and `audit-verify` (§3.2). |
| **Settings and supply chain** | The compliance profile at `hipaa`, nothing waived (§2.1); no secrets in URIs; images at the current release, scanned, their fixes taken (HIPAA.md §11.2, D11, D12). | The profile's checks at startup; vulnerability scanning in the build (DESIGN §14.5). |

After the test, keep its report and the fixes made with this documentation (§10), and repeat it after a major
change to the deployment, and at least every 12 months.
