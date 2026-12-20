# Landing Connector

Copyright (c) 2026 Smile Digital Health Inc. All rights reserved. See `legal/LICENSE`.

A landing node picks up healthcare data from one intake (a directory, a remote share, HTTP push or a message
queue), stores each item exactly as received,
encrypted, in Apache Iceberg tables, and announces it to the file connector on a message queue with a signed,
encrypted `item.landed` message. The file connector then splits it. Landed items are never changed.

This distribution contains no Java runtime. Run it on a host with Java 25, or build a container image from it
on a Java 25 base image of your choice.

## Contents

| Path | What it is |
|---|---|
| `app.jar` | The application |
| `bin/landing-connector`, `bin/sdh-admin` | Start the node, or run an operator command, on a host |
| `config/jvm.options` | JVM options the node must run with (no heap or core dumps, no attach) |
| `config/application.yml.example` | Every setting, with defaults where they exist |
| `container/` | `Dockerfile` and container-only JVM options, for building an image |
| `native/linux-amd64/`, `native/linux-arm64/` | zstd and snappy native libraries, for containers with a `noexec` `/tmp` |
| `legal/` | `LICENSE`, `NOTICE`, `THIRD-PARTY.txt` (every bundled component, its licenses and notices), the license texts, and `sbom.cdx.json` (a CycloneDX software bill of materials for `app.jar`) |

## Verify what you received

Each release comes with a public key, `cosign.pub`, published by Smile Digital Health. Check the tarball's
signature before unpacking it, with [cosign](https://docs.sigstore.dev/) or with openssl alone:

```sh
cosign verify-blob --key cosign.pub --insecure-ignore-tlog=true \
  --signature landing-connector-<version>-dist.tar.gz.sig landing-connector-<version>-dist.tar.gz
openssl dgst -sha256 -verify cosign.pub \
  -signature <(base64 -d landing-connector-<version>-dist.tar.gz.sig) landing-connector-<version>-dist.tar.gz
```

The container image is signed in its registry, and its software bill of materials (OS packages and Java components)
is attached as a signed attestation:

```sh
cosign verify --key cosign.pub --insecure-ignore-tlog=true <registry>/landing-connector@sha256:<digest>
cosign verify-attestation --key cosign.pub --insecure-ignore-tlog=true --type cyclonedx \
  <registry>/landing-connector@sha256:<digest>
```

It also carries its build provenance (SLSA v1: what it was built from, by which builder) and its VEX (OpenVEX:
the vulnerabilities its scanner may report that Smile Digital Health has shown don't apply, and why), each a
signed attestation. The tarball's provenance is the file beside it:

```sh
cosign verify-attestation --key cosign.pub --insecure-ignore-tlog=true --type slsaprovenance1 \
  <registry>/landing-connector@sha256:<digest>
cosign verify-attestation --key cosign.pub --insecure-ignore-tlog=true --type openvex \
  <registry>/landing-connector@sha256:<digest>
COSIGN_MAX_ATTACHMENT_SIZE=2GiB cosign verify-blob-attestation --key cosign.pub --insecure-ignore-tlog=true \
  --type slsaprovenance1 \
  --signature landing-connector-<version>-dist.tar.gz.provenance.json landing-connector-<version>-dist.tar.gz
```

`COSIGN_MAX_ATTACHMENT_SIZE` lifts cosign's 128 MiB limit on the file checked, which the tarball exceeds. The
provenance's builder is `https://www.smiledigitalhealth.com/sdh/builders/workstation/v1`. What each step of
the chain proves, and how to require it at deployment, is in the release's chain-of-custody guide
(CHAIN-OF-CUSTODY.md).

Signatures aren't recorded in Sigstore's public transparency log, so `--insecure-ignore-tlog=true` is expected; the
public key is what you trust.

## Requirements

- Linux on x86-64 or ARM64, with glibc.
- Java 25.
- PostgreSQL, for the lease; it can be the JDBC catalog's database.
- An Iceberg catalog (REST or JDBC) and object storage, as for the file connector. The landing tables live in
  their own namespace (`sdh_landing` by default), which may be in another catalog or storage account.
- A message broker the file connector consumes from.
- Keys: a local keystore and PEM files, or a KMS. The node needs `landed-items-kek`, its own signing key, and the
  file connector's inbox public key, which messages are encrypted to.

Run one active node per intake. A second node for the same intake is refused at startup, after waiting up to 70
seconds in case the first has crashed. A node started with `sdh.landing.standby: true` waits instead, for as long as
it takes, and takes over within about a minute when the active node stops.

### Cryptography and FIPS 140

**FIPS 140 is not supported.** This release has not been tested or configured with a FIPS 140-2 or 140-3
validated cryptographic module, so it does not meet the requirement that US federal agencies (under FISMA), and
many state and local government bodies that follow them, place on the cryptography of systems they operate.
Nor are **signed outputs**: a signature on each FHIR output that its recipients could check for themselves, a
provenance feature that would rely on FIPS 140. Smile Digital Health will support FIPS 140 and signed outputs when
there is commercial demand for them. Contact Smile Digital Health before deploying it where validated cryptography
is required.

What the release does today:

- Data keys are wrapped and the stage's own messages signed by your KMS (AWS KMS, Azure Key Vault, Google Cloud KMS
  or Vault Transit), whose own validation, if any, applies to those operations only. The KMS's FIPS endpoint can be
  set (for AWS, `sdh.crypto.aws.endpoint`).
- Records are encrypted (AES-256-GCM), and messages sealed (ES256 signatures, ECDH-ES+A256KW and A256GCM
  encryption), inside the application, by the Java runtime's own providers or a native one you choose with
  `sdh.crypto.jose.provider`: `jdk` (the default, any platform), `accp` (Amazon Corretto Crypto Provider, Linux
  x86_64 and arm64; the build included is not its FIPS build) or `conscrypt` (Conscrypt, the same platforms; not a
  FIPS build). None of these, as shipped, is a validated module.
- `sdh.crypto.jose.agreement-messages` (10000) and `sdh.crypto.jose.agreement-lifetime` (60s) set how many
  messages, and for how long, share one key agreement to the next stage's key; each message still has its own
  content key, IV and signature. 1 makes a new agreement for every message, at several times the CPU.

## Configure

Copy `config/application.yml.example` to `config/application.yml` and edit it. Pass secrets as environment
variables, never in the file:
- `SDH_CRYPTO_KEYSTORE_PASSWORD`
- `SDH_CRYPTO_KEYS_SIGNING_PASSPHRASE`
- `SDH_LEASE_JDBC_PASSWORD`
- `SDH_LANDING_SOURCE_SFTP_PASSWORD` or `SDH_LANDING_SOURCE_SFTP_PRIVATE_KEY_PASSPHRASE`, for an SFTP source
- `SDH_LANDING_SOURCE_SMB_PASSWORD`, for an SMB source
- `SDH_LANDING_SOURCE_BUCKET_SECRET_ACCESS_KEY` or `SDH_LANDING_SOURCE_BUCKET_CONNECTION_STRING`, for an S3 or Azure
  Blob source with a key; otherwise the cloud's default credentials are used
- `SDH_LANDING_HTTP_TLS_PRIVATE_KEY_PASSWORD`, for an HTTP push intake whose TLS key has a password
- `SDH_LANDING_BROKER_RABBITMQ_PASSWORD`, `SDH_LANDING_BROKER_ARTEMIS_PASSWORD` or
  `SDH_LANDING_BROKER_EVENTHUBS_CHECKPOINT_CONNECTION_STRING`, for a RabbitMQ, Artemis or Event Hubs queue
  intake; other brokers' secrets go in the URI as placeholders, such as `{{env:KAFKA_JAAS}}`
- catalog and storage credentials

**Compliance profile.** The node starts under `sdh.compliance.profile: hipaa` by default. It refuses to start on a
setting that breaks HIPAA's technical safeguards, and lists each check and setting it refuses (never a value):
- a plaintext endpoint;
- Postgres without `sslmode=verify-ca` or `verify-full`;
- a broker without TLS;
- keys held locally rather than in a KMS;
- no audit export (`sdh.telemetry.otlp.endpoint`);
- no audit archive (`sdh.telemetry.journal.archive.location`), or one whose store doesn't say it locks what
  is written (on Azure, waive `audit-archive-lock` with the container's locked policy as the reason);
- a JVM that may dump memory. The JVM options in `config/jvm.options` and the image meet this check.

To accept one, set `sdh.compliance.waive.<check>` to the reason. That is your documented decision for an
addressable safeguard, and it is audited at every start. Set the profile to `none` only for a deployment that holds
no PHI.

**Audit archive.** The node copies its audit journal each minute to a locked object store you choose, outside the
database (HIPAA-OPERATIONS.md §3.4): S3 or an S3-compatible store such as SeaweedFS, GCS or Azure Data Lake
Storage, with Object Lock or a locked retention policy for counsel's period. Name it as a catalog's store is
named:

```yaml settings
sdh:
  telemetry:
    journal:
      archive:
        location: "s3://<audit bucket>/<pipeline>"
        properties: { io-impl: org.apache.iceberg.aws.s3.S3FileIO, client.region: <region> }
```

Its identity may write and read there, never delete. The `audit-verify --archive` command checks the journal
against it, `audit-find` gives the events about some items or records, and the gauge `sdh.audit.archive_lag`
says how far behind it is (alert `SdhAuditArchiveBehind`).

**Accounting.** Every 15 minutes the node counts its point of each accounting period, while it holds its intake's lease, into the
pipeline's shared control schema, the one its control API is given (HIPAA-OPERATIONS.md §3.5). It reads no
record. Give it the schema, and the period's zone and length **the same at every stage of the pipeline**:

```yaml settings
sdh:
  control: { shared-schema: control_<pipeline> }
  accounting:
    zone: UTC
    length: 1d
    interval: 15m
    deadline: 24h
    acknowledge-within: 3d
    declaration-wait: 6h
    key: { kid: accounting-<pipeline>, key-ref: alias/sdh-<pipeline>-accounting }
  landing:
    declarations: allowed      # or required
```

Without the schema it counts nothing on its schedule; `interval: 0s` turns the schedule off. The periods and each
period's report are read through any stage's control API (`GET /api/v1/accounting/periods`).

The node also **closes** each period once nothing of it is in progress at any stage: it signs the period's report
with the pipeline's accounting key (`key`, held where `sdh.crypto.sign-provider` holds the signing key; only this
node's role may sign with it) and keeps it in the audit archive, which must then be set
(`sdh.telemetry.journal.archive.location`), its lock retention at least six years. Without `key`, periods are
counted but never closed. A period not closed by its deadline is audited `accounting.period_late` and kept in the
gauge `sdh.accounting.late_periods`, for the alert. A pipeline with no transform stage sets
`stages: [landing, split, convert]` at every stage.

A period that closed **with exceptions** is amended as its failures are retried, resent or declined: the node signs
each amendment with the same key and keeps it beside the report, never changing the report itself. Acknowledging such
a period is served here only: `POST /api/v1/accounting/periods/{period}/acknowledge` with a ticket, by someone with
`accounting.acknowledge` (map it in this node's `control-application.yml`), and a second person where the period had an
unexplained line. One left unacknowledged longer than `acknowledge-within` is kept in the gauge
`sdh.accounting.unacknowledged_periods`, for the alert (PIPELINE-ACCOUNTING.md §13, HIPAA-OPERATIONS.md §3.5).

**What producers declare.** With the shared schema given, the node also counts the producer's point: what each
producer declared it sent against what arrived (PIPELINE-ACCOUNTING.md §14; what each producer sends, by intake:
HIPAA-OPERATIONS.md §3.5):

- a folder or bucket intake reads a manifest, `<anything>.sdh-manifest`, beside the files (JSON, the schema in
  `docs/schemas/sdh-manifest.schema.json`), never lands it, and finishes with it at the source as with a file. It
  must match `include` and be made ready as the files are;
- the push endpoint takes `SDH-Batch` and `SDH-Document-Count` on each push, and the close of a batch at
  `POST /intakes/<intake>/batches/<batch>/close` with `{"requests": n, "documents": m}`, under the same credentials;
- a queue intake reads the message attributes `sdh_batch` and `sdh_batch_count`;
- a table intake checks each append's own counts, with nothing from the producer.

`declarations: allowed` (the default) counts items no producer declared as undeclared; `required` makes each an
exception once `declaration-wait` has passed. Something declared and still missing after the wait, or arriving
with another size, SHA-256 or number of documents, is an exception, and its period closes with exceptions; the
document is landed all the same. A batch ID is shown in reports: it must never hold patient details.

Any setting can also be given as an environment variable (`sdh.lease.jdbc.url` becomes `SDH_LEASE_JDBC_URL`) or as
an argument (`--sdh.lease.jdbc.url=…`).

The source is read-only by default: files are left where they are, and a ledger keeps them from being landed twice.
With `access: read-write`, each file is deleted, moved or renamed once it has landed and been announced; the node
checks at startup that it can do so.

The source is a local or mounted directory (`type: directory`), an SFTP server (`type: sftp`), an SMB share
(`type: smb`), a bucket (`type: s3`, `azure-blob` or `gcs`), an Iceberg table (`type: iceberg`), HTTP push
(`type: http`), or a message queue (`type: queue`):
- **SFTP:** the server's host key must be pinned in a known-hosts file; an unknown or changed key is never
  accepted. Log in with a private key in OpenSSH format, or a password.
- **SMB:** SMB 3 with encryption only, NTLMv2 with a user and password; guest and anonymous logins are refused, and
  so is a share that doesn't encrypt.
- **Buckets:** an S3 bucket (or one on an S3-compatible store, with `endpoint` and usually `path-style-access`), an
  Azure Blob container, or a GCS bucket (`sdh.landing.source.bucket`). The bucket is listed every `poll-interval`.
  Credentials are an S3 access key or Azure connection string from the environment, or the cloud's default
  credentials (AWS default chain, Azure default credential with `endpoint`, Google application default
  credentials). Objects appear whole, so `settle: 0s` is usually enough. An object written again is a new version
  and is landed again. `move` and `rename` copy, then delete; the copy and delete happen only if the object hasn't
  changed since it was listed.
- **Iceberg tables:** the table is read through its own catalog (`sdh.landing.source.table`), read-only, every
  `poll-interval`. Each Parquet data file that an append adds is landed as one item, exactly as it is; set the file
  connector's format to `parquet` to split it into one JSON record per row. With `start: earliest` (the default),
  the rows the table holds at the first start are landed first, then each append; with `latest`, only appends made
  after the first start. A compaction lands nothing. An overwrite or delete can't be landed as new items: it is
  reported as `intake.table_rewrite` and passed over, so tell the producer to append. Files that aren't Parquet, are
  encrypted, or (at the first start) have row-level deletes are skipped and reported. How far the intake has got is
  kept on the ledger table, so a restart carries on; keep the source table's snapshots for longer than the node
  could be down, or `intake.table_history_lost` is reported and some appends may be missed.
- **Paths** on a remote source are absolute paths on the server (`path`, `move-to`); on a bucket they are key
  prefixes, `/` being the bucket's root, so `path: /inbound` reads keys under `inbound/`.
- **Outages:** a dropped or stalled connection is noticed within `read-timeout` and retried at each poll; an item
  cut off part way resumes where it stopped. Refused credentials, a missing share or bucket, or a changed host key
  are retried only every `auth-retry-interval`, so an account isn't locked. Each is reported once, by reason, as
  `intake.unreachable`, and `intake.reachable` when it is back. No names or paths are logged.
- **HTTP push:** producers send each item as the body of `POST https://<host>:8443/intakes/<intake>/items`, over
  TLS (`sdh.landing.http.tls`). They authenticate with an OAuth2 bearer token (checked for the issuer, audience and
  scope) or with a client certificate (from `trusted-cas`, with a subject in `subjects`, not revoked: see below).
  The body is streamed into landing, never held whole or written to disk unencrypted. The answer is `202` with a receipt: the item ID, size,
  SHA-256 and landing time, and `sameAs` for an exact copy (see below). A producer that isn't sure a push arrived sends it again with the same
  `Idempotency-Key` header and gets the same receipt. Pushes are landed one at a time; one that waits longer than
  `max-wait` gets `503` with `Retry-After`, as does any push while storage or the broker is down. A body larger
  than `max-item-bytes` gets `413`, and one cut off gets `400`. A sender past `pushes-per-minute` (600) gets `429`
  with `Retry-After`; the port holds at most `max-connections` (100) open, and `accept-count` (20) waiting. The port opens only on the active node, so a
  standby isn't sent pushes; use a TCP probe on it. An `X-Correlation-Id` header (up to 255 visible ASCII
  characters) is kept, encrypted, as the producer's reference, and a `Replaces` header naming an item this intake
  landed records that the new item replaces it (an unknown item gets `400`).
- **Queues:** Kafka, Amazon SQS, RabbitMQ, ActiveMQ Artemis, Google Pub/Sub, Azure Service Bus or Azure Event Hubs
  (`sdh.landing.broker`). Messages are landed in
  batches: a batch closes at `max-messages`, `max-bytes` or `max-wait`, and becomes one item that keeps where each
  message starts. A message is acknowledged (for Kafka, its offset committed) only once its batch is landed; if the
  node stops first, the broker delivers it again. While storage or the broker for `item.landed` is down, a batch is
  held and tried again, rather than handed back, so a broker's delivery limit doesn't dead-letter it. A message
  delivered again within `dedup-window` of the last batch
  is recognised by its broker ID and not landed twice. RabbitMQ messages have an ID only if the producer sets
  `message_id`; without one, a message delivered again after a crash is landed again. Give the Kafka consumer
  group, Pub/Sub subscription or Event Hubs consumer group to this intake alone. Event Hubs keeps its place in a blob
  container you create (`sdh.landing.broker.eventhubs`); a new consumer group starts from the oldest event the hub
  holds. A Service Bus queue or subscription must not require sessions. The file connector splits a batch message
  by message, and a message it can't split fails alone.

**Exact copies.** An item with the same content as an earlier item of the intake is landed and processed in full,
as an item of its own: a stage may have changed since the earlier one went through. Landing logs
`item.duplicate_content` and names the earliest earlier item it still holds as `sameAs` (not the item a
resubmission replaces) on the item's messages and receipts, and the stages flag that item's open failures
`resent`.

**Producer feedback** (`sdh.results`, off by default). The node sends each item's receipt to the producer's own
queue, sealed to the producer's public key (`sdh.results.recipient`, pinned by SHA-256): the item ID, size, SHA-256,
landing time, the producer's reference (the file's path, or the push's `X-Correlation-Id`), for a queue
batch each message's broker ID, and for an exact copy the earlier item as `sameAs`. The file connector of the same intake sends the final result there too (see its
README). If the results queue is down, landing waits; nothing is lost. An HTTP push intake with results must admit
just one sender: set `sdh.landing.http.oauth2.subject`, or list one `mtls.subjects` entry.

**Revoked producer certificates.** With `mtls`, a producer certificate is checked for revocation in the TLS
handshake, as the control API's are (CONTROL-API-DEPLOYMENT.md §3.2; DESIGN.md (jm)). Revocation lists, one for
each CA in the producer's chain (the issuing CA's, and the root's for an intermediate), come from a file
(`sdh.landing.http.mtls.crl`, PEM lists concatenated, looked at every `crl-reload`, 1 minute), from addresses
(`crl-urls`, fetched every `crl-refresh`, 1 hour), or from each certificate's distribution point (`crl-fetch:
true`); a list is used only while current and only if its CA signed it. Where no list says, `ocsp: true` asks an
OCSP responder (`ocsp-responder`, or the one the certificate names), its answers cached until their next update, at
most `ocsp-cache-max` (24 hours). A certificate a list or the responder says is revoked is refused, and so is one
whose status can't be had (fail closed): the producer's pushes fail until the CA's list or responder is back.
`soft-fail: true` lets those in instead, audited; the `hipaa` profile refuses it unless waived by name
(`revocation-soft-fail`). Under the profile a list, `crl-urls`, `crl-fetch` or OCSP is required with `mtls`
(`push-revocation`). The node reaches the lists' addresses and the responder, usually plain HTTP on port 80
(NETWORK.md §3). Events: `landing.push.crl_reloaded`, `landing.push.crl_unreadable`,
`landing.push.crl_fetch_failed`; audit `tls.certificate_revoked`, `tls.revocation_unavailable`; metric
`sdh.tls.revocation_checks`.

**Resubmissions.** A producer that sends a corrected file can say what it replaces: a `Replaces` header on a
push, or, on a directory, SFTP, SMB or bucket intake, a file `<name>.sdh-replaces` beside `<name>`, put there
before `<name>` is ready. Either names a whole earlier item by its ID, or the earlier document the one document
corrects, as `<itemId>:<seq>` from the producer's failure report; the marker file may instead hold a line per
document of a file of several, `<n> <itemId>:<seq>`, `n` counted from 0 as the failure report numbers documents
(STAGES.md §15.9). A queue message names one in its `sdh_replaces` property the same way. A corrected document
that passes the stage where the one it corrects failed resolves that failure there. Both items are kept in full;
only the link is recorded. A marker that names an item this intake didn't land, or is in none of these forms, is
ignored and reported as `item.replaces_ignored`, and the file is landed without the link. Marker files are never landed, and on a read-write intake are deleted once
the file has landed.

Landed items are kept forever unless you set `sdh.maintenance.retention.landed-items` (at least `7d`, so the
splitter has time to read each item). Retention removes whole days, and never part of an item. The ledger is always
kept, because a read-only source would otherwise land its files again. Set the retention longer than the splitter
can ever fall behind: an item purged before the splitter reads it is reported there as failed.

An item given up part way (it changed or vanished while being read, a push broke off, a batch failed) leaves
stored chunks that nothing reads. They are removed `sdh.maintenance.retention.given-up` after the item was given up
(`7d` by default, at least `1d`), and each removal is audited as `item.purged`. Maintenance must be on.

A read-write source, local or remote, is claimed by the node in a hidden file `.sdh-owner` in the source directory
(an object under the prefix on a bucket), so a second node with other settings is refused. To hand the source to
another node, stop the old one and delete `.sdh-owner`.

### Memory

The node keeps its ledger, one entry for every file or object it has landed, in memory, and keeps it forever. Queue
and HTTP intakes add one entry per batch or push, so they stay small; a listing intake that lands many small files
grows. The ledger may take half the heap. A node whose ledger has outgrown that won't start: it logs
`ledger.too_large` (error code `LEDGER_TOO_LARGE`) with the heap it needs. Before that, `ledger.memory_low` warns
once, while there is still room. `sdh.landing.ledger_items` gives the number of entries.

| Ledger entries | Heap at least | Container memory limit (heap is half) |
|---|---|---|
| up to 5.5 million | 512 MiB | 1Gi |
| up to 11 million | 1 GiB | 2Gi |
| up to 22 million | 2 GiB | 4Gi |
| up to 44 million | 4 GiB | 8Gi |

Leave room to grow: a ledger near the top of its row needs the next row's heap the next time its index doubles.

## Run on a host

```sh
bin/landing-connector                      # Java 25 on the PATH, or JAVA=/path/to/java
JAVA_OPTS=-Xmx1g bin/landing-connector     # extra JVM options
SDH_OPERATOR=alice bin/sdh-admin resubmit --item-id <id>   # operator commands: resubmit
```

Run it under a service manager (for example systemd) that restarts it when it exits. The node exits with status 70
on conditions it can't safely continue from, and resumes where it stopped. A service it depends on being down
(storage, the broker, the key service) doesn't stop it: pushes are answered unavailable, with `Retry-After`, until
the service is back. At startup it waits for a key service that is down, logging `crypto.kms_waiting`.

## Securing a host

Without Kubernetes, the network policies and the pod's restrictions that the kits rely on aren't there: the host
must give them.

**The ports.** A push intake listens on `sdh.landing.http.port` (8443, TLS), on the active node only, and is
probed there; a polled intake listens on none. The control API, run as a process of its own, listens on
`sdh.control.port` (8443, TLS) and `sdh.control.probe-port` (8081, plain, no data). Each binds every interface
unless given one address: `sdh.landing.http.address`, `sdh.control.address`, `sdh.control.probe-address`. Let the
push port in from its load balancer only, the control port from its operators' path only and the probe
port from the host itself, and close the rest (docs/security/NETWORK.md §2).

**Memory must not reach a disk.** While it works, the process holds documents, records and data keys in plaintext.
The JVM options in `config/jvm.options` turn off every dump the JVM could write, but not the operating system's
own paging. A general-purpose Linux host usually has swap on, and may write memory out by zswap or hibernation:
plaintext PHI on a disk, outside the product's encryption, beyond a cryptographic erase, and possibly a breach
to notify if the disk is lost. On the host:
- swap off (`swapoff -a`, and the swap lines removed from `/etc/fstab`), and zswap off;
- no hibernation or suspend to disk; on a VM, no snapshots that include memory and no suspend;
- no kernel crash dumps (`kdump`), or dumps only to an encrypted, access-controlled volume;
- the disks encrypted, and the host for the pipeline alone.

Check with `swapon --show` (empty) and `cat /sys/module/zswap/parameters/enabled` (`N`). Why each matters:
docs/security/HARDENING.md §3, "Memory must not reach a disk".

## Build a container image

From this directory:

```sh
docker build -f container/Dockerfile -t <registry>/landing-connector:<version> .
```

The default base image is `gcr.io/distroless/java25-debian13:nonroot`, a Java 25 runtime with no shell or package
tools. To use another Java 25 image, add `--build-arg JAVA_IMAGE=<image>`, for example `eclipse-temurin:25-jre`. It
must be Linux with glibc, and `java` must be on the `PATH`. Pin the base image by digest for production, and rebuild
when it receives security updates.

The image runs as uid/gid 10001. It contains:
- the application in `/app`;
- these notices in `/app/legal/`.

## Deploy on Kubernetes

The node needs:
- **`/data/intake`:** the intake directory, shared with whatever delivers files. Read-only is enough for a
  read-only source.
- **`/tmp`:** a writable `emptyDir`; `noexec` is fine. Uploads to object storage are staged here, already
  encrypted.
- **`/run/secrets`:** the keys, as a read-only secret volume (local key mode only).
- **Configuration:** a ConfigMap mounted as `application.yml`, with `SPRING_CONFIG_ADDITIONAL_LOCATION` pointing at it.
- **Secrets:** a Secret whose keys are environment variable names, passed whole with `envFrom`.
- **Queue intakes:** no volume for the intake; the broker's TLS trust store, if it isn't public, in the secret
  volume.
- **HTTP push only:** a Service for the push port, the TLS certificate and key in the secret volume, and a TCP
  readiness probe on the port, so only the active node receives pushes. For mTLS, the ingress or load balancer
  must pass TLS through to the pod, so that the node sees the client's own certificate. Give the Deployment
  `strategy: { type: Recreate }`. A standby is never ready, so a rolling update waits for ever for a new pod to
  become ready while the old active node holds the lease. With Recreate, both pods are replaced together, and
  pushes are refused (connection refused, then `503`) until the new active node takes the lease. For the same
  reason the Deployment shows one of its two replicas ready, and `kubectl rollout status` never completes: watch
  for one ready pod instead.

Two replicas give an active node and a standby: both run with `standby: true`, the first to take the lease lands,
and the other waits. Only the node holding the lease is ever in service: landing in parallel could land one file
twice, by the different ways a file can be retrieved. So don't autoscale the landing node (with KEDA or a
HorizontalPodAutoscaler): more pods would only be more standbys. The intake volume must be mountable by both pods (`ReadWriteMany`, or `ReadOnlyMany` for a
read-only source, unless both run on one node).

```sh
kubectl create secret generic landing-claims-keys --from-file=keks.p12 --from-file=signing.pem \
  --from-file=splitter-inbox.pem
kubectl create secret generic landing-claims-env --from-literal=SDH_CRYPTO_KEYSTORE_PASSWORD=… \
  --from-literal=SDH_CRYPTO_KEYS_SIGNING_PASSPHRASE=… --from-literal=SDH_LEASE_JDBC_PASSWORD=…
kubectl create configmap landing-claims-config --from-file=application.yml
```

```yaml
apiVersion: apps/v1
kind: Deployment
metadata: { name: landing-claims }
spec:
  replicas: 2                          # the active node and a standby
  selector: { matchLabels: { app: landing-claims } }
  template:
    metadata: { labels: { app: landing-claims } }
    spec:
      # No SDH_* variables from Services named sdh-* (the control API's), which Spring would read as settings.
      enableServiceLinks: false
      # No Kubernetes API token: nothing in the pod calls the API (HARDENING.md §3). EKS Pod Identity
      # and IRSA mount tokens of their own, so AWS credentials still work.
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
        fsGroup: 10001                 # secret files become root:10001, mode 0440
        seccompProfile: { type: RuntimeDefault }
      containers:
        - name: landing-connector
          image: <registry>/landing-connector:<version>
          env:
            - { name: SPRING_CONFIG_ADDITIONAL_LOCATION, value: "file:/config/" }
            - name: POD_NAME
              valueFrom: { fieldRef: { fieldPath: metadata.name } }
            - name: OTEL_RESOURCE_ATTRIBUTES   # each pod its own instance (OBSERVABILITY.md §2.2)
              value: "service.instance.id=$(POD_NAME)"
            - { name: SDH_LANDING_STANDBY, value: "true" }   # both replicas wait; the first to get the lease lands
          envFrom:
            - secretRef: { name: landing-claims-env }
          securityContext:
            readOnlyRootFilesystem: true
            allowPrivilegeEscalation: false
            capabilities: { drop: [ALL] }
          resources: { limits: { memory: 1Gi } }   # the heap is half the limit
          volumeMounts:
            - { name: intake, mountPath: /data/intake }
            - { name: tmp, mountPath: /tmp }
            - { name: keys, mountPath: /run/secrets, readOnly: true }
            - { name: config, mountPath: /config, readOnly: true }
      volumes:
        - { name: intake, persistentVolumeClaim: { claimName: landing-claims-intake } }
        - { name: tmp, emptyDir: { sizeLimit: 1Gi } }
        - { name: keys, secret: { secretName: landing-claims-keys, defaultMode: 0440 } }
        - { name: config, configMap: { name: landing-claims-config } }
```

There is no HTTP health endpoint. The process is the health signal: it exits on conditions it can't safely continue
from, and Kubernetes restarts it. A standby is healthy while it waits.

### Control API

The control API (CONTROL-API.md) is this image in control mode: `control` after the image name. It runs as a
Deployment of its own beside the workers, so it stays up when they crash, are paused or are scaled down, and the
workers gain no inbound port. It takes no work, and holds only this stage's rights: the workers' Secret, keys and
ConfigMap, as they have them, with no more granted. It also needs:
- **Its settings:** a ConfigMap `sdh-control-landing` (below), mounted at `/control` and read after the workers' own.
- **Its certificate:** a TLS Secret `sdh-control-landing-tls` for the name your ingress reaches it by. TLS is always on.
- **Routing:** your ingress, inside your network only, routes `/pipelines/<pipeline>/stages/landing/` to the
  Service `sdh-control-landing`. The network policy lets in only the ingress controller's namespace (`<ingress-namespace>`).

Probes use a plain port, 8081, which serves only `/livez` and `/readyz`, with no data. It keeps no state of its
own, so two replicas share the work; 768 MiB each, half of it heap.

```yaml control
apiVersion: apps/v1
kind: Deployment
metadata: { name: sdh-control-landing }
spec:
  replicas: 2                          # for availability; any replica answers any call
  selector: { matchLabels: { app: sdh-control-landing } }
  template:
    metadata: { labels: { app: sdh-control-landing } }
    spec:
      # No SDH_CONTROL_* variables from the sdh-control-* Services, which Spring would read as settings.
      enableServiceLinks: false
      # No Kubernetes API token: nothing in the pod calls the API (HARDENING.md §3). EKS Pod Identity
      # and IRSA mount tokens of their own, so AWS credentials still work.
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
        fsGroup: 10001
        seccompProfile: { type: RuntimeDefault }
      containers:
        - name: control
          image: <registry>/landing-connector:<version>
          args: [control]
          env:
            - { name: SPRING_CONFIG_ADDITIONAL_LOCATION, value: "file:/config/,file:/control/" }
            - name: POD_NAME
              valueFrom: { fieldRef: { fieldPath: metadata.name } }
            - name: OTEL_RESOURCE_ATTRIBUTES   # each pod its own instance (OBSERVABILITY.md §2.2)
              value: "service.instance.id=$(POD_NAME)"
          envFrom:
            - secretRef: { name: landing-claims-env }
          securityContext:
            readOnlyRootFilesystem: true
            allowPrivilegeEscalation: false
            capabilities: { drop: [ALL] }
          ports:
            - { name: https, containerPort: 8443 }
            - { name: probes, containerPort: 8081 }
          readinessProbe: { httpGet: { path: /readyz, port: probes }, periodSeconds: 10 }
          livenessProbe: { httpGet: { path: /livez, port: probes }, initialDelaySeconds: 120, periodSeconds: 20 }
          resources: { limits: { memory: 1536Mi } }   # room for a restore repair
          volumeMounts:
            - { name: tmp, mountPath: /tmp }
            - { name: keys, mountPath: /run/secrets, readOnly: true }
            - { name: config, mountPath: /config, readOnly: true }
            - { name: control, mountPath: /control, readOnly: true }
            - { name: tls, mountPath: /run/control, readOnly: true }
      volumes:
        - { name: tmp, emptyDir: { sizeLimit: 256Mi } }
        - { name: keys, secret: { secretName: landing-claims-keys, defaultMode: 0440 } }
        - { name: config, configMap: { name: landing-claims-config } }
        - { name: control, configMap: { name: sdh-control-landing } }
        - { name: tls, secret: { secretName: sdh-control-landing-tls, defaultMode: 0440 } }
---
apiVersion: v1
kind: Service
metadata: { name: sdh-control-landing }
spec:
  selector: { app: sdh-control-landing }
  ports: [{ name: https, port: 8443, targetPort: https }]
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: { name: sdh-control-landing }
spec:
  podSelector: { matchLabels: { app: sdh-control-landing } }
  policyTypes: [Ingress]
  ingress:
    - from: [{ namespaceSelector: { matchLabels: { kubernetes.io/metadata.name: <ingress-namespace> } } }]
      ports: [{ port: 8443 }]
```

Its settings, the ConfigMap's `application.yml` (CONTROL-API-DESIGN.md §2 has every one, and mTLS instead of
tokens):

```yaml settings
sdh:
  control:
    tls: { certificate: /run/control/tls.crt, key: /run/control/tls.key }
    auth:
      mode: jwt
      jwt: { issuer-uri: https://idp.example.org/realms/health, audience: sdh-control, mfa: { acr: [mfa] } }
    permissions:                       # nothing is granted unless listed; the brackets keep each name whole
      "[pipeline.view]": [sdh-viewers, sdh-operators]
      "[pipeline.operate]": [sdh-operators]
      "[phi.export]": [sdh-phi-export]
      "[phi.break-glass]": [sdh-break-glass]
      "[audit.read]": [sdh-auditors]
      "[audit.admin]": [sdh-audit-admins]
      "[keys.admin]": [sdh-key-admins]
      "[data.admin]": [sdh-data-admins]
```

```sh
kubectl create configmap sdh-control-landing --from-file=application.yml
kubectl create secret tls sdh-control-landing-tls --cert=control.crt --key=control.key
```

### Operator commands

The image has no shell, so run the JVM directly:

```sh
kubectl exec <pod> -- java @/app/jvm.options @/app/container.options @/app/admin.args \
  resubmit --item-id <id> --operator alice
```

`--operator` names who is running the command, for the audit log; on a host, `$SDH_OPERATOR` does the same.
The admin sends nothing to a broker, so it needs no broker settings or keys. An item lost between landing and the
split stage is split by the split stage's reconciler once its grace has passed, or at once by a reprocess there
(`reprocess --item-id` on the split stage, STAGES.md §15.8.9); landing's `replay` went with §15.8.10 step 5.

`resubmit --item-id <id> [--again]` lands a fully landed item again, from what landing kept, as a new item that
replaces it (`replaces_item_id`), as if its producer had sent it again; both items are kept. It is for an item the
pipeline failed for a reason that wasn't the item's, such as an outage before the split stage recognised one
(STAGES.md §13.5). A reprocess at the split stage splits the same item again; this lands it as a new item. The command takes no lease and writes no landing storage: it leaves a request in the lease database
(`sdh_landing_resubmit`, beside the lease table, created by the node at startup), which the node holding the
intake's lease carries out within about 10 seconds, and waits up to 2 minutes for it, printing the new item's ID.
The node audits `item.resubmitted`, or `resubmit.refused` for an item it can't land again. Run again for an
item already landed again, it is refused unless `--again`, so it never lands a second copy by mistake; run while
a request is still open, it waits for that one. The producer gets a receipt and a result for the new item, each
naming the item it replaces. The records split from the first item before it failed are split again under the
new one, so a consumer sees them under both: the first item is `FAILED` and the new one names it. Every run is
audited (`admin.resubmit`).

### Troubleshooting

A shell-less container can't be entered with `kubectl exec -- sh`. Attach a debug container instead (kubectl 1.27 or
later):

```sh
kubectl debug -it <pod> --image=busybox --target=landing-connector --profile=restricted
```

It runs as the node's user and shares its processes, so the node's files are under `/proc/1/root/`. Landed items are
restored with the file connector's `restore` command.

A pod that runs but never becomes ready, logging `crypto.kms_waiting`, can't reach its key service, or the key
service isn't serving (Vault sealed, say). It goes on once the key service answers. A key or permission the key
service refuses stops startup instead, with the error.

## Licenses

`legal/THIRD-PARTY.txt` lists every third-party component in `app.jar` with its licenses, copyright and notices.
`legal/licenses/` holds the license texts. Where a component is offered under a choice of licenses, all of them are
listed, and its "Elected license" line names the one Smile Digital Health distributes it under. Permissive licenses
(MIT, Apache, BSD, ISC, Creative Commons) are elected over any GNU General Public License or similar license.
