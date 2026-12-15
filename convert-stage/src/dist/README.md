# Convert Stage

Copyright (c) 2026 Smile Digital Health Inc. All rights reserved. See `legal/LICENSE`.

The convert stage takes each record the split stage (the `file-connector` distribution) has split, converts it to
JSON (C-CDA, X12, EDIFACT, CSV and others; FHIR stays as it is), stores it encrypted in Apache Iceberg tables, and
announces it on a message queue with a signed, encrypted message for the readers downstream. A record that can't be
converted is stored in its original form and kept in the stage's fail store, and is not announced: an operator finds
it there (STAGES.md §15). When every record of an item has passed, it announces the item (`item.converted`), and, if
the intake's producer receives results, sends them its result. While a failure is open here or at the split stage,
it announces `item.progress` instead, again whenever the counts change, and the producer's result says
`incomplete`, listing the problems of both stages. The producer gets one result per item, the first: nothing an
operator does afterwards (a correction, retry, decline or reopen) sends it another (STAGES.md §15.8.7).

In the first release only C-CDA and CSV are supported, tested end to end and at load; the other formats are
previews, which a buyer tests with synthetic data before relying on them (DEPLOYMENT.md, "Formats: what has been
tested").

This distribution contains no Java runtime. Run it on a host with Java 25, or build a container image from it
on a Java 25 base image of your choice.

## Contents

| Path | What it is |
|---|---|
| `app.jar` | The application |
| `bin/convert-stage`, `bin/sdh-admin` | Start the stage, or run an operator command, on a host |
| `config/jvm.options` | JVM options the stage must run with (no heap or core dumps, no attach) |
| `config/application.yml.example` | Every setting, with defaults where they exist |
| `container/` | `Dockerfile` and container-only JVM options, for building an image |
| `native/linux-amd64/`, `native/linux-arm64/` | zstd and snappy native libraries, for containers with a `noexec` `/tmp` |
| `legal/` | `LICENSE`, `NOTICE`, `THIRD-PARTY.txt` (every bundled component, its licenses and notices), the license texts, and `sbom.cdx.json` (a CycloneDX software bill of materials for `app.jar`) |

## Verify what you received

Each release comes with a public key, `cosign.pub`, published by Smile Digital Health. Check the tarball's
signature before unpacking it, with [cosign](https://docs.sigstore.dev/) or with openssl alone:

```sh
cosign verify-blob --key cosign.pub --insecure-ignore-tlog=true \
  --signature convert-stage-<version>-dist.tar.gz.sig convert-stage-<version>-dist.tar.gz
openssl dgst -sha256 -verify cosign.pub \
  -signature <(base64 -d convert-stage-<version>-dist.tar.gz.sig) convert-stage-<version>-dist.tar.gz
```

The container image is signed in its registry, and its software bill of materials (OS packages and Java components)
is attached as a signed attestation:

```sh
cosign verify --key cosign.pub --insecure-ignore-tlog=true <registry>/convert-stage@sha256:<digest>
cosign verify-attestation --key cosign.pub --insecure-ignore-tlog=true --type cyclonedx \
  <registry>/convert-stage@sha256:<digest>
```

It also carries its build provenance (SLSA v1: what it was built from, by which builder) and its VEX (OpenVEX:
the vulnerabilities its scanner may report that Smile Digital Health has shown don't apply, and why), each a
signed attestation. The tarball's provenance is the file beside it:

```sh
cosign verify-attestation --key cosign.pub --insecure-ignore-tlog=true --type slsaprovenance1 \
  <registry>/convert-stage@sha256:<digest>
cosign verify-attestation --key cosign.pub --insecure-ignore-tlog=true --type openvex \
  <registry>/convert-stage@sha256:<digest>
COSIGN_MAX_ATTACHMENT_SIZE=2GiB cosign verify-blob-attestation --key cosign.pub --insecure-ignore-tlog=true \
  --type slsaprovenance1 \
  --signature convert-stage-<version>-dist.tar.gz.provenance.json convert-stage-<version>-dist.tar.gz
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
- PostgreSQL, for the duties lease and the stage's registry of the records it has stored; the split stage's
  database can be used.
- The Iceberg catalog and object storage the split stage writes `split_records` to: REST (for example Apache
  Polaris) or JDBC, on Amazon S3, Google Cloud Storage or Azure Data Lake Storage Gen2.
- A message broker: Kafka, Amazon SQS, Google Pub/Sub, Azure Service Bus or Event Hubs, ActiveMQ Artemis or RabbitMQ.
- Keys: a local keystore and PEM files, or a KMS (AWS KMS, Azure Key Vault or HashiCorp Vault Transit). The stage
  needs `records-kek` (to read split records and write records; it never reads landed items), its own signing key,
  the downstream readers' public key, its inbox key pair (the split stage encrypts its messages to the public half)
  and the split stage's signing public key (`sdh.crypto.keys.landing-signer`). To reprocess (below), it also needs
  its inbox key's public half, pinned by its SHA-256 (`sdh.crypto.keys.inbox.public-pem`, `.sha256`), and, with a
  local signing key, that key's public half (`sdh.crypto.keys.signing.public-pem`, `.sha256`); a KMS gives its own.
- The split stage, and the queue it sends `record.split` and `item.split` on (`sdh.stage.input`).

Run as many instances as you like. Each converts records as they arrive, claiming each one first, so records are
converted in parallel across instances and no record by two at once. A record whose instance crashed is taken up
again when its message is delivered again. One instance at a time also finds split records whose message was lost
and runs table maintenance; if it stops, another takes over within the lease's TTL (60 seconds by default).

### Registry retention

The stage's Postgres registry keeps a row for every record and item it has handled, **for ever by default**
(about a few hundred bytes a record). Set `sdh.stage.retention.after` (for example `90d`) to have the rows of
items finished longer ago deleted, hourly, by the duties pod; an item with an open failure is kept, and nothing
stored, no failure and no audit event is ever deleted. State the broker's retention in
`sdh.stage.retention.queue-retention` (default `7d`): the stage refuses an `after` shorter than it, or than
`sdh.reconcile.lookback`, each plus a day. What it costs you:

- a message replayed by hand (from a backup or an old offset) for a pruned item is processed again, and its output
  stored again; kept for ever, every repeat is caught;
- `status`, `item` and latency queries say nothing of pruned items; their history stays in the stored tables, the
  landing ledger and the audit journal;
- a reprocess of a pruned item still works, as a new version, but without the check that its output matches what
  was stored before.

Each run is audited, `stage.registry_pruned`, with a count only.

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
- `SDH_CRYPTO_KEYS_INBOX_PASSPHRASE`
- `SDH_LEASE_JDBC_PASSWORD`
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

**Audit archive.** The stage copies its audit journal each minute to a locked object store you choose, outside the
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

**Accounting.** Every 15 minutes the stage counts its point of each accounting period, on the pod holding its duties, into the
pipeline's shared control schema, the one its control API is given (HIPAA-OPERATIONS.md §3.5). It reads no
record. Give it the schema, and the period's zone and length **the same at every stage of the pipeline**:

```yaml settings
sdh:
  control: { shared-schema: control_<pipeline> }
  accounting: { zone: UTC, length: 1d, interval: 15m, deadline: 24h }
```

Without the schema it counts nothing on its schedule; `interval: 0s` turns the schedule off. The periods and each
period's report are read through any stage's control API (`GET /api/v1/accounting/periods`). The landing node closes each period
and signs its report; while a period isn't closed, this stage keeps its registry rows for it, and with
`sdh.stage.retention.after` set it must be at least the deadline and a day. After a period closes with exceptions, the stage keeps its failures' changes in it, and how many are still open, in the
shared schema for the landing node's signed amendments (PIPELINE-ACCOUNTING.md §13); the reference layout grants it that.

Any setting can also be given as an environment variable (`sdh.lease.jdbc.url` becomes `SDH_LEASE_JDBC_URL`) or as an argument (`--sdh.lease.jdbc.url=…`).

## Run on a host

```sh
bin/convert-stage                          # Java 25 on the PATH, or JAVA=/path/to/java
JAVA_OPTS=-Xmx2g bin/convert-stage         # extra JVM options
SDH_OPERATOR=alice bin/sdh-admin status    # operator commands: status, failures, waiting, producer-report, decline, reopen, resolve, close, export, retry, retry-run, reprocess
```

Run it under a service manager (for example systemd) that restarts it when it exits. The stage exits with status
70 on conditions it can't safely continue from, and resumes where it stopped. At startup it waits for a key service
that is down or not serving, logging `crypto.kms_waiting`; a key or permission refused stops it at once.

## Securing a host

Without Kubernetes, the network policies and the pod's restrictions that the kits rely on aren't there: the host
must give them.

**The ports.** A worker listens only on its probe port, `sdh.stage.ready-port` (8081, plain TCP, no data); its
control API, run as a process of its own, on `sdh.control.port` (8443, TLS) and `sdh.control.probe-port` (8081).
Each binds every interface unless given one address: `sdh.stage.ready-address`, `sdh.control.address`,
`sdh.control.probe-address`. Let the probe ports in from the host itself and the control port from its operators'
path only, and close the rest (docs/security/NETWORK.md §2).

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
docker build -f container/Dockerfile -t <registry>/convert-stage:<version> .
```

The default base image is `gcr.io/distroless/java25-debian13:nonroot`, a Java 25 runtime with no shell or package
tools. To use another Java 25 image, add `--build-arg JAVA_IMAGE=<image>`, for example `eclipse-temurin:25-jre`. It
must be Linux with glibc, and `java` must be on the `PATH`. Pin the base image by digest for production, and rebuild
when it receives security updates.

The image runs as uid/gid 10001. It contains the application in `/app` and these notices in `/app/legal/`. The base
image brings its own notices. For Debian-based images such as distroless, see `/usr/share/doc/<package>/copyright`.

## Deploy on Kubernetes

The stage needs no data volume. It needs:
- **`/tmp`:** a writable `emptyDir` of about 1 GiB; `noexec` is fine. Uploads to object storage are staged here, with record data already encrypted.
- **`/run/secrets`:** the keys, as a read-only secret volume (local key mode only).
- **Configuration:** a ConfigMap mounted as `application.yml`, with `SPRING_CONFIG_ADDITIONAL_LOCATION` pointing at it.
- **Secrets:** a Secret whose keys are environment variable names, passed whole with `envFrom`. It holds
  `SDH_CRYPTO_KEYSTORE_PASSWORD`, `SDH_CRYPTO_KEYS_SIGNING_PASSPHRASE` (both local key mode only),
  `SDH_CRYPTO_KEYS_INBOX_PASSPHRASE`, `SDH_LEASE_JDBC_PASSWORD`, and whatever `application.yml` refers to as
  `${...}`, such as catalog and storage credentials.

```sh
kubectl create secret generic convert-stage-keys --from-file=keks.p12 --from-file=signing.pem \
  --from-file=recipient.pem --from-file=inbox.pem --from-file=split-signer.pem
kubectl create secret generic convert-stage-env --from-literal=SDH_CRYPTO_KEYSTORE_PASSWORD=… \
  --from-literal=SDH_CRYPTO_KEYS_SIGNING_PASSPHRASE=… --from-literal=SDH_CRYPTO_KEYS_INBOX_PASSPHRASE=… \
  --from-literal=SDH_LEASE_JDBC_PASSWORD=…
kubectl create configmap convert-stage-config --from-file=application.yml
```

```yaml
apiVersion: apps/v1
kind: Deployment
metadata: { name: convert-stage }
spec:
  replicas: 2                          # any number: records are converted in parallel
  strategy:                            # a new pod first, ready once the drain check lets it in; the old ones finish meanwhile
    type: RollingUpdate
    rollingUpdate: { maxSurge: 1, maxUnavailable: 0 }
  selector: { matchLabels: { app: convert-stage } }
  template:
    metadata: { labels: { app: convert-stage } }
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
        - name: convert-stage
          image: <registry>/convert-stage:<version>
          env:
            - { name: SPRING_CONFIG_ADDITIONAL_LOCATION, value: "file:/config/" }
            - name: POD_NAME
              valueFrom: { fieldRef: { fieldPath: metadata.name } }
            - name: OTEL_RESOURCE_ATTRIBUTES   # each pod its own instance (OBSERVABILITY.md §2.2)
              value: "service.instance.id=$(POD_NAME)"
          envFrom:
            - secretRef: { name: convert-stage-env }
          securityContext:
            readOnlyRootFilesystem: true
            allowPrivilegeEscalation: false
            capabilities: { drop: [ALL] }
          ports:
            - { name: ready, containerPort: 8081 }   # sdh.stage.ready-port: opened once the pod's release is let in
          readinessProbe:
            tcpSocket: { port: ready }
            periodSeconds: 10
          resources: { limits: { memory: 2Gi } }   # the heap is half the limit; the rest is the JVM's own memory and operator commands
          volumeMounts:
            - { name: tmp, mountPath: /tmp }
            - { name: keys, mountPath: /run/secrets, readOnly: true }
            - { name: config, mountPath: /config, readOnly: true }
      volumes:
        - { name: tmp, emptyDir: { sizeLimit: 1Gi } }
        - { name: keys, secret: { secretName: convert-stage-keys, defaultMode: 0440 } }
        - { name: config, configMap: { name: convert-stage-config } }
```

There is no HTTP health endpoint. The process is the health signal: it exits on conditions it can't safely continue
from, and Kubernetes restarts it. The pod is ready once the drain check lets its release in (see "Changing the
version" below): until then it takes no work, and a rolling update waits on it while the old pods finish.

### Autoscaling

Any number of pods can run: they share the work through the broker and the lease database. To scale them on the
backlog, use [KEDA](https://keda.sh) with a `ScaledObject` on the stage's input, which has a scaler for each
supported broker (Kafka consumer lag, SQS, Pub/Sub, Service Bus, RabbitMQ, Event Hubs, Artemis queue depth). On
Kafka:

```
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata: { name: convert-stage }
spec:
  scaleTargetRef: { name: convert-stage }
  minReplicaCount: 1                   # never 0: see below
  maxReplicaCount: 6                   # no more than the input topic's partitions
  triggers:
    - type: kafka
      metadata:
        bootstrapServers: <brokers>
        consumerGroup: <the stage's groupId>
        topic: <the split stage's output topic>
        lagThreshold: "20"                # records waiting per pod
```

- **Keep at least one pod.** The pod holding the duties lease reconciles: it finds the work whose messages were
  lost, which adds nothing to the backlog, so a stage scaled to zero would never be started to find it.
- **Remove `replicas` from the Deployment,** or each apply resets what KEDA scaled to.
- **On Kafka, give the input topic at least `maxReplicaCount` partitions:** a pod beyond that has nothing to read.
  Partitions can be added later, with the topic drained.
- **On Kafka 4.0 or later, add `groupProtocol=consumer` to the input's URI** (KIP-848), so that a rebalance, at
  each scaling, doesn't wait for every pod's next poll.
- Scaling down is safe, but not instant: a pod that stops leaves the records it hadn't stored under its claims,
  which expire after `sdh.stage.claim.ttl` (60 s). They are delivered again, and another pod converts them,
  about a minute late. Nothing is lost or converted twice.

### Control API

The control API (CONTROL-API.md) is this image in control mode: `control` after the image name. It runs as a
Deployment of its own beside the workers, so it stays up when they crash, are paused or are scaled down, and the
workers gain no inbound port. It takes no work, and holds only this stage's rights: the workers' Secret, keys and
ConfigMap, as they have them, with no more granted. It also needs:
- **Its settings:** a ConfigMap `sdh-control-convert` (below), mounted at `/control` and read after the workers' own.
- **Its certificate:** a TLS Secret `sdh-control-convert-tls` for the name your ingress reaches it by. TLS is always on.
- **Routing:** your ingress, inside your network only, routes `/pipelines/<pipeline>/stages/convert/` to the
  Service `sdh-control-convert`. The network policy lets in only the ingress controller's namespace (`<ingress-namespace>`).

Probes use a plain port, 8081, which serves only `/livez` and `/readyz`, with no data. It keeps no state of its
own, so two replicas share the work; 768 MiB each, half of it heap.

```yaml control
apiVersion: apps/v1
kind: Deployment
metadata: { name: sdh-control-convert }
spec:
  replicas: 2                          # for availability; any replica answers any call
  selector: { matchLabels: { app: sdh-control-convert } }
  template:
    metadata: { labels: { app: sdh-control-convert } }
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
          image: <registry>/convert-stage:<version>
          args: [control]
          env:
            - { name: SPRING_CONFIG_ADDITIONAL_LOCATION, value: "file:/config/,file:/control/" }
            - name: POD_NAME
              valueFrom: { fieldRef: { fieldPath: metadata.name } }
            - name: OTEL_RESOURCE_ATTRIBUTES   # each pod its own instance (OBSERVABILITY.md §2.2)
              value: "service.instance.id=$(POD_NAME)"
          envFrom:
            - secretRef: { name: convert-stage-env }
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
        - { name: keys, secret: { secretName: convert-stage-keys, defaultMode: 0440 } }
        - { name: config, configMap: { name: convert-stage-config } }
        - { name: control, configMap: { name: sdh-control-convert } }
        - { name: tls, secret: { secretName: sdh-control-convert-tls, defaultMode: 0440 } }
---
apiVersion: v1
kind: Service
metadata: { name: sdh-control-convert }
spec:
  selector: { app: sdh-control-convert }
  ports: [{ name: https, port: 8443, targetPort: https }]
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: { name: sdh-control-convert }
spec:
  podSelector: { matchLabels: { app: sdh-control-convert } }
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
      "[data.shape]": [sdh-data-shape]
      "[phi.break-glass]": [sdh-break-glass]
      "[audit.read]": [sdh-auditors]
      "[audit.admin]": [sdh-audit-admins]
      "[keys.admin]": [sdh-key-admins]
      "[data.admin]": [sdh-data-admins]
```

```sh
kubectl create configmap sdh-control-convert --from-file=application.yml
kubectl create secret tls sdh-control-convert-tls --cert=control.crt --key=control.key
```

### Operator commands

The image has no shell, so run the JVM directly:

```sh
kubectl exec <pod> -- java @/app/jvm.options @/app/container.options @/app/admin.args status --operator alice
```

`--operator` names who is running the command, for the audit log; on a host, `$SDH_OPERATOR` does the same.
`status` shows the duties lease, the items not yet complete, the records claimed now, and how far the reconciler
has checked (`reconciler`); `status --item <id>` shows one item and its records by state. It reads only the lease
database.

No admin command sends to a broker, so the admin needs no broker settings. An item lost after this stage is
reprocessed at the transform stage once that stage is built (STAGES.md §15.8.9); the producer's result is never sent
again (§15.8.7). `replay` went with §15.8.10 step 5.

#### Failures

`failures` lists the stage's open failures, newest first, by item, record number (`-1` is the item as a whole),
state, error code and offset; `--all` lists every state, and `--item-id <id>` one item's, with each change: who,
when, and whether a reason was given. It shows no content. A failure whose item the producer sent again as an exact
copy shows `resent=<n>` and when the last came, and its changes include `resent as <copy>`: the copy is processed
in full on its own, so its outcome may differ under the stage's current version.

`decline --item-id <id> --seq <n> --category <c>` records that a failure won't be corrected here, and whose it is to
fix: `producer` (they resend it), `set`, `pipeline` or `other`, kept in the clear (STAGES.md §15.9); `failures --state
DECLINED --category producer` lists those a producer is to resend. `reopen` takes a decline back. Each needs a
reason, read from standard input, never the command line, so it stays out of shell histories and the cluster's
audit log. Give `-i` to `kubectl exec`:

```sh
kubectl exec -i <pod> -- java @/app/jvm.options @/app/container.options @/app/admin.args decline --item-id <id> --seq -1 --category producer --operator alice < reason.txt
```

`resolve --item-id <id> --seq <n> --by <item>:<seq>` resolves a failure, open or declined, by the document its
producer confirms resent it when the resend named none (no `Replaces`): it is `SUPERSEDED` by that document only once
the document has passed this stage, and refused while it hasn't (STAGES.md §15.9). Documents are never matched by
content. For `--seq -1`, `--by` is an item, which must have ended here with no failure open or declined. `close
--item-id <id> --seq <n> --agreed` closes one as agreed with a producer who resent it but can't say which document it
was. Both count as resolving the failure, and each reads the ticket the producer's word or the agreement is kept under,
with any notes, from standard input, kept encrypted as a reason (`failure.resolved`, `failure.closed`).

`waiting [--days <n>]` lists the failures declined for the producer and not superseded since, declined at least
`--days` ago (14 by default), the longest waiting first, for following up with the producer (STAGES.md §15.9). Under
each are later documents of another item whose own identity (a C-CDA `setId`, an X12 claim's `CLM01`, a FHIR
Bundle's `identifier`, a CSV row's key column named by `sdh.stage.identity-column`) has the same keyed digest, as
`<item>:<seq>` with what became of each here: possible resends, to confirm with the producer before `resolve --by`.
Nothing is linked by them, no identifier is kept in the clear, and none is shown. The convert and transform stages
must be given the same `sdh.stage.identity-column`, counted from 0.

`producer-report --from <date|instant> --to <date|instant> [--csv]` makes the producer's failure report (STAGES.md
§15.9): each document that failed here in the span (at most 31 days, the first 1,000) and was declined for the producer
(`decline --category producer`), not since superseded by a resend or agreement, with the pipeline's name for it
(`<item>:<seq>`, which the producer's resend names in `Replaces`), its own identity (as `waiting` reads it, here in the
clear, for the producer only), the item's SHA-256 and when it landed, where the document starts and failed in the item,
its queue message, the error and its rule, and the issues the stage kept on its row, each by rule ID, line and column,
never a value. It is signed with the stage's key and sealed to the producer's key pinned by `sdh.results.recipient`
(`pem`, `sha256`, `kid`; it may be set with results off), so the operator can't read it, and printed on a line starting
`sdh-producer-report: ` for the operator to hand to the producer by the route agreed with them. With `--csv` the report
holds a CSV rendering, a line per issue. Run it at each stage: each keeps its own failures. Audited with the key's
SHA-256 and the count (`admin.producer_report`); needs `pipeline.operate`.
What the producer does with it, and exactly what they send back at each intake: UPSTREAM-CORRECTIONS.md (D23).

The reason (at most 4 KiB) is kept encrypted with the stage's records KEK, one entry per change, and is never
printed or logged (`failure.declined`, `failure.reopened`). They write only to the fail store. The stage's workers
count the change within a renewal interval: `item.converted` once none of the item's failures is open, else
`item.progress` again. Reopening a failure of an item already complete makes it incomplete again: `item.progress`
is sent (no result to the producer), and once nothing is open the item completes again under a message ID of its own
(`~c2`, `~c3`, …; STAGES.md §15.6e). The split stage reopening an item does the same here.

To see a record that failed conversion, for diagnosis, export it encrypted to your own key. Keep the private key
on your machine; only the public key goes to the pod:

```sh
openssl ecparam -name prime256v1 -genkey -noout -out operator.key && openssl ec -in operator.key -pubout -out operator.pem
kubectl exec -i <pod> -- java @/app/jvm.options @/app/container.options @/app/admin.args export --item-id <id> --seq <n> --operator alice < operator.pem | sed -n 's/^sdh-export: //p' > failed.jwe
```

`failed.jwe` is a JWE (`ECDH-ES+A256KW`, or `RSA-OAEP-256` for an RSA key; `A256GCM`) that only `operator.key`
opens, with any JOSE tool (for example `step crypto jwe decrypt --key operator.key < failed.jwe`). The export is
audited with the key's SHA-256. Delete `failed.jwe` when you're done.

`correct` is withdrawn (2026-12-13; STAGES.md §15.6c): the pipeline edits no data. A record the data broke is
declined for its producer (`decline --category producer`), who resends it naming what it replaces
(docs/UPSTREAM-CORRECTIONS.md). A correction submitted before then is kept as it was and still applied, as the next
revision here; `failures --item-id` shows each correction and what it came to.

`retry --item-id <id> --seq <n>` converts what failed again, unchanged, for a failure that wasn't the data's (a limit
raised, the converter fixed): it needs no input, and takes a failure that is `FAILED`. Within a renewal interval a
worker converts it as the record's next revision at this stage (`g1 r1.2`, then `r1.3`, …; STAGES.md §15.8.5), and
the failure becomes `SUPERSEDED` by that revision whether or not it passes. If it passes, it is stored as a new row
of `records` (`correction_of` naming the failed row, which stays), sent on as `record.stored` naming the failure it
resolves (`resolves`), and the item completes once nothing else is open; if it fails, its own failure, with the
retry's error code, is the one open.

`retry-run` retries, in one run, the failures one fault left once it is fixed (a release or set fixed, a limit
raised, a service back). It chooses failures that are `FAILED`, never declined ones, by `--code <code>`,
`--failed-by <version>` (as `failures` shows it) and `--failed-from`/`--failed-to <time>` (ISO-8601, the end
excluded), at least one of them, oldest first, at most `--limit` (100; at most 1,000). `--dry-run` lists what it
would retry and records nothing. Otherwise the reason is read from standard input and kept encrypted, each failure
is retried as `retry` does, and the run's ID is printed; every retry's audit events name it (`sdh.run_id`). A
failure that changed since it was chosen, or whose content is no longer kept, is skipped and counted.
`retry-run --status --run <id>` counts the run's retries by what they came to (`PENDING`, `PASSED`, `FAILED`).
The control API's `POST /retry-runs` and `GET /retry-runs/{runId}` do the same.

```sh
kubectl exec -i <pod> -- java @/app/jvm.options @/app/container.options @/app/admin.args retry-run --code <code> --dry-run --operator alice
kubectl exec -i <pod> -- java @/app/jvm.options @/app/container.options @/app/admin.args retry-run --code <code> --operator alice < reason.txt
```


#### Reprocess

`reprocess` converts again, under the version running now, records an operator chooses (STAGES.md §15.8.4):
`--item-id <id>[,<id>...]` the current piece at each place of the items in `split_records` (`--seq <n>` for one),
whether or not this stage has seen it, or `--made-by <version>` (with `--item-id` to narrow it) those whose current
row here was made by that version (`status --item` and `failures --item-id` show versions). `--dry-run` lists what
would be chosen and records nothing. Otherwise the reason is read from standard input, as for `decline`, kept
encrypted, and the run's ID printed:

```sh
kubectl exec -i <pod> -- java @/app/jvm.options @/app/container.options @/app/admin.args reprocess --item-id <id> --operator alice < reason.txt
```

The run's objects are a fixed list. Within a renewal interval the pods queue them, a batch at a time, each as its
place's next revision here (`g1 r1.2`, as a correction would be), and send each as `record.reprocess` to the
stage's own input (`sdh.stage.reprocess`, the same queue as `sdh.stage.input`), sealed to and signed by the stage
itself; the stage takes `record.reprocess` only when signed by its own key. A place that holds something newer by
then is refused (`superseded`), as is a piece no longer stored (`past_retention`). Each is converted, stored as a new
row of `records` (with `cause` `reprocess` and `run_id`), and sent on as `record.stored` with its revision and
`cause` (`kind`, `runId`, and `revisionOf`, the record it supersedes here). The producer hears nothing. A correction
still pending at a place chosen is warned of: processed after, it supersedes what the reprocess made.
`reprocess --status --run <id>` lists the run object by object (queued, refused and why, stored or failed, and
whether the output is the same as what it superseded); `reprocess --cancel --run <id>` cancels what isn't yet
queued. Audited as `admin.reprocess`, then `stage.reprocess_queued`, `stage.reprocess_refused`, `stage.reprocessed`
and `stage.reprocess_done`, and counted by `sdh.stage.reprocessed`. Without `sdh.stage.reprocess` and the stage's
own public keys the pods queue nothing, and the runs wait.


### Changing the version

The stage stamps each record with its version (STAGES.md §14.2): the build, the format's mapping, and a digest of
the settings that change the output. A pod's *release* is every version it would stamp: one per converter, and one
for formats it stores as split. Each pod checks its release when it starts, before it takes any work
(STAGES.md §14.4a), and is let in if it is:
- the stage's current release, or the first;
- the release current before it: a rollback;
- one whose new versions are each one some item is part way under already: a rollout begun;
- one under which nothing is part way that it wouldn't stamp: the stage has *drained* (a change to one format's
  mapping waits only on that format's items). An item is part way while it isn't complete and some of its records
  are stored but not all handled. An item waiting only on the split stage, and work waiting on an operator (open
  failures, pending corrections, queued reprocessing), never hold a release: each is made, when it runs, under the
  version running then;
- one an operator accepted (`version --accept`, below).

Otherwise it waits: not ready, taking no work, audited `stage.version_blocked` (how many items hold it, never which),
and checking again every `sdh.stage.version-check-interval` (1 minute). Pods already running aren't checked: they
go on finishing the items part way, so the rolling update waits on the new pod until they have. A release let in is
audited `stage.version_changed`, with how.

To change the version: pause what feeds the stage, wait until `drain-check` lists nothing part way, deploy, and
resume. `drain-check` (read only, in any pod) prints the pod's release and whether it would be let in now, the
current and previous releases, the items part way by version (counts and the first item IDs), and the work waiting
on an operator, which never holds a release back:

```sh
kubectl exec <pod> -- java @/app/jvm.options @/app/container.options @/app/admin.args drain-check --operator alice
```

`version` lists the releases let in, newest first. If a new pod waits and the change can't wait, accept its release
in that pod (a pod that isn't ready still takes `kubectl exec`), with the reason on standard input, kept encrypted
as a failure's reason is; it is audited `stage.version_forced`, and the pod is let in at its next check:

```sh
kubectl exec -i <new pod> -- java @/app/jvm.options @/app/container.options @/app/admin.args version --accept --operator alice < reason.txt
```

### After an outage

The pod holding the duties lease runs the reconciler: at startup, then every `sdh.reconcile.interval` (15 minutes).
It finds records split more than `sdh.reconcile.grace` (10 minutes) ago that this stage hasn't converted, rebuilds
their messages and converts them. It remembers how far it has checked, so after an outage it checks every day
since, a day at a time, saving its progress after each.

It can't tell a message still queued from a lost one, so it waits for the queue first. It waits
`sdh.reconcile.backlog-quiet` (15 minutes) after it starts, for the pods to begin receiving. Then it keeps waiting
while records older than the grace are still coming off the queue on any pod. When the queue has been quiet that
long, it rebuilds what is really lost.

So the first start after a long outage is slower than usual:
- **Lost records are converted last,** after the backlog has drained and the queue has been quiet for 15 minutes.
- **It then reads every day it missed:** a week down is seven days of record IDs to check.
- **If the backlog takes longer than `sdh.reconcile.max-deferral` (6 hours) to drain,** it goes ahead anyway. Then it
  converts records still on the queue, one at a time on the duties pod, while the other pods read them off the
  queue. Each record is still converted once, and the second copy is dropped as a duplicate. But the backlog drains
  more slowly, and a failed record it reaches first can't be placed in the producer's result
  (`stage.placement_unknown`; the record and its error are stored as usual, and the event's record number places
  it by hand). After that run it waits again. If you expect a longer drain, raise `max-deferral` for the restart.

What to watch (each event below carries `sdh.stage` = `convert`):
- **`status`'s `reconciler` line:** how far it has checked and how long ago. More than an hour behind, it warns: the
  duties pod is down (see the `duties` line), or it is waiting for the backlog or catching up.
- **`stage.reconcile_deferred`** (audit, `sdh.reason` `STARTING` or `BACKLOG`, `sdh.count` = minutes waited): a run
  that waited. Expect `STARTING` once after each start, and `BACKLOG` while a backlog drains.
- **`stage.reconcile_deferral_capped`:** it stopped waiting after `max-deferral`. On a normal day this means the
  queue is always more than the grace behind: add pods.
- **`stage.reconcile_catching_up` and `stage.reconcile_caught_up`** (audit, `sdh.count` = days): the start and
  end of a catch-up. A start with no end means the pod stopped part-way; the next run resumes from the last day
  checked.
- **`stage.records_recovered`:** a message was lost, unless it follows `reconcile_deferral_capped` (then it is
  mostly queued records).
- **`stage.item_total_missing`:** an item whose records are all converted but whose `item.split` hasn't come. Act
  only if it is still incomplete once the queue has drained: reprocess it at the split stage
  (`reprocess --item-id`), which cuts it again as its next generation.
- **Outage length against queue retention** (Kafka and Pub/Sub 7 days by default, SQS 4): longer, and queued
  messages are lost. Check the retention before a planned outage, and drain the queues first if you can: then the
  reconciler waits only its 15 minutes at startup.
- **Afterwards,** check that every item completed at the split stage also completed here (`stage.item_completed`).
- **Open failures:** `sdh.stage.failures_open` and `sdh.stage.failures_oldest_age` (seconds), by stage, for alerting
  on a failure no one has acted on. Each failure is audited once, `failure.failed`, by item and record number, with
  no content; its item stays incomplete (`item.progress`) until it is corrected or declined (STAGES.md §15.6).

A stage upgraded from a build without the watermark checks only the last `sdh.reconcile.lookback` (2 days) its first
time.

### Troubleshooting

A shell-less container can't be entered with `kubectl exec -- sh`. Attach a debug container instead (kubectl 1.27 or
later):

```sh
kubectl debug -it <pod> --image=busybox --target=convert-stage --profile=restricted
```

`--profile=restricted` lets it start in a namespace that enforces the restricted Pod Security Standard. It runs as
the stage's user and shares its processes, so the stage's files are under `/proc/1/root/`. The debug container stays
in the pod's spec, stopped, until the pod is replaced.

## Licenses

`legal/THIRD-PARTY.txt` lists every third-party component in `app.jar` with its licenses, copyright and notices.
`legal/licenses/` holds the license texts. Where a component is offered under a choice of licenses, all of them are
listed, and its "Elected license" line names the one Smile Digital Health distributes it under. Permissive licenses
(MIT, Apache, BSD, ISC, Creative Commons) are elected over any GNU General Public License or similar license.
