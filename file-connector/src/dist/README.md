# File Connector

Copyright (c) 2026 Smile Digital Health Inc. All rights reserved. See `legal/LICENSE`.

The file connector takes each healthcare file (C-CDA, X12, EDIFACT, FHIR, CSV and others) that a landing node has
landed, splits it into records, stores every record encrypted in Apache Iceberg tables, and announces each one on a
message queue with a signed, encrypted message. Files reach it only through a landing node (the
`landing-connector` distribution), which stores each one as received and tells the file connector about it with an
`item.landed` message. A piece it can't parse, or an item it can't split to the end, is stored as it is and kept in
the stage's fail store (`stage_failure` in its registry schema, audited `failure.failed`), and not announced; the
item then ends in `item.progress` instead of `item.split`, until every failure is corrected or declined
(STAGES.md §15).

In the first release only C-CDA and CSV are supported, tested end to end and at load; the other formats are
previews, which a buyer tests with synthetic data before relying on them (DEPLOYMENT.md, "Formats: what has been
tested").

This distribution contains no Java runtime. Run it on a host with Java 25, or build a container image from it
on a Java 25 base image of your choice.

## Contents

| Path | What it is |
|---|---|
| `app.jar` | The application |
| `bin/file-connector`, `bin/sdh-admin` | Start the connector, or run an operator command, on a host |
| `config/jvm.options` | JVM options the connector must run with (no heap or core dumps, no attach) |
| `config/application.yml.example` | Every setting, with defaults where they exist |
| `container/` | `Dockerfile` and container-only JVM options, for building an image |
| `native/linux-amd64/`, `native/linux-arm64/` | zstd and snappy native libraries, for containers with a `noexec` `/tmp` |
| `legal/` | `LICENSE`, `NOTICE`, `THIRD-PARTY.txt` (every bundled component, its licenses and notices), the license texts, and `sbom.cdx.json` (a CycloneDX software bill of materials for `app.jar`) |

## Verify what you received

Each release comes with a public key, `cosign.pub`, published by Smile Digital Health. Check the tarball's
signature before unpacking it, with [cosign](https://docs.sigstore.dev/) or with openssl alone:

```sh
cosign verify-blob --key cosign.pub --insecure-ignore-tlog=true \
  --signature file-connector-<version>-dist.tar.gz.sig file-connector-<version>-dist.tar.gz
openssl dgst -sha256 -verify cosign.pub \
  -signature <(base64 -d file-connector-<version>-dist.tar.gz.sig) file-connector-<version>-dist.tar.gz
```

The container image is signed in its registry, and its software bill of materials (OS packages and Java components)
is attached as a signed attestation:

```sh
cosign verify --key cosign.pub --insecure-ignore-tlog=true <registry>/split-stage@sha256:<digest>
cosign verify-attestation --key cosign.pub --insecure-ignore-tlog=true --type cyclonedx \
  <registry>/split-stage@sha256:<digest>
```

It also carries its build provenance (SLSA v1: what it was built from, by which builder) and its VEX (OpenVEX:
the vulnerabilities its scanner may report that Smile Digital Health has shown don't apply, and why), each a
signed attestation. The tarball's provenance is the file beside it:

```sh
cosign verify-attestation --key cosign.pub --insecure-ignore-tlog=true --type slsaprovenance1 \
  <registry>/split-stage@sha256:<digest>
cosign verify-attestation --key cosign.pub --insecure-ignore-tlog=true --type openvex \
  <registry>/split-stage@sha256:<digest>
COSIGN_MAX_ATTACHMENT_SIZE=2GiB cosign verify-blob-attestation --key cosign.pub --insecure-ignore-tlog=true \
  --type slsaprovenance1 \
  --signature file-connector-<version>-dist.tar.gz.provenance.json file-connector-<version>-dist.tar.gz
```

`COSIGN_MAX_ATTACHMENT_SIZE` lifts cosign's 128 MiB limit on the file checked, which the tarball exceeds. The
provenance's builder is `https://www.smiledigitalhealth.com/sdh/builders/workstation/v1`. What each step of
the chain proves, and how to require it at deployment, is in the release's chain-of-custody guide
(CHAIN-OF-CUSTODY.md).

Signatures aren't recorded in Sigstore's public transparency log, so `--insecure-ignore-tlog=true` is expected; the
public key is what you trust. A Kubernetes admission policy (for example Sigstore policy-controller or Kyverno) can
require the signature before the image runs.

## Requirements

- Linux on x86-64 or ARM64, with glibc.
- Java 25.
- PostgreSQL, for the item and duties leases and the items' checkpoints; it can be the JDBC catalog's database.
- An Iceberg catalog: REST (for example Apache Polaris) or JDBC.
- Object storage: Amazon S3, Google Cloud Storage or Azure Data Lake Storage Gen2. Of the S3-compatible stores,
  SeaweedFS is tested; MinIO is not supported.
- A message broker: Kafka, Amazon SQS, Google Pub/Sub, Azure Service Bus or Event Hubs, ActiveMQ Artemis or RabbitMQ.
- Keys: a local keystore and PEM files, or a KMS (AWS KMS, Azure Key Vault or HashiCorp Vault Transit). Google
  Cloud KMS is available but untested against the live service; contact Smile Digital Health before relying on
  it in production. Besides its own keys, the connector needs `landed-items-kek` (to read landed items), its inbox
  key pair (the landing node encrypts `item.landed` to the public half) and the landing node's signing public key.
  To reprocess (below), it also needs its inbox key's public half, pinned by its SHA-256
  (`sdh.crypto.keys.inbox.public-pem`, `.sha256`), and, with a local signing key, that key's public half
  (`sdh.crypto.keys.signing.public-pem`, `.sha256`); a KMS gives its own.
- A landing node for the intake, and the queue it sends `item.landed` on (`sdh.stage.input`).

Run as many instances per intake as you like. Each splits one item at a time, under that item's lease, so items are
split in parallel across instances and no item by two at once. An item whose instance crashed is taken up again, from
its checkpoint, when its message is delivered again. One instance at a time also finds landed items whose message was
lost and runs table maintenance; if it stops, another takes over within the lease's TTL (60 seconds by default).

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

In its count the stage also checks each item's documents against those its producer declared, where the landing
node kept a declaration (a manifest's or a push's document count; PIPELINE-ACCOUNTING.md §14), reading them from the
same schema. An item that differs is counted as not as declared, an exception, and still passes on.

Without the schema it counts nothing on its schedule; `interval: 0s` turns the schedule off. The periods and each
period's report are read through any stage's control API (`GET /api/v1/accounting/periods`). The landing node closes each period
and signs its report; this stage then stops counting it. After a period closes with exceptions, the stage keeps its failures' changes in it, and how many are still open, in the
shared schema for the landing node's signed amendments (PIPELINE-ACCOUNTING.md §13); the reference layout grants it that.

Any setting can also be given as an environment variable (`sdh.lease.jdbc.url` becomes `SDH_LEASE_JDBC_URL`) or as an argument (`--sdh.lease.jdbc.url=…`).

Records are stored as split, in their original form. Conversion to JSON and the producer's final results
(`sdh.results`) are the convert stage's (the `convert-stage` distribution), which reads what this stage sends.

## Run on a host

```sh
bin/file-connector                         # Java 25 on the PATH, or JAVA=/path/to/java
JAVA_OPTS=-Xmx2g bin/file-connector        # extra JVM options
SDH_OPERATOR=alice bin/sdh-admin status    # operator commands: status, restore, failures, waiting, producer-report, decline, reopen, resolve, close, export, retry, retry-run, release, reprocess
```

Run it under a service manager (for example systemd) that restarts it when it exits. The connector exits with
status 70 on conditions it can't safely continue from, and resumes where it stopped. At startup it waits for a key
service that is down or not serving, logging `crypto.kms_waiting`; a key or permission refused stops it at once.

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
docker build -f container/Dockerfile -t <registry>/split-stage:<version> .
```

The default base image is `gcr.io/distroless/java25-debian13:nonroot`, a Java 25 runtime with no shell or package
tools. To use another Java 25 image, add `--build-arg JAVA_IMAGE=<image>`, for example `eclipse-temurin:25-jre`. It
must be Linux with glibc, and `java` must be on the `PATH`. Pin the base image by digest for production, and rebuild
when it receives security updates.

The image runs as uid/gid 10001. It contains:
- the application in `/app`;
- these notices in `/app/legal/`.

The base image brings its own notices. For Debian-based images such as distroless, see
`/usr/share/doc/<package>/copyright`.

## Deploy on Kubernetes

The connector needs no data volume: files come from landing. It needs:
- **`/tmp`:** a writable `emptyDir` of about 1 GiB; `noexec` is fine. Uploads to object storage are staged here, with record data already encrypted.
- **`/run/secrets`:** the keys, as a read-only secret volume (local key mode only).
- **Configuration:** a ConfigMap mounted as `application.yml`, with `SPRING_CONFIG_ADDITIONAL_LOCATION` pointing at it.
- **Secrets:** a Secret whose keys are environment variable names, passed whole with `envFrom`. It holds
  `SDH_CRYPTO_KEYSTORE_PASSWORD`, `SDH_CRYPTO_KEYS_SIGNING_PASSPHRASE` (both local key mode only),
  `SDH_CRYPTO_KEYS_INBOX_PASSPHRASE`,
  `SDH_LEASE_JDBC_PASSWORD`, and whatever `application.yml` refers to as `${...}`, such as catalog and storage
  credentials.

```sh
kubectl create secret generic file-connector-keys --from-file=keks.p12 --from-file=signing.pem \
  --from-file=recipient.pem --from-file=inbox.pem --from-file=landing-signer.pem
kubectl create secret generic file-connector-env --from-literal=SDH_CRYPTO_KEYSTORE_PASSWORD=… \
  --from-literal=SDH_CRYPTO_KEYS_SIGNING_PASSPHRASE=… --from-literal=SDH_CRYPTO_KEYS_INBOX_PASSPHRASE=… \
  --from-literal=SDH_LEASE_JDBC_PASSWORD=…
kubectl create configmap file-connector-config --from-file=application.yml
```

```yaml
apiVersion: apps/v1
kind: Deployment
metadata: { name: file-connector }
spec:
  replicas: 2                          # any number: items are split in parallel
  strategy:                            # a new pod first, ready once the drain check lets it in; the old ones finish meanwhile
    type: RollingUpdate
    rollingUpdate: { maxSurge: 1, maxUnavailable: 0 }
  selector: { matchLabels: { app: file-connector } }
  template:
    metadata: { labels: { app: file-connector } }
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
        - name: file-connector
          image: <registry>/split-stage:<version>
          env:
            - { name: SPRING_CONFIG_ADDITIONAL_LOCATION, value: "file:/config/" }
            - name: POD_NAME
              valueFrom: { fieldRef: { fieldPath: metadata.name } }
            - name: OTEL_RESOURCE_ATTRIBUTES   # each pod its own instance (OBSERVABILITY.md §2.2)
              value: "service.instance.id=$(POD_NAME)"
          envFrom:
            - secretRef: { name: file-connector-env }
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
        - { name: keys, secret: { secretName: file-connector-keys, defaultMode: 0440 } }
        - { name: config, configMap: { name: file-connector-config } }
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
metadata: { name: file-connector }
spec:
  scaleTargetRef: { name: file-connector }
  minReplicaCount: 1                   # never 0: see below
  maxReplicaCount: 6                   # no more than the input topic's partitions
  triggers:
    - type: kafka
      metadata:
        bootstrapServers: <brokers>
        consumerGroup: <the stage's groupId>
        topic: <the landing node's topic>
        lagThreshold: "5"                # items waiting per pod
```

- **Keep at least one pod.** The pod holding the duties lease reconciles: it finds the work whose messages were
  lost, which adds nothing to the backlog, so a stage scaled to zero would never be started to find it.
- **Remove `replicas` from the Deployment,** or each apply resets what KEDA scaled to.
- **On Kafka, give the input topic at least `maxReplicaCount` partitions:** a pod beyond that has nothing to read.
  Partitions can be added later, with the topic drained.
- Scaling down is safe: an item a pod was splitting when it stopped is delivered again, and another pod resumes
  it from its checkpoint once the item's lease is released or has expired. Nothing is lost or split twice.
- **On Kafka, a pod holds its message while it splits the item,** so it doesn't poll meanwhile. The stage sets
  `maxPollIntervalMs` to 30 minutes unless the input's URI sets it: set it above your longest item's split
  time. An item taking longer is moved to another pod, which waits for it, and is announced again; nothing is
  lost, but its partition waits. On Kafka 4.0 or later, add `groupProtocol=consumer` to the URI (KIP-848), so
  that a rebalance, at each scaling, doesn't wait for a pod busy with an item.

### Control API

The control API (CONTROL-API.md) is this image in control mode: `control` after the image name. It runs as a
Deployment of its own beside the workers, so it stays up when they crash, are paused or are scaled down, and the
workers gain no inbound port. It takes no work, and holds only this stage's rights: the workers' Secret, keys and
ConfigMap, as they have them, with no more granted. It also needs:
- **Its settings:** a ConfigMap `sdh-control-split` (below), mounted at `/control` and read after the workers' own.
- **Its certificate:** a TLS Secret `sdh-control-split-tls` for the name your ingress reaches it by. TLS is always on.
- **Routing:** your ingress, inside your network only, routes `/pipelines/<pipeline>/stages/split/` to the
  Service `sdh-control-split`. The network policy lets in only the ingress controller's namespace (`<ingress-namespace>`).

Probes use a plain port, 8081, which serves only `/livez` and `/readyz`, with no data. It keeps no state of its
own, so two replicas share the work; 768 MiB each, half of it heap.

```yaml control
apiVersion: apps/v1
kind: Deployment
metadata: { name: sdh-control-split }
spec:
  replicas: 2                          # for availability; any replica answers any call
  selector: { matchLabels: { app: sdh-control-split } }
  template:
    metadata: { labels: { app: sdh-control-split } }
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
          image: <registry>/split-stage:<version>
          args: [control]
          env:
            - { name: SPRING_CONFIG_ADDITIONAL_LOCATION, value: "file:/config/,file:/control/" }
            - name: POD_NAME
              valueFrom: { fieldRef: { fieldPath: metadata.name } }
            - name: OTEL_RESOURCE_ATTRIBUTES   # each pod its own instance (OBSERVABILITY.md §2.2)
              value: "service.instance.id=$(POD_NAME)"
          envFrom:
            - secretRef: { name: file-connector-env }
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
        - { name: keys, secret: { secretName: file-connector-keys, defaultMode: 0440 } }
        - { name: config, configMap: { name: file-connector-config } }
        - { name: control, configMap: { name: sdh-control-split } }
        - { name: tls, secret: { secretName: sdh-control-split-tls, defaultMode: 0440 } }
---
apiVersion: v1
kind: Service
metadata: { name: sdh-control-split }
spec:
  selector: { app: sdh-control-split }
  ports: [{ name: https, port: 8443, targetPort: https }]
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: { name: sdh-control-split }
spec:
  podSelector: { matchLabels: { app: sdh-control-split } }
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
kubectl create configmap sdh-control-split --from-file=application.yml
kubectl create secret tls sdh-control-split-tls --cert=control.crt --key=control.key
```

### Operator commands

The image has no shell, so run the JVM directly:

```sh
kubectl exec <pod> -- java @/app/jvm.options @/app/container.options @/app/admin.args status --operator alice
```

`--operator` names who is running the command, for the audit log; on a host, `$SDH_OPERATOR` does the same.
`status` shows the duties lease and the items by state; `status --item <id>` shows one item's checkpoint.
`restore --item-id <id> --to /tmp < operator-public.pem` decrypts a landed item, checks its digest, and writes it into
the pod's `/tmp` sealed to your public key (EC P-256 or RSA, PEM, given on standard input, so use `kubectl exec -i`):
`/tmp/<id>.jwe`, one JWE a line, each a part of up to 8 MiB in order. Only the private key's holder can read it;
decrypt each line in turn with a JOSE tool (for example `step crypto jwe decrypt --key operator-private.pem`) and
join the parts. `--plaintext --ticket <ref>` writes it unsealed instead, for a break-glass case that needs it; the
ticket, the change or incident it is for, is audited. `kubectl cp` can't copy
out of this image, because it needs `tar`; read it through a debug container instead (below), from
`/proc/1/root/tmp/<id>.jwe`, and delete it when you're done.
No admin command sends to a broker, so the admin needs no broker settings: what the stage sends after an operator's
command, its pods send. An item lost between this stage and the convert stage is found by the convert stage's
reconciler, or reprocessed there (`reprocess --item-id` on the convert stage), which reads its records from
`split_records` whether or not they ever reached it (STAGES.md §15.8.9). `replay` went with §15.8.10 step 5.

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
`--days` ago (14 by default), the longest waiting first, for following up with the producer (STAGES.md §15.9). This
stage reads no document's identity, so it suggests no resend; the convert and transform stages do.

`producer-report --from <date|instant> --to <date|instant> [--csv]` makes the producer's failure report (STAGES.md
§15.9): each document that failed here in the span (at most 31 days, the first 1,000) and was declined for the producer
(`decline --category producer`), not since superseded by a resend or agreement, with the pipeline's name for it
(`<item>:<seq>`, which the producer's resend names in `Replaces`), its own identity where the piece can still be read
(such as a C-CDA `setId`), the item's SHA-256 and when it landed, where the document starts and failed in the item, its
queue message, the error and its rule, and the issue the stage kept, each by rule ID, line and column, never a value. It
is signed with the stage's key and sealed to the producer's key pinned by `sdh.results.recipient` (`pem`, `sha256`,
`kid`; it may be set with results off), so the operator can't read it, and printed on a line starting
`sdh-producer-report: ` for the operator to hand to the producer by the route agreed with them. With `--csv` the report
holds a CSV rendering, a line per issue. Run it at each stage: each keeps its own failures. Audited with the key's
SHA-256 and the count (`admin.producer_report`); needs `pipeline.operate`.
What the producer does with it, and exactly what they send back at each intake: UPSTREAM-CORRECTIONS.md (D23).

The reason (at most 4 KiB) is kept encrypted with the stage's records KEK, one entry per change, and is never
printed or logged (`failure.declined`, `failure.reopened`). They write only to the fail store. Within a renewal
interval a pod of the stage sends the item's end again, alone, under the item's lease: `item.split` once none of its
failures is open, so the convert stage can complete it, or `item.progress` with the new counts. An item still being
split counts the change when it ends. The stage notes when it last read an item's failures for its end
(`split_item.announced_at`), and sends the end again whenever one changed since.

To see what failed, for diagnosis, export it encrypted to your own key. Keep the private key on your machine; only
the public key goes to the pod:

```sh
openssl ecparam -name prime256v1 -genkey -noout -out operator.key && openssl ec -in operator.key -pubout -out operator.pem
kubectl exec -i <pod> -- java @/app/jvm.options @/app/container.options @/app/admin.args export --item-id <id> --seq <n> --operator alice < operator.pem | sed -n 's/^sdh-export: //p' > failed.jwe
```

For `--seq` from 0, `failed.jwe` holds the piece the splitter couldn't parse; for `--seq -1`, the whole item as
landed. It is a JWE (`ECDH-ES+A256KW`, or `RSA-OAEP-256` for an RSA key; `A256GCM`) that only `operator.key` opens,
with any JOSE tool (for example `step crypto jwe decrypt --key operator.key < failed.jwe`). The export is audited with
the key's SHA-256. Delete `failed.jwe` when you're done. `restore` also gives a landed item whole, into the pod.

`correct` is withdrawn (2026-12-13; STAGES.md §15.6c): the pipeline edits no data. A record the data broke is
declined for its producer (`decline --category producer`), who resends it naming what it replaces
(docs/UPSTREAM-CORRECTIONS.md). A correction submitted before then is kept as it was and still applied, as the next
revision here; `failures --item-id` shows each correction and what it came to. A piece's correction gave exactly one record, the piece's next revision
(`correction_of` naming the failed row, which stays); the item's (`--seq -1`) is cut as the item's next generation
(`cause` `correction`), and one older than the item's generation by then fails, `CORRECTION_SUPERSEDED`.

`retry --item-id <id> --seq <n>` processes what failed again, unchanged, for a failure that wasn't the data's (a
limit raised, the stage fixed): it needs no input, and takes a failure that is `FAILED`. A pod splits it within a
renewal interval as the next revision (for `--seq -1`, the next generation, cut from the item as landed), and the
failure becomes `SUPERSEDED` whether or not it passes (STAGES.md §15.8.5). If it passes, its records are sent on as
`record.split` with their revision, and the item's end is sent again; if it fails, its own failure, with the retry's
error code, is the one open.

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

A record that passed by a correction or retry names the failure it resolves in its `record.split` (`resolves`).
Reopening a failure of an item already complete (`reopen`) makes it incomplete again: the stage sends
`item.progress`, which the convert stage takes as reopening its own item, and once nothing is open the item
completes again, under a message ID of its own (`~c2`, `~c3`, …; STAGES.md §15.6e).

#### Reprocess

`reprocess` splits whole items again, from the start of the item as landed, under the version running now
(STAGES.md §15.8.4): `--item-id <id>[,<id>...]`, `--made-by <version>` (the items whose current generation was cut
under that version, which `status --item` shows), or `--landed-from <time> --landed-to <time>` (the items landed in
that range, ISO-8601 with the offset, such as `2026-11-09T00:00:00Z`, the end excluded; `--intake`, if given, must be
the stage's own). `--item-id` narrows the other two. `--seq` is refused: one record is reprocessed at the convert
stage. `--dry-run` lists what would be chosen and records nothing. Otherwise the reason is read from standard input,
as for `decline`, kept encrypted, and the run's ID printed:

```sh
kubectl exec -i <pod> -- java @/app/jvm.options @/app/container.options @/app/admin.args reprocess --landed-from 2026-11-01T00:00:00Z --landed-to 2026-11-02T00:00:00Z --operator alice < reason.txt
```

Within a renewal interval the pods queue the run's items, a batch at a time, each as its next generation (`g2`,
`g3`, …), and send each as `item.reprocess` to the stage's own input (`sdh.stage.reprocess`, the same queue as
`sdh.stage.input`), sealed to and signed by the stage itself; the stage takes `item.reprocess` only when signed by its
own key, and `item.landed` only when signed by another. An item is refused if it is past the generation chosen
(`superseded`), no longer in landing (`past_retention`), or has a `release` waiting (`release_pending`).

The new generation is cut from the start of the item. Its records are stored with `cause` `reprocess` and the run's
ID, sent on as `record.split` with their generation and cause, and its end as `item.split` of that generation; the
failures of the generations before are superseded. An item still being split when its next generation is queued is
stopped after the batch under way (`INTERRUPTED`, `split.generation_interrupted`, counted by
`sdh.split.generations_interrupted`), its end sent with `interrupted: true`, and then cut again; a `HELD` item is
interrupted the same way, with no `release`. The convert stage counts an interrupted generation's records but sends
nothing for it, and the producer hears of the item once, at its first report there, whatever its generation. A
whole-item correction pending for an item chosen is warned of: of the two, the one processed after supersedes the
other. `reprocess --status --run <id>` lists the run item by item (queued, refused and why, stored, failed or
interrupted); `reprocess --cancel --run <id>` cancels what isn't yet queued. Audited as `admin.reprocess`, then
`stage.reprocess_queued`, `stage.reprocess_refused`, `stage.generation_started`, `stage.reprocessed` and
`stage.reprocess_done`, and counted by `sdh.stage.reprocessed`. Without `sdh.stage.reprocess` and the stage's own
public keys the pods queue nothing, and the runs wait. An item landed but never split (its `item.landed` lost, and
the reconciler not yet past its grace) is chosen too, by `--item-id` or by landing time, and split as generation 2;
should its `item.landed` come after, it cuts nothing.

#### Held items

An item part way through splitting when the stage's version changed is held (`HELD`, `split.version_held`): pods
of the new version neither resume nor reconcile it. `status --item <id>` shows its checkpoint and version.
`release` ends the hold, with one of:

```sh
kubectl exec -i <pod> -- java @/app/jvm.options @/app/container.options @/app/admin.args release --item-id <id> --resume --operator alice
kubectl exec -i <pod> -- java @/app/jvm.options @/app/container.options @/app/admin.args release --item-id <id> --close --operator alice < reason.txt
```

`--resume` splits the rest of it under the version running now, so its records are made under two versions, which
its `item.split` names. `--close` ends it unfinished (`CLOSED`), with a reason, kept as a decline's: nothing more is
sent, the convert stage keeps it incomplete, and you land it again with landing's `resubmit`. Either is a request a
pod applies within a renewal interval, under the item's lease (`split.released` or `split.item_closed`); one for an
item that is no longer held is refused (`split.release_refused`). `status --item` lists the requests and what each
came to, without the reasons.


### Changing the version

The stage stamps each record and checkpoint with its version (STAGES.md §14.2): the build, the splitter, and a
digest of the split settings; that version is a pod's *release*. Each pod checks it when it starts, before it takes
any work (STAGES.md §14.4a), and is let in if it is:
- the stage's current release, or the first;
- the release current before it: a rollback;
- the version some item is being split under already: a rollout begun;
- a version no item is being split under but its own: the stage has *drained*. An item is part way while it is
  being split, archived or failed (`SPLITTING`, `ARCHIVING`, `FAILING`). An item waiting only on landing, a held
  item (`HELD`, see `release`), and work waiting on an operator (open failures, queued reprocessing) never hold a
  release; `drain-check` lists held items apart;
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

### Troubleshooting

A shell-less container can't be entered with `kubectl exec -- sh`. Attach a debug container instead (kubectl 1.27 or
later):

```sh
kubectl debug -it <pod> --image=busybox --target=file-connector --profile=restricted
```

`--profile=restricted` lets it start in a namespace that enforces the restricted Pod Security Standard. It runs as
the connector's user and shares its processes, so the connector's files are under `/proc/1/root/`, for example
`/proc/1/root/tmp`. The debug container stays in the pod's spec, stopped, until the pod is replaced.

## Licenses

`legal/THIRD-PARTY.txt` lists every third-party component in `app.jar` with its licenses, copyright and notices.
`legal/licenses/` holds the license texts. Where a component is offered under a choice of licenses, all of them are
listed, and its "Elected license" line names the one Smile Digital Health distributes it under. Permissive licenses
(MIT, Apache, BSD, ISC, Creative Commons) are elected over any GNU General Public License or similar license.
