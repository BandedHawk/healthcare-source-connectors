# The demo sandbox

A Kubernetes cluster on one workstation, laid out as a customer would run the pipeline, for demonstrating it under
realistic conditions: several nodes, failover, a replicated broker, a key service, network policies, the
restricted Pod Security Standard and telemetry. It isn't for load: the cluster is sized to show how the pipeline
behaves, not how fast it goes (for that, see §13 of [DESIGN.md](DESIGN.md)). Written 2026-11-05.

Everything runs through `scripts/sandbox.sh`. See [DEPLOYMENT.md](DEPLOYMENT.md) for why the stages are deployed
this way.

## Where it lives

All of it is on the sandbox disk named by `SDH_SANDBOX`, set in `~/.config/sdh/sandbox.env` (so that NetBeans and
Maven see it as well as the shell):

```sh
SDH_SANDBOX=/mnt/sandbox
```

| Path | What |
|---|---|
| `$SDH_SANDBOX/minikube/.minikube` | minikube's home for this project's profiles: `sdh-it` (the Docker VM for builds and integration tests), `sdh-k8s` (the single-node Kubernetes test, §15.2) and `sdh-demo` (this cluster). VM disks, ISO and caches. |
| `$SDH_SANDBOX/sdh-demo/state` | The sandbox's secrets (mode 700): database and S3 credentials, Vault's unseal key and root token, the stages' Vault tokens, the stages' inbox key pairs and the FHIR stage's, the sandbox CA. Made once and reused. **Never delete it while the cluster holds data**: what is stored can't be read without it. |
| `$SDH_SANDBOX/minikube/kube` | The profiles' kubeconfigs, one file each (`sdh-demo`, `sdh-k8s`). |

The scripts set `MINIKUBE_HOME` themselves (`scripts/minikube-home.sh`). For minikube used by hand, and for
anything started from the desktop, `~/.profile` sets the same home, with a default kubeconfig beside it, so
nothing minikube makes is kept in the home directory:

```sh
export MINIKUBE_HOME=/mnt/sandbox/minikube
export KUBECONFIG=/mnt/sandbox/minikube/kube/config
```

To reach a profile by hand, use its own kubeconfig:

```sh
KUBECONFIG=/mnt/sandbox/minikube/kube/sdh-demo minikube -p sdh-demo kubectl -- get pods -A
```

If the disk isn't mounted, the scripts refuse to run rather than fill the root filesystem.

## Size

The workstation has 32 threads and 30.6 GiB of memory, and runs Linux Mint's desktop, NetBeans and a browser.

| VM | Nodes | CPUs | Memory | Disk |
|---|---|---|---|---|
| `sdh-demo` | 3 | 6 each | 7.5 GiB (control plane), 6.75 GiB (each other) | 120 GB each |
| `sdh-it` | 1 | 8 | 8 GiB | 100 GB |
| `sdh-k8s` | 1 | 4 | 8 GiB | 40 GB |

Only one of them runs at a time: the cluster alone holds 21 GiB, and with `sdh-it` it would leave the desktop
too little (Memory, below). `images` therefore stops the cluster while `sdh-it` builds, and starts it again to
load them. The CPU count and disk apply when the cluster is first made (`SDH_DEMO_NODES`, `SDH_DEMO_CPUS`,
`SDH_DEMO_DISK`); the memory (`SDH_DEMO_CP_MEMORY`, `SDH_DEMO_MEMORY`, in MiB) is applied to the stopped VMs at
every `up`, with everything on them kept.

## Memory

Sized on 2026-11-07, after the control-plane node ran out of memory under load (Checked, below), so that neither
the workstation nor a node can be starved. Three rules, each enforced rather than hoped for:

**1. The VMs never take more than the host can spare.** A KVM guest takes memory from the host as it uses it and
doesn't give it back, so a VM ends up holding all it was given. Every script that starts a VM (`sandbox.sh up`,
`it-minikube.sh`, `build-image.sh`, `k8s-minikube.sh`) first checks, in `minikube-home.sh`, that the VMs already
running plus the new ones, each with 192 MiB of QEMU's own, stay within the host's memory less
`SDH_HOST_RESERVE` (9 GiB: the desktop with NetBeans and a browser open used 8.6 GiB), and that the host has
that much available now. If not, it refuses and names the VMs running.

| | MiB |
|---|---|
| Host memory | 31,370 |
| Kept for the desktop (`SDH_HOST_RESERVE`) | 9,216 |
| What the VMs may hold | 22,154 |
| The cluster: 7,680 + 2 × 6,912, plus 3 × 192 for QEMU | 22,080 |
| Left over | 74 |

`sdh-it` (8,192 + 192) doesn't fit beside it, nor does `sdh-k8s`.

**2. Each node offers pods only what it really has.** minikube tells each node's kubelet that the whole VM is
for pods, and turns off eviction; but a node's own use (the kernel, Docker, the kubelet, and minikube's root
filesystem, which is in memory) is about 1.5 GiB, and the control-plane node also runs Kubernetes' own pods,
which reserve nothing (the API server alone used 430 MiB). So every node was offered pods it couldn't hold, and
the kernel's out-of-memory killer, not Kubernetes, decided what to stop. `up` now sets each kubelet's
`systemReserved` to what was measured, and evicts pods when less than 256 MiB is free (minikube rewrites the
kubelet's configuration at each start, so `up` sets it each time). A pod that doesn't fit then waits, unscheduled,
rather than starving the node. Every pod's request equals its limit, so the scheduler's sums are what the pods
can use.

| Node | VM | Seen by Kubernetes | Kept from pods | Eviction | For pods |
|---|---|---|---|---|---|
| Control plane | 7,680 | 7,429 | 2,304 | 256 | 4,869 |
| Each other | 6,912 | 6,673 | 1,664 | 256 | 4,753 |

(The guest's kernel keeps about 250 MiB of each VM before Kubernetes sees it.)

**3. The control-plane node is for the shared services whose data is on it,** and KEDA. Their volumes are
node-local, so Postgres, SeaweedFS, Vault, Grafana LGTM and Kafka's first broker can only run there. `up` taints
it (`node-role.kubernetes.io/control-plane:NoSchedule`; those five tolerate it, and KEDA is pinned there) and
moves anything else off it, so that a restarting service always finds its memory free.

| On the control-plane node | MiB |
|---|---|
| Kafka (first broker; 384 MiB heap) | 768 |
| Grafana LGTM | 1,536 |
| SeaweedFS | 768 |
| Postgres | 512 |
| Vault (was 256, which it exceeded) | 384 |
| Kubernetes' pods that reserve some (etcd, CoreDNS, metrics-server) | 370 |
| KEDA's three pods (held to 128 MiB each; they ask 100 and may grow to 1,000; they use under 50) | 3 × 128 |
| Total, of 4,869 | 4,722 |

| On the other two nodes (since 2026-11-10, with the transform stage; resized 2026-11-30) | MiB |
|---|---|
| Kafka (two brokers) | 2 × 768 |
| Landing node (one pod, no standby) | 1,024 |
| Split stage, one pod (768 MiB heap; its README says 2 GiB, the samples are small) | 1,536 |
| Convert stage, one pod (its README says 2 GiB) | 1,024 |
| Transform stage, one to two pods (its README says 2 GiB; 1,088 until 2026-11-30) | 2 × 1,920 |
| OpenTelemetry collector | 256 |
| Producer | 64 |
| Total at most, of 2 × 4,753 = 9,506 | 9,280 |

A total isn't enough: a pod needs its memory on one node. Before the transform stage, the split and convert stages
had two pods each, one per node, and the busier node held a Kafka broker, a split pod, a convert pod, and at worst
the landing pod, the collector and the producer too: 4,672 of its 4,753, with no room for anything more. In a
test run, with both convert pods already up, neither node had the 1,536 MiB a second split pod needs, and it
waited for minutes.

So the transform stage's room was found by holding the split and convert stages to one pod each (decided with the
user, 2026-11-10; STAGES.md §17.10.9, 4e), which frees 2,560 MiB:
- **The split pod and the convert pod run on different nodes** (a required anti-affinity between the two, in
  `splitter-patch.yaml` and `convert-patch.yaml`), and the transform stage's two pods on different nodes too
  (`fhir/transform-patch.yaml`). Until 2026-11-30 that was all, and each node had room for a 1,088 MiB transform
  pod however the pods arrived: the busier node held a Kafka broker (768), the split pod (1,536), at worst the
  landing pod, the collector and the producer (1,344), and a transform pod (1,088): 4,736 of its 4,753.
- **1,088 MiB was too little for an operator command** beside the stage. A command runs a second JVM in the pod
  (`container.options`); the stage used about 625 MiB idle and up to 909 under load, and a command scanning the
  records (the `patients` listing, `patients-index`) was killed by the kernel even with a 192 MiB heap (Checked,
  the patient index). So since 2026-11-30 the transform pods have **1,920 MiB**, and the other pods are placed
  so both nodes have room for one: the **landing pod goes beside the convert pod** (a preferred anti-affinity
  to the split pod, `landing-patch.yaml`), and the **collector and the producer go beside a split pod and never
  beside the convert pod** (a required affinity to the split pod and a required anti-affinity to the convert pod,
  in any namespace, `infra/telemetry.yaml`, `producers/producer.yaml`). Until 2026-12-20 they had only the
  anti-affinity, and with convert held at none (the checks, the harness) nothing kept them off the landing pod's
  node: placed there, they left convert no worker, and it stayed Pending (the demo's convert after the harness, the
  harness's own during it). While no split pod runs (the harness holds the demo's until its own starts) they wait,
  and both are replaced by stopping the old pod first (`strategy: Recreate`), as a new one may find no room beside
  it. After the harness, `release_demo` also checks that the demo's stages were placed: if one still has no room
  after 90 s, it stops the collector and the producer until the stages are placed, then starts them again. The convert pod's node: a broker, the convert pod, the landing pod and a transform
  pod, 768 + 1,024 + 1,024 + 1,920 = 4,736 of its 4,753. The split pod's: a broker, the split pod, the collector,
  the producer and a transform pod, 768 + 1,536 + 256 + 64 + 1,920 = 4,544. 1,920 is the most the convert pod's
  node can give.
- **The landing pod's placement is only preferred,** so that with a worker lost it still moves to the other (Checked,
  losing a node). If it ends up beside the split pod (3,648 there, leaving no room for a
  transform pod), the transform stage's pod for that node waits, unscheduled, and the stage runs on one pod until the
  landing pod is moved back (`kubectl -n sdh-<pipeline> delete pod -l app=landing`, once the split pod's node
  is back). The collector and the producer, required to keep away from the convert pod, wait with the split pod
  when its node is lost, as the split pod does.
- **The split and convert stages are updated by stopping the old pod first** (`maxSurge: 0`), since a new pod
  can't be placed beside the old one: the stage pauses for the restart, and its messages wait in Kafka.

The pods do use their memory: under load the convert pods used about 940 MiB of their 1,024, the landing pod 896
of its 1,024, and the split pods 1,170 of their 1,536.

**The control harness's pipeline** (`harness-up`, since 2026-11-22, below) doesn't fit beside the demo pipeline,
so `harness-up` stops the demo pipeline first: its landing node scaled to none, and KEDA held at none for its
stages (`autoscaling.keda.sh/paused-replicas: "0"`); their items wait in Kafka and the registries.
`harness-down` starts it again. The harness pipeline has no transform stage, and a control API for each stage:

| On the other two nodes, while the harness runs | MiB |
|---|---|
| Kafka (two brokers) | 2 × 768 |
| Landing node, split stage, convert stage (one pod each, as above) | 1,024 + 1,536 + 1,024 |
| Control APIs, one pod a stage (the READMEs say two, of 1,536 each since 2026-12-02; `deploy_controls` sets 768, half of it heap) | 3 × 768 |
| The harness issuer's key set (busybox `httpd`) | 16 |
| OpenTelemetry collector and producer | 256 + 64 |
| Total, of 9,506 | 7,760 |

However the pods are placed, a node has room: the split pod's node holds a broker, the split pod, the collector,
the producer and up to two control pods (4,160 of 4,753), the convert pod's a broker, the convert pod, the landing
pod, up to two control pods and the key set (4,368); three control pods need only that each node take one or two.
`control-modes-check` adds a fourth control pod (768) for as long as the harness pipeline is up; it went beside the
split pod, whose node then held two control pods. A rerun deletes it first: there is no room for a second of its
pods while one rolls.

**The control gateway** (`gateway-up`, since 2026-11-30, below) takes the room of the demo pipeline's transform
stage, whose workers it holds at none (KEDA's `paused-replicas: "0"`) until `gateway-down`:

| In place of the two transform pods (2 × 1,920) | MiB |
|---|---|
| The transform stage's control API, one pod (its README says two, of 1,536: room for a replay, DEBUG-ACCESS.md §13.10) | 1,536 |
| Its second control API, in `mtls` mode, one pod (768, as the harness's; it runs no replay) | 768 |
| Envoy Gateway's controller (it asks for 256 and may grow to 1,024: held to 384) | 384 |
| The gateway's Envoy pod: Envoy, and its shutdown manager (which asks for 32 and sets no limit) | 256 + 32 |
| The test issuer's key set | 16 |
| Total, of 3,840 | 2,992 |

A control pod takes one transform pod's place on one worker; the gateway's two pods and the other control pod the
other's (672 + 768 of 1,920).

## Using it

```sh
scripts/sandbox.sh up        # make or start the cluster and the shared services (about 10 minutes the first time)
scripts/sandbox.sh images    # build the four customer images in sdh-it (the cluster stopped), push them to its registry
scripts/sandbox.sh deploy    # deploy each pipeline's landing node, split, convert and transform stages
scripts/sandbox.sh check     # push the sample C-CDA documents through, and check the result
scripts/sandbox.sh push ccda-push some.xml   # push your own files (synthetic or de-identified only)
scripts/sandbox.sh scale-demo [count]   # push count copies of the samples (300), and watch KEDA scale the transform stage out
scripts/sandbox.sh status    # nodes, pods, topic counts, scaling
scripts/sandbox.sh harness-up     # stop the demo pipeline, deploy the control harness's pipeline (scripts/harness.sh does this)
scripts/sandbox.sh harness-down   # remove the harness pipeline and all it stored, start the demo pipeline again
scripts/sandbox.sh control-modes-check   # after harness-up: a second, mtls control Deployment on the split stage
scripts/sandbox.sh images-before 4be6a88   # build the same images from an earlier commit, as the release before
scripts/sandbox.sh going-back   # current release, then the release before over its tables, then current again
scripts/sandbox.sh gateway-up     # hold the transform stage at none, put its control API behind Envoy Gateway
scripts/sandbox.sh gateway-check  # try the control API through the gateway
scripts/sandbox.sh debug-access-check  # try debug access, DA1 to DA7 and tier 0x, through the gateway
scripts/sandbox.sh access-log-check    # the access log end to end (ACCESS-LOG.md §10), through the gateway
scripts/sandbox.sh labels-check        # DS4P labels end to end (DS4P-TAGGING.md §8); brings the gateway up itself
SDH_PIPELINES=csv-files scripts/sandbox.sh deploy        # the CSV pipeline alone (the C-CDA one held at none)
SDH_PIPELINES=csv-files scripts/sandbox.sh labels-check  # the same on CSV files from the intake bucket
SDH_PIPELINES=csv-files scripts/sandbox.sh csv-privacy-check  # a CSV feed's privacy end to end (CSV-PRIVACY.md §9)
scripts/sandbox.sh csv-privacy-check   # on the C-CDA pipeline: a patient no restriction can find, and its alert
scripts/sandbox.sh lockbox-check       # the lockbox end to end, with failures and a restore (SOAK-TESTS.md §5)
scripts/sandbox.sh lockbox-gold-check  # lockbox-check's gold check alone
#   with SDH_LABEL_FACILITY='urn:oid:2.16.840.1.113883.19.5|ORG-D' it also checks the Part 2 facility's labels, on
#   documents landed since SDH_LABEL_SINCE=2026-12-24T00:00:00Z (older ones have NORDSCLCDS, set then)
scripts/sandbox.sh lockbox-keys-check  # its register at a purge, moved to a second key and rebuilt without the first
scripts/sandbox.sh lockbox-session-check  # the AWS session's lockbox and restore tool, tried whole
scripts/sandbox.sh close-drill-check   # the session's purge, close and landing-restart drill, tried whole (15 min)
scripts/sandbox.sh session-alerts-check  # the session's alert rules, and the lockbox's alerts seen firing (25 min)
SDH_ALERT_TOOLS=<folder> scripts/sandbox.sh observability-check  # causes alerts, sees them sent (3 h; §5.4 of the review)
scripts/sandbox.sh observability-check undo  # puts back what a stopped run left
scripts/sandbox.sh soak 24             # the soak test for 24 hours (SOAK-TESTS.md §3); `soak undo` puts its clocks back
scripts/sandbox.sh revocation-check    # after harness-up: fetched revocation lists and an OCSP responder
scripts/sandbox.sh row-security-check  # each stage's login against the Iceberg catalog's row security
scripts/sandbox.sh node-loss-check     # a worker VM destroyed mid-load (300 documents); every item ends once
scripts/sandbox.sh recent-check        # all of SOAK-TESTS.md §5 in order, then the harness; one report in state/
scripts/sandbox.sh accounting-check    # after check, gateway-up: accounting with transform and gold, receipts, a drill
scripts/sandbox.sh key-overlap-check   # replace convert's inbox key with an overlap (KEYS.md §5), then put it back
scripts/sandbox.sh split-kill-check    # kill split's pods mid-item (no grace); each record ends once
scripts/sandbox.sh gateway-down   # remove the gateway and the control API, let the transform stage scale again
scripts/sandbox.sh grafana   # http://localhost:3000, user admin, password in state/secrets/grafana
scripts/sandbox.sh stop      # stop the VMs; `up` starts them again with everything kept
scripts/sandbox.sh delete --yes   # delete the cluster and its volumes (state/ is kept)
```

The cluster stays running after `up` and `deploy`; stop it when the demo is over. `images` stops `sdh-it`
afterwards unless `SDH_IT_STOP=0`. `deploy` restarts a stage's pods when its settings change, not only its
image: each Deployment carries a digest of the stage's settings file (and the transform stage's set) as the
annotation `sdh.sandbox/settings`, since a pod reads its settings once, at startup. Before 2026-11-11 a change
to settings alone needed `kubectl rollout restart`.

## Layout

```
 sdh-producers         sdh-ccda-push (one namespace per pipeline)                         sdh-fhir
 ┌──────────┐ mTLS  ┌───────────────────┐ item.landed ┌──────────┐ split ┌─────────┐ records ┌──────────────┐
 │ producer ├──────►│ landing (one pod) ├────────────►│ splitter ├──────►│ convert ├────────►│ transform    │
 └──────────┘ push  │                   │  Kafka      │  1 pod   │ Kafka │  1 pod  │  Kafka  │ 1–2 pods     │
                    └─────────┬─────────┘                  │ silver           │ silver       └──────┬───────┘
                              │ bronze                     │                  │                     │ gold
 sdh-infra   ┌────────────────▼────────────────────────────▼──────────────────▼─────────────────────▼───────┐
             │ SeaweedFS (S3)   Postgres (catalog, leases, stage registries)   Kafka ×3   Vault (Transit)   │
             │ OpenTelemetry collector → Grafana LGTM                                                       │
             └──────────────────────────────────────────────────────────────────────────────────────────────┘
```

**Nodes and storage.** Three nodes, Calico for networking (minikube's default network doesn't enforce network
policies). Volumes are node-local (`local-path`, `deploy/sandbox/cluster/`), on each node's disk, which is on the
sandbox disk; a pod with a volume runs on its volume's node, as with local disks in production. Volumes are kept
when their claim is deleted (`Retain`).

**Shared services** (`sdh-infra`, `deploy/sandbox/infra/`):
- **Postgres:** the Iceberg JDBC catalog, the leases, and each stage's registry of its items and records (a schema
  per stage and pipeline: `split_<pipeline>`, `convert_<pipeline>`). Each stage logs in as its own role, but all
  act as `sdh_catalog`, because a JDBC catalog keeps every namespace in the same tables.
- **Kafka:** three nodes (KRaft), one per cluster node; every topic has three replicas and needs two for a write.
  Topics are made by the script, as a customer's broker team would; brokers don't create them. The stages' inputs
  (`<pipeline>.landed`, `<pipeline>.split`, `<pipeline>.records`) have six partitions, the most pods KEDA could
  give a stage; the rest have one. A topic made with fewer is given more by `up` (partitions are only ever added; do it drained).
- **KEDA** (namespace `keda`, version pinned in the script, its manifest checked against a pinned SHA-256 and kept
  in `$SDH_SANDBOX/sdh-demo/downloads/`): scales the stages on their Kafka consumer lag (below).
- **SeaweedFS:** S3 object storage, a bucket per medallion layer (below). Each bucket takes 7 volumes when it is
  first written; `-volume.max=80` leaves room for the harness's three beside the demo's four and the empty
  collection (42). At 50 the harness's audit bucket got none, and every write to it failed with 500 InternalError
  (SeaweedFS's log: "create 7 volume, created 0", 2026-12-20). Volumes are sparse: the limit costs no disk.
- **The first node's disk fills with old images.** Each `images` leaves the set before it in the node's Docker: on
  2026-12-28 about 390 images took 89 GB of 105, SeaweedFS stopped taking writes ("No writable volumes") and landing
  answered every push 503. Removing old sets (`docker rmi`, never one named in `state/*.env`) brought it back at once.
- **Vault:** the Transit engine holds every KEK and signing key (`vault-transit`, design §7.4); none leaves it.
  Each stage has a token whose policy allows only its own keys.
- **OpenTelemetry collector and Grafana LGTM:** the stages export to the collector, which passes it to Grafana's
  all-in-one backend (Tempo, Prometheus, Loki). Only allow-listed attributes and audit events leave the stages.

**A pipeline** (`sdh-<pipeline>`, `deploy/sandbox/pipeline/`): each stage is deployed from the Deployment in its
README, as customers get it, with the image by digest from the cluster's registry, and with what a production
cluster adds around it (kustomize patches): requests equal to limits, the push port and its Service, and a TCP
readiness probe. The landing node runs as one pod, with no standby (decided 2026-11-07, for memory): if it dies,
Kubernetes starts another, on another node if its node is gone, and it lands once the old pod's lease has
expired. The split stage (Deployment `splitter`), the convert stage (`convert`) and the transform stage
(`transform-<pipeline>` in `sdh-fhir`) are scaled by KEDA (`deploy/sandbox/pipeline/scaling.yaml`,
`deploy/sandbox/fhir/scaling.yaml`) on their consumer groups' lag: another pod for each 5 items waiting to be
split, 5 records waiting to be converted, or 5 to be mapped. The memory has room for one split and one convert pod
and up to two transform pods (above), so only the transform stage goes beyond one. Never fewer than one: the pod
holding a stage's duties runs its reconciler, and a lost message adds no lag, so a stage scaled to nothing would
never be woken to recover it. Back to one pod two minutes after the backlog is gone. The script leaves their
replica count to KEDA, so a `deploy` doesn't reset it. The landing node is never scaled: it lands serially, and
never more than one pod is in service, since landing in parallel could land a file twice. The stages have less
memory than their READMEs say (above). The default pipeline is `ccda-push`: C-CDA documents
pushed over HTTPS with mTLS.

**Producers** (`sdh-producers`): a pod with its own client certificate from the sandbox CA, which pushes files.

**The control harness's pipeline** (`sdh-harness`, `deploy/sandbox/harness/`; `scripts/harness.sh sandbox`,
CONTROL-API-DESIGN.md §15.11): a pipeline named `harness`, deployed as any other but with a landing node, split
and convert stages of one pod each (no KEDA, no transform stage), and beside each its control API, from the
Deployment, Service and network policy in the stage's README ("Control API"), with one replica. The harness
reaches the control APIs and the store through port-forwards, pushes from the producer pod, and signs its tokens
with a key kept in `state/keys/harness-issuer.pem`, whose key set a pod (`jwks`) serves to the control APIs
alone. Its stages have their own database roles, S3 keys, Vault tokens and KEKs (two each, for the rotation
scenario), made by `up` with every pipeline's, and do maintenance every 20 seconds; their reconcilers wait 30
seconds and look every minute (10 and 15 minutes by default). It has a database of its own, `sdh_harness`, and
buckets of its own, `sdh-harness-bronze` and `sdh-harness-silver`, which keep object versions (the harness turns
versioning on), so that the restore scenario can restore its database whole without touching the demo's; the
landing node keeps its tables in a schema of its own (`landing_harness`). Its scenarios erase it, so it is made
afresh each time: `harness-up` makes its database and buckets, and `harness-down` drops the database, deletes the
buckets with every version in them, its topics and groups, and the namespace. Its Vault keys stay, as no Vault
key can be deleted.

**The control gateway** (`gateway-up`, `deploy/sandbox/gateway/`; CONTROL-API-DEPLOYMENT.md §2.2): the first
pipeline's transform stage's control API, from the Deployment, Service and network policy in the stage's README
("Control API"), renamed for the pipeline (`sdh-control-transform-<pipeline>`, in `sdh-fhir`), with one replica,
behind Envoy Gateway (namespace `envoy-gateway-system`, its release's `install.yaml` pinned by checksum, the
Gateway API's CRDs with it). The gateway ends the caller's TLS with a certificate from the sandbox CA, routes
`/pipelines/<pipeline>/stages/transform/` to the control Service with the prefix stripped and a 30-minute request
timeout (an HTTPRoute), and reaches the pod over TLS, verified against the sandbox CA by the Service's name (a
BackendTLSPolicy). The control API takes tokens from the control harness's test issuer, whose key set a `jwks` pod
in `sdh-fhir` serves to it alone, and sets `sdh.control.public-base-path` to the route's prefix. `gateway-check`
(`scripts/control-gateway-check.py`) reaches the gateway through a port-forward and checks: the read operations,
the support bundle, the pod's 401 and 403 coming back as they were, a path outside the prefix not routed, a drain
whose `Location` is under the prefix and is followed as it is until the operation is done, a resume, and no token
in the gateway's log. The same gateway has a second listener, `push` (8443), that passes TLS through by its name
(a TLSRoute, `deploy/sandbox/gateway/push.yaml`, after `deploy/reference/perimeter/push-gateway.yaml`) to the first
pipeline's landing node, and `gateway-check` then pushes through it: the certificate served is the landing node's
own, a push without a client certificate is refused, another name reaches nothing, and the producer's push is
landed with a receipt. All passed on 2026-11-30. kubectl's port-forward ends after a connection the gateway resets,
so each of those probes opens its own. A third listener, `control-mtls` (9443), passes TLS through by its name (a
TLSRoute, `deploy/sandbox/gateway/control-transform-mtls.yaml`) to a second control API for the same stage,
`sdh-control-transform-<pipeline>-mtls`, made from the same README Deployment in `mtls` mode as `control-modes-check`
makes the split stage's (below), its clients' CA and revocation list made afresh by `gateway-up`. `gateway-check`
then runs `scripts/control-modes-check.py` across the two through the gateway: the token one through the HTTPS
route, the mtls one by its Service's name (`--mtls-name`), at the node port of the node running the Envoy pod
(Envoy Gateway's Service keeps external traffic on the node it reached, `externalTrafficPolicy: Local`, and a
port-forward would end at the first handshake refused). The certificate served must be the control pod's own; all
21 checks passed on 2026-11-30. Run `deploy` before `gateway-up`, not while the gateway is up: `deploy` waits for a
transform pod to start, and `gateway-up` holds them at none. The gateway holds no state; `gateway-down` removes it
whole, Envoy Gateway and its CRDs included.

**The access log** (`access-log-check`, with the gateway up; ACCESS-LOG.md §10): the demo pipelines keep it
(`ontario-phipa`, the subject register's own Vault key `<p>-access-subjects`; the harness pipeline doesn't, having
no transform stage), with `profile: none`, so the jurisdiction's start checks aren't tried here: their tests are
`ComplianceRulesTest` and `RegisterRetentionGuardTest`. Push `alice-newman-uscdi-v3.xml` and let it reach gold
before `gateway-up` holds the transform stage. `scripts/access-log-check.py` then asks her log through the gateway
and checks each row names her, and that the split, convert and transform stages' `audit-find`, for the items and
records the rows name, give the same events one for one (the log's own earlier runs among them, each naming its run); asks it
again and finds the first run as a view; asks a span's log, refused to its requester's own approval, approved by a
second person, fetched once and opened; asks the review with a threshold of one, finding the privacy reader; and
checks no answer outside a sealed part, and no event, holds her identifier or name. Landing's journal is in the log
but has no control API here, so it isn't compared.

**The CSV pipeline and security labels** (since 2026-12-21, DESIGN.md (kc)). A pipeline named `csv-…` (`csv-files`)
lands CSV files from its folder of the bucket `sdh-intake` (a bucket intake: recursive, `include: "**/*"`, deleted
once landed, claimed by `.sdh-owner`; no push port, so no readiness probe), splits and converts them with a header
row, and maps them with `csv-labels`, which `images` makes with the WSTL set kit from its CSV template plus four
label columns (`scripts/csv-labels-set.py`). Only one demo pipeline fits in memory: `deploy` holds every other
deployed one at none (its namespace annotated `sdh/held`) and starts the ones named, so switch with
`SDH_PIPELINES=csv-files scripts/sandbox.sh deploy` and back with `scripts/sandbox.sh deploy`. Each kind's labels
are `deploy/sandbox/pipeline/labels-ccda.yml` and `labels-csv.yml`, appended to split's, convert's and transform's
settings. `labels-check` runs on the first pipeline with its transform stage running (not with the gateway up: it
brings the gateway and split's and convert's control APIs up, and down, itself); `SDH_LABELS_AGAIN=1` runs its
control-API half again on the last run's items (`$STATE/labels-check-<pipeline>.json`). `check` is for a C-CDA
pipeline only.

**The lockbox** (`lockbox-check`; LOCKBOX.md §9, SOAK-TESTS.md §5) runs on the first pipeline with its transform
stage running, and brings the gateway up and down itself, three times. The demo pipelines' transform stage keeps
the register (`restrictions-kek`, a Vault key of its own) and reads a consent feed from `consents/<pipeline>/` in
the intake bucket, signed with the sandbox's consent key (`$STATE/keys/<pipeline>-consent-signer.pem`); its
maintenance interval is 10 minutes, not the hour, so the second pass comes soon. Split's and convert's operator
views ask the register (`restrictions-schema`). Gold is read by the gold check's lockbox mode as a Job
(`deploy/sandbox/fhir/gold-check.yaml`), as gold's own reader: login `gold_reader_<prefix>` with the role
`restrictions_reader_<prefix>`, store key `gold-reader-<pipeline>` (gold only), and a Vault token that unwraps gold's
records only. It holds the transform stage at none while it reads. The register's restore is of its tables only:
the demo pipelines share one database and their buckets keep no versions, so a whole restore is the harness's, and
on AWS drill A3.

**The lockbox's keys** (`lockbox-keys-check`, which `lockbox-check` runs at its end; DESIGN.md (km), (kn)) sets the
transform stage's maintenance interval to a minute while it runs, and its `restrictions-kek` to a second Vault key,
`<pipeline>-restrictions-2`, made once and kept. It takes the first key out of the stage's Vault policy, empties the
register and rebuilds it from the control log, and asks for a purge of a restricted item. At the end, whatever
failed, it moves the register back to the first key and puts the settings and the policy back; if rows are left under
the second key it says so and leaves the stage both keys. It brings the gateway up and down once.

**The AWS session's lockbox tool** (`lockbox-session-check`; DESIGN.md (kq)) tries every command of
`deploy/aws/k8s/pipeline/lockbox.sh` here before a paid session relies on it: restrictions by the feed and the CLI,
changes and an override after a restore's point, the register's tables put back to that point with every stage
stopped, each stage checked and repaired in a one-off pod under the `hipaa` profile's CLI rules, and the register
moved to the second key and back. It needs no gateway, and puts the settings and the policy back at its end.

**The AWS session's close drill** (`close-drill-check`; DESIGN.md (lj)) tries every command of
`deploy/aws/k8s/pipeline/close-drill.sh`: a five-minute period with a failure and a purge in it closed, its signed
report checked and the failure acknowledged; then landing's last item purged, landing restarted, and another document
landed. Each operator command runs in a pod of its own. It needs no gateway, sets five-minute periods and a 20-second
maintenance interval while it runs, and takes them away again at its end.

**The AWS session's alerts** (`session-alerts-check`; DESIGN.md (kr)) runs the PoC's own Prometheus settings and the
reference rules in a second Prometheus in the `lgtm` pod, which reads the stages' series from the first. It causes
the three lockbox alerts with `lockbox.sh drill` and waits until each fires: about 25 minutes, 15 of them the time
`SdhRestrictionResolvingTooLong` must hold. The register is unreadable for a few minutes meanwhile, when the
transform stage's batches fail and are tried again.

**Revocation over the network** (`revocation-check`, after `harness-up`; DESIGN.md (ks)) runs
`deploy/aws/k8s/harness/revocation.sh` on the harness pipeline's landing node: a good client is refused while neither
the list server nor the OCSP responder can be reached, and let in once they can; a client on the fetched list, and
one the responder says is revoked, are refused, each audited with where the answer came from. The two revocation
alerts' expressions are asked of the sandbox's Prometheus. The node's settings are put back at the end.

**The catalog's row security** (`row-security-check`; DESIGN.md (kt)) runs `deploy/aws/k8s/harness/row-security.sh`
with each stage's login on a database made for it from `deploy/reference/postgres.sql`, since the sandbox's own share
one catalog role. It then breaks row security two ways, which the check must notice, and removes the database.

**Node loss** (`node-loss-check [count]`, SOAK-TESTS.md §5): the worker VM a transform pod runs on is destroyed with
`virsh destroy` once a quarter of the documents are stored (a Kafka broker goes with it), and started again a minute
later with `minikube node start`; every item pushed must end at split, convert and transform once, none twice. The
pushes retry while landing's node is away. **`recent-check`** runs `lockbox-check`, `labels-check`,
`node-loss-check`, `access-log-check` and `accounting-check` (with the gateway up, over node-loss's documents), then
`scripts/harness.sh sandbox`, one after the other, each one's result in `state/recent-check-<time>.txt`; about three
hours.

**Debug access** (`debug-access-check`, with the gateway up; DEBUG-ACCESS.md §13.5, §13.7):
`scripts/debug-access-check.py` drives the transform stage's control API through the gateway as a buyer's rehearsal
would (SUPPORT-AND-DEBUG-ROLES.md §8), with tokens from the harness's test issuer, each principal holding only its
role's permissions: a key admin registers the debugger's sealing key; the debugger reads a failed record's shape and
an item's coverage, sums both over the last two days, and finds a sample patient's records, each sealed and opened,
and none holding a sample's name or identifier; the same is refused without `data.shape`; then a debug case runs
from opening to its summary, each separation of duties refused with its own code; an item's lineage is read at the
split, convert and transform stages, tier 1 holding no sample's name or identifier, and each read is listed in the
case's summary; the failed item is replayed at transform, refused under tier 1, under tier 2 with each record's
outcome, rules, issues and values, and under a fix check's grant with the deployed set given as an unsigned fix,
and two replays asked for at once give one and refuse the other; an item of two documents, pushed by the check
before split and convert are held, is replayed whole and one record alone, with a fix that makes its failed record
map, and with a set that runs past the time limit, stopped in both modes, the pod replaying again after it
(DEBUG-ACCESS.md §13.14), its failed record's calls kept around each issue past the first 1,000; that item's
coverage with the same fix signed by the sandbox's set signer but not deployed, its failed record mapped and the
report naming the set, and refused for a set a stranger signed, a signature with no set and a set over a span
(§13.18); tier 0x is refused with no sign-off set at the stage, and, with one set on the transform
stage's control API for a second pass, carries it; a record labelled restricted is refused at tier 0 and given at
tier 1 marked so, an item of 1,000 small documents is refused whole at split (past 1,000 forms) and read by record,
and a grant revoked while lineage reads it stops the call, the summary listing what was read (§13.16);
and the audit journal holds each step's event and no sample's name or identifier. For lineage, the
check gives the pipeline's split and convert stages a control API each for its length (768 MiB, one replica, from
their READMEs, reached through port-forwards), in the room of their workers, which KEDA holds at none meanwhile;
their items are already through. It needs open transform failures, at least 11 in the span for their sum, and more
than 11 items stored in it: `scale-demo` before `gateway-up` gives the items. All passed on 2026-12-07 after
`scale-demo 150`, over 50 open failures, and with lineage on 2026-12-08, once cases and keys were shared across the
pipeline (DEBUG-ACCESS.md §13.7, §13.8), and with the untried replays on 2026-12-08 (§13.14): 105 checks.
Run `check` first after a quiet spell: the sum of failures' shapes needs 11 in the last two days (2026-12-19: 10 of
them after a week, so one failure; 140 of 140 after `check`).

**Accounting on the whole pipeline** (`accounting-check`, after `check` and with the gateway up;
PIPELINE-ACCOUNTING.md §15, §16): the control harness's accounting scenario runs on a pipeline with no transform
stage, so this checks the rest on the demo pipeline. `scripts/accounting-check.py`, through the gateway, takes the
period the pipeline's latest item landed in (from its UUIDv7 item ID) and checks that landing, split, convert,
transform and gold each counted it after that, each count's own sum holds, and no stage against the next differs; it
waits up to 20 minutes for the scheduled counts (every 15). Then point F: `scripts/fhir-loader.py`, a stand-in for
the buyer's FHIR loader, lists gold's records on the transform stage's mtls control API with the `sdh-fhir-loader`
client certificate (`accounting.deliver` alone; made by `gateway-up`) and reports them, one rejected; the transform
stage's `delivered` count then holds it as failed and open, the same receipts again change nothing, and the record
accepted on a retry clears it. The loader's certificate can't count or read status, and a token without
`accounting.deliver` can't list gold. Last, no period past its deadline is `UNEXPLAINED`, one has closed with gold
counted and signed, and a drill at the transform stage on it is `CAUGHT`. `gateway-up` holds the transform stage,
so documents must reach gold before it.

**Replacing an inbox key with an overlap** (`key-overlap-check`; KEYS.md §5, DESIGN.md (gj)): with convert held, two
documents are pushed, so split seals their records to convert's inbox key and they wait. A new key pair
(`convert-<p>-inbox-2`, in `state/keys/`) becomes convert's inbox and the old one goes under
`sdh.crypto.keys.overlap` for an hour; convert must open the waiting records with the old key
(`keys.overlap_started`, `keys.previous_key_read`), refuse nothing, and both items reach transform. Split then
seals to the new key, and a third document goes through. The settings saved at the start are put back, split
first, and a fourth document goes through with no overlap.

**A split pod killed mid-item** (`split-kill-check`): an item of 1,000 small documents is pushed and, once split's
registry shows it `SPLITTING`, every split pod is deleted with no grace (SIGKILL, not a drain). Split must take it
up again from its checkpoint and convert end it with 1,000 records, each once, not noted as a copy. The kill checks
of 2026-11-18 stopped pods between items.

**Two control Deployments on one stage** (`control-modes-check`, after `harness-up`; CONTROL-API-DEPLOYMENT.md §1,
§3.2): the harness pipeline's split stage keeps its token control API, and gains `sdh-control-split-mtls`, made from
the same README Deployment, image, Secret and keys, with `deploy/sandbox/harness/control-mtls-application.yml` in
place of the token settings: `mtls` mode, a CA for the clients alone and its revocation list (made each run by
`scripts/control-modes-check.py pki` in `state/pki/control-clients/`), and roles for four listed subjects.
`scripts/control-modes-check.py check` reaches both through port-forwards and checks that each takes only its own
kind of caller; that the mtls one turns away no certificate, a token, another CA's certificate, a revoked one and
an unlisted subject, and applies each subject's roles; and that the two share the stage's state: a drain asked
through one seen and finished through the other, a resume likewise, a sealing key registered through one listed and
revoked through the other (by a `keys.admin` subject; the key's own subject is refused), and the audit naming the
certificate's subject (`sdh.auth` `mtls`) and the token's (`jwt`). The mtls pod's log holds no token or key. The
deployment is left up until `harness-down`.

**Going back** (`images-before`, `going-back`; UPGRADES.md §4): `images-before <commit> [<transformer commit>]`
builds the four customer images from earlier commits, as `git archive` gives them (neither working folder is
touched), in `$SDH_SANDBOX/sdh-demo/before` with a Maven local repository of its own that falls back to `~/.m2`,
so the older SNAPSHOT libraries never replace the current ones; the transformer's commit is by default its last
before the connectors' one. Their digests go to `state/images-before.env` beside `images.env`, and
`SDH_IMAGES=images-before.env scripts/sandbox.sh deploy` deploys them. `going-back` deploys and checks the current
release, then the release before over the tables the current one made, then the current one again, and shows how
each stage pod let its release in. It doesn't pause the landing node, as UPGRADES.md §4 has an operator do:
`deploy` replaces the landing node first and `check` runs only between deploys, so nothing is part way.

**Network policies:** each pipeline's namespace denies everything but DNS, the shared services' ports and, for the
landing node, pushes from `sdh-producers`. The shared services accept only namespaces labelled
`sdh.smiledigitalhealth.com/infra-client`, each on its own port, and KEDA's operator, on Kafka's. Grafana is
reached by port-forward only.

## Medallion layers

Each layer has its own bucket and Iceberg namespace, and each stage's S3 key may use only the buckets it needs:

| Layer | Bucket | Iceberg namespace | Written by | Read by |
|---|---|---|---|---|
| Bronze: items as landed | `sdh-bronze` | `<pipeline>_landing` | landing node | split stage |
| Silver: records as split (`split_records`) | `sdh-silver` | `<pipeline>` | split stage | convert stage |
| Silver: records converted (`records`) | `sdh-silver` | `<pipeline>` | convert stage | FHIR stage |
| Gold: FHIR resources | `sdh-gold` | `<pipeline>_fhir` | FHIR stage | consumers |

Everything is Iceberg tables of Parquet files. Items and records are encrypted under the pipeline's KEKs in
Vault. Each stage seals its messages to the next one's key: the landing node to the split stage's inbox, the split
stage to the convert stage's, and the convert stage to the FHIR stage's.

## The FHIR stage

The transform stage (`healthcare-data-transformer`, STAGES.md §17.10), deployed here since step 4e: it maps each
record with the Whistle mapping (the `mapping` repository's US Core 6.1 set), fail-fast, stores the bundles in the
gold layer, and keeps what fails as it came in its fail store, as the other stages do. Most C-CDA documents fail
a US Core check, so expect most records there. Per pipeline, in the namespace `sdh-fhir` (a quota of 3 CPUs and
4 GiB the pipelines can't take, and the same network policies):
- the Deployment `transform-<pipeline>`, from its kit README's, one to two pods of 1,920 MiB (1,088 until 2026-11-30; Memory, above),
  scaled by KEDA on the lag of `transform-<pipeline>` on `<pipeline>.records`;
- its settings `deploy/sandbox/fhir/transform-application.yml` in the ConfigMap `transform-<pipeline>-config`; the
  set, as mapping packs it (a `.tar.gz`), in the immutable `transform-<pipeline>-wstl-<first 12 hex of its digest>`,
  with the stage pinned to the digest (`SDH_TRANSFORM_WSTLDIGEST`), made by `images` from the transformer's
  build (`SDH_TRANSFORMER`, by default `../healthcare-data-transformer`; mapping installed first); and signed, as a
  reviewer signs one: the sandbox's one set signer (`$STATE/keys/wstl-signing.pem`, made once) signs the line
  `set-digest` prints into `set.sig` beside the set, and the stage and its control API check it against
  `transform-<pipeline>-wstl-signers` (`SDH_TRANSFORM_WSTLSIGNERS`), so coverage takes a set that key signed and
  isn't deployed (DEBUG-ACCESS.md §13.18). A set's ConfigMap made before 2026-12-10, with no `set.sig`, is made
  again by `deploy`;
- the topics `<pipeline>.records` (its input, 6 partitions), `<pipeline>.fhir` (its output) and
  `<pipeline>.fhir.dlq`; the gold bucket and an S3 key that reads silver and writes gold; a database role; a
  Vault token that unwraps the records KEK, uses its own gold KEK (`<pipeline>-fhir`) and signs with
  `<pipeline>-transform-signing`;
- in the secret `transform-<pipeline>-keys`: the private key the convert stage seals records to, the convert
  stage's signing public key, and the public half of gold's consumer key pair (`<pipeline>-consumer`), which its
  messages are sealed to. No reader of gold is deployed; the private half is kept in the state directory for one.
- two records at a time (`sdh.stage.concurrency: 2`, decided with the user on 2026-11-11 from the measures under
  Checked) and `max-bytes` 2 MB here. A larger record is kept as it came, `TRANSFORM_TOO_LARGE`. Before the fix to
  reading compacted tables (DESIGN.md revision (cv)) four at once ran out of heap, so it was one at a time.

Producer results are off here, at every stage: no results topic or producer key is set up yet.

## Not yet as in production

- **TLS inside the cluster:** Postgres, Kafka, S3 and Vault are reached without TLS, and Kafka without
  authentication; the network policies limit who can connect. Pushes from producers are TLS with mTLS.
- **Broker rights:** with no Kafka authentication there are no ACLs, so every stage may read and write every
  topic. In production each stage has its own identity, allowed to read its input and send onward and to its own
  input (for reprocess), and the admin CLIs none (DEPLOYMENT.md, "Broker rights").
- **Vault:** one unseal key, kept in `state/`, rather than shares or auto-unseal; periodic tokens rather than
  Kubernetes auth through Vault Agent; the root token isn't revoked. `up` unseals Vault after a restart, and
  renews the tokens (a token unused for 32 days expires).
- **Catalog:** a JDBC catalog can't limit a stage to its own namespaces; the buckets do that for the data. A REST
  catalog (Polaris, tested in §15.1) could.
- **Buckets:** a stage's key may use its whole bucket, not only its own pipeline's prefix.
- **One object store and one database**, each a single pod: losing their node stops the pipeline until it is back
  (nothing is lost; the volumes are on the node's disk).
- **No landing standby:** one landing pod, so losing it, or its node, stops landing until Kubernetes has started
  another and the old pod's lease has expired; producers are refused meanwhile, and retry. A production cluster
  can run the README's two replicas, an active node and a standby, for a takeover in seconds.
- **Landing updates:** the landing pod is replaced by stopping it first (`Recreate`): it is ready only once it
  holds the lease, so a rolling update can't make a new pod ready while the old one lives: tried, it waited
  until it timed out. Producers are refused for the restart's length, and retry.
- **Stage rollouts while scaled to two:** a split or convert rollout adds a pod first (`maxSurge: 1`), but each
  stage's two pods must be on different nodes and there are two, so while KEDA has a stage at two pods the new pod
  can't be placed and the rollout waits until KEDA scales it back to one. Roll out with the pipeline idle.
- **One workstation:** the cluster and the build VM don't run at once (Memory, above).
- **The registry** (minikube's addon) keeps images only in its container, so a restart empties it; `up` pushes
  them again from the first node's Docker, where they are kept on disk.
- **Object storage can lose its last writes in a host crash.** SeaweedFS runs with its defaults: it doesn't
  sync each write to disk, and keeps its file index in memory. Postgres does sync, so after a crash the Iceberg
  catalog can name files SeaweedFS no longer has, and the stages fail at startup (`Location does not exist`).
  S3 and the other object stores a customer would use don't lose an acknowledged write. Repaired by hand once
  (Checked, below); stop the cluster (`stop`) rather than the host while it runs.

## Checked

On 2026-11-05, with the `ccda-push` pipeline, before the stages (STAGES.md): a splitter that also converted.
Checked again since: see the end of this section.
- `check`: five synthetic and de-identified C-CDA documents pushed over mTLS, each landed with a receipt, five
  `item.landed` messages, all split (`file.completed`), 15 messages on `ccda-push.records`, and no document
  content or filenames in any pod's log.
- **Layers:** data in `sdh-bronze` and `sdh-silver`, none in `sdh-gold`. Each stage's S3 key, tried from a pod:
  the splitter's lists bronze but can't write it; the landing node's can't list silver; the FHIR stage's writes
  and deletes in gold and can't write silver.
- **Telemetry:** both stages' traces in Tempo and their `sdh_*` metrics in Prometheus, through the collector.
- **Losing a node:** the node of the active landing node stopped (taking a Kafka broker with it). The standby
  took over in about 10 seconds, and the next five documents were landed and split with two brokers. The node
  restarted, the broker caught up (no under-replicated partitions), and the lost landing pod, rescheduled, waited
  as the new standby. The producer, which was on the stopped node, had to be deleted to move sooner than
  Kubernetes' five minutes.
- **Restarting:** `stop`, then `up`: Vault came back sealed and was unsealed, the stages restarted by themselves
  (one landing node active, one standby), and five more documents went through.
- **Rollouts:** see Landing updates, above.
- **Scaling (2026-11-07, KEDA):** `scale-demo 300`, three runs. KEDA scaled the split stage to its two pods and
  the convert stage to its three, within 15 to 50 seconds, and each pod did a share of the work; back to one pod
  each a few minutes after. Found on the way, and fixed: three split pods and three convert pods don't fit on the
  nodes at once (the split stage is now limited to two); copies that differ only before the root element share
  their record IDs, so their records all went to three of the six partitions (the demo now varies the content);
  the demo's counts from pods' logs missed pods scaled away (it now counts in the registries). A convert pod
  scaled away doesn't release its claims, so 2 of 300 records were converted a minute late (STAGES.md §10).
- **Running out of memory (2026-11-07, unplanned):** in the third run, the control-plane node, which holds every
  shared service and one landing pod, ran out of memory: the kernel killed SeaweedFS, Vault exceeded its 256 MiB
  and restarted sealed, and the active landing node exceeded its 1 GiB. Its pods' limits come to about 90% of
  the node, before the Kubernetes control plane's own memory. With Vault sealed, landing couldn't start and the
  split stage held its items, retrying every five minutes (its consumers left the group, since a batch retried in
  place didn't poll: fixed since, revision (bz), below). `up` unsealed Vault, and every item finished by itself: 300 converted, none
  twice. But one valid document was failed, `RESUME_NO_PROGRESS`: the attempts that failed while Vault was down
  were counted as restarts without progress, the guard meant for a document that crashes the splitter. Fixed
  since: an attempt that ends because a service is down isn't counted (STAGES.md §12, DESIGN.md §9.2), and the
  memory is sized (Memory, above). Measured before the fix: the control-plane node's pods had asked for 95% of
  it, their limits came to 158%, the third node held only a Kafka broker, and at idle the control-plane node had
  1.2 GB available. After a stop and an `up`, the registry was empty, so the standby landing pod couldn't start
  on another node.
- **Memory (2026-11-07, after sizing it; Memory, above):** `stop` and `up` resized the VMs with their data kept,
  and `scale-demo 300` ran three times while each node's available memory and the kernel's out-of-memory kills
  were sampled every 20 seconds. First run: the second convert pod waited, unschedulable, as designed rather than
  starving a node; but it could never have fitted, since the two nodes' free memory was split 469 and 981 MiB.
  KEDA's pods moved to the control-plane node. Second run: the same for a second split pod, behind two convert
  pods. Each stage's pods were then spread over the nodes, and the nodes given 256 MiB more. Third run: both
  stages at two pods, one of each per node, the work shared about evenly (149 and 151 records converted), all
  300 done; no pod waited, none was evicted or killed for memory. Lowest available memory: 1.4 GiB on a worker,
  2.8 GiB on the control-plane node, 4.9 GiB on the host. The landing pod restarted twice at startup while Vault
  was still sealed, as it should.
- **A host crash (2026-11-07), repaired by hand.** The workstation went down mid-demo. After it, the split and
  convert stages failed at startup: the catalog in Postgres named metadata files SeaweedFS had lost, its last
  seven seconds or so (`split_records` commits 02748 and 02749, `records` 00995; every other table intact,
  landing's too). Matching Postgres against the last snapshots kept showed four items affected: two whose split
  records were lost (split, by Postgres) and two whose converted records were lost (stored and sent, by
  Postgres); their documents were all in landing. Repaired, with both stages paused (KEDA's
  `paused-replicas: 0`) and every row changed first saved, with the SQL, to `$SDH_SANDBOX/sdh-demo/repair-2026-11-07`:
  in one transaction, each guarded on the values found, the two tables' catalog rows were pointed back at their
  last files kept, the two lost split items' `split_item` rows deleted, and the two lost records' convert rows
  deleted with their items set back to not complete. Then the stages ran: the split stage's reconciler split the
  two items again from landing (and recovered, as `split.recovered`, items the crash had landed but not
  announced), their queued `record.split` messages found the new rows, and the convert stage's reconciler
  rebuilt the two lost records (`convert.records_recovered`). After: every item split was converted (3,014),
  no claim left, no lag on the split stage's group.
- **An outage held through, keeping the consumer groups (2026-11-07, revision (bz)).** `scale-demo 150`, Vault
  sealed for 8 minutes once 51 items had landed, then unsealed. The split stage held 50 items and the convert
  stage one item's records through it, each retrying at most a minute apart and polling between tries: no
  consumer left its group, no commit failed, and no restart was counted (`item.restart_not_counted` 7). After
  it, all 110 items landed were split and converted, none twice. The landing node can't run while Vault is
  sealed: it restarted 7 times, the 40 pushes meanwhile failed at the producer, and it took pushes again about
  three minutes after the unseal, Kubernetes' restart delay. The stages' inputs use `groupProtocol=consumer`.
  Fixed since: revision (ca), below.
- **The landing node through a key service outage (2026-11-07, revision (ca)).** The same run, `scale-demo 150`
  with Vault sealed for 8 minutes once 51 items had landed: the landing node stayed up, with no restart and no
  `intake.fatal`. It answered each push while sealed unavailable (503, `push.failed`); the producer doesn't
  retry, so the other 96 pushes failed within 5 seconds and the run ended short at its 30 minutes. Every item
  that landed (54) was split and converted, none twice, 53 of them finished after the unseal; no consumer left
  its group. Then, with Vault sealed again, the landing pod was deleted: the new pod waited for the key service
  (`crypto.kms_waiting`, ten tries, the last 30 seconds apart) with no restart, holding no lease, and was ready
  39 seconds after the unseal (`crypto.kms_ready attempts=10 waited_ms=201229`, then `lease.acquired`). The
  check after it landed, split and converted all 5 samples. Last, recovery: a producer retrying each push every
  5 seconds, with Vault sealed for 3 minutes, against a running landing node. It was refused 36 times (503),
  its first push landed 2 seconds after the unseal, and all 20 landed, were split and converted, none twice; no
  restart. `push.failed` and `crypto.kms_waiting` are console log lines, so only the pod's log has them; the
  collector gets the refusals as `sdh.push.requests` with `sdh.result=unavailable` (36 here), since only audit
  events leave the host (DESIGN.md §12).
- **Resubmit and the stages' replays (2026-11-08, revisions (cb) and (cc)).** The one item the earlier outage had
  failed `RESUME_NO_PROGRESS` was landed again with `resubmit` on the landing node, in 26 seconds: a new item
  naming it in `replaces_item_id` (`item.resubmitted`), split and converted (1 record, none failed) 21 seconds
  later. The failed item stays `FAILED`; it had split no records, so nothing reached the convert stage twice. Run
  again, the command was refused, naming the new item. `replay` on the split stage sent the new item's
  `record.split` and `item.split`, and the convert stage dropped both (nothing new on `ccda-push.records`);
  `replay` on the convert stage sent its `record.stored` and `item.converted` again, with the same keys and
  partition, under `<messageId>~replay-<millis>`; landing's `replay` was announced again too. No pod restarted.
  Found on the way, and fixed: no `sdh-admin` command could start on an HTTP push node, `replay` included, since
  `WebServerSwitch` gave its context a web server (revision (cb)); and `--with-result`, with results off as here,
  sent the records before failing (it now refuses first).
- **Versions at every stage (2026-11-08, revision (cd)).** Deployed over the existing data: on load, both
  `split_records` and `records` moved from schema 0 to 1, with `stage_version` and `input_version` as optional
  columns (ids 26 and 27); nothing failed at startup. The 5 samples landed, split and converted. `replay` on the
  split stage of an item converted before the deploy: the convert stage audited `record.version_differs` (the
  message under the new build, the stored row under the old) and `record.duplicate`, and processed nothing again;
  the item's counts and completion stayed as they were. Replayed, a new item was dropped quietly as the worker's
  own. No pod restarted. Not tried here: a split item held under another version (none was part way through at the
  deploy; `IngestPipelineTest` covers it), or a duplicate across two convert pods under the same version.
- **The fail store and item progress (2026-11-08, revision (ce)).** Deployed over the existing data: both stages
  made `stage_failure` in their registry schemas, and the convert stage's `stage_item` gained `upstream_open` and
  `progress_key`; nothing failed at startup. The 5 samples landed, split and converted as before. A synthetic C-CDA
  of 176 bytes, broken off part way (no data in it): the split stage failed it as a whole
  (`PARSE_UNBALANCED_ELEMENT`), recorded it once in its fail store (seq -1, `FAILED`, with its version, audited
  `failure.failed`), and sent `item.progress` (0 passed, 1 open) instead of `item.split`; the convert stage took that
  as a total still open upstream (`upstream_open`), sent its own `item.progress` (`UPSTREAM_OPEN`), recorded nothing
  in its own fail store, and didn't complete the item. `replay` on the split stage sent the `item.progress` again
  (0 `record.split`) and wrote nothing; the convert stage dropped it as a repeat. `sdh_stage_failures_open` read 1
  for split and 0 for convert, and `sdh_stage_failures_total` 1. No pod restarted. Not tried here: a record that
  fails conversion, a piece failed inside an item that otherwise splits (neither is easy to make from C-CDA; both
  are tested), and the producer's `incomplete` result (results are off here).
- **Declining and reopening a failure (2026-11-08, revision (cf)).** Deployed over the existing data: both stages
  made `stage_failure_event`. `failures` on the split stage listed the malformed item's failure (seq -1, `FAILED`,
  `PARSE_UNBALANCED_ELEMENT`, offset, version) and nothing of its content. `decline` with no reason on standard
  input was refused (exit 2) and changed nothing. With a synthetic reason through `kubectl exec -i`, it moved the
  failure to `DECLINED` (audited `failure.declined`, without the reason), kept the reason encrypted in
  `stage_failure_event` (98 bytes, under the records KEK), and sent the item's `item.split` again, alone; the
  convert stage completed the item (`stage.item_completed result=COMPLETED`, 0 records). `reopen` moved it back to
  `FAILED` and sent `item.progress`; the convert stage left the item complete, as documented. Declined again, and
  `failures --item-id` showed the three changes, by whom and when, without the reasons. `failures` on the convert
  stage: 0 open. Found here: `admin.decline` was audited with the item checkpoint's state in `sdh.state`; fixed
  and tested in `AdminCommandsTest`, not redeployed.
- **Exporting and correcting a record that failed conversion (2026-11-08, revision (cg)).** Deployed over the
  existing data: the convert stage made `stage_correction`. A synthetic C-CDA of 151 bytes with an undeclared entity
  (`&nbsp;`; no data in it) split cleanly and failed conversion (`CONVERT_XML_MALFORMED`, `FAILED` in the convert
  stage's fail store, item incomplete). `export` with an EC P-256 public key on standard input printed one
  `sdh-export: ` line, a JWE (`ECDH-ES+A256KW`, `A256GCM`) that opened locally with the private key and held the
  failed record (150 bytes); audited `admin.export` with the key's SHA-256. The entity was replaced by `&#160;` and
  submitted with `correct`: the failure moved to `CORRECTION_PENDING` (`failure.correction_submitted`), and within a
  renewal interval a worker converted it, the correction `PASSED` and the failure `CORRECTED` with `resolved_by` and
  `resolved_version` (`failure.corrected`), and the item completed (`stage.item_completed result=COMPLETED`,
  `failed_count=0`). `failures --item-id` showed both changes and the correction, without content. No pod
  restarted. The `admin.decline` audit fix of (cf) was deployed with it.
- **Exporting and correcting an item the split stage failed (2026-11-09, revision (ch)).** Deployed over the
  existing data: the split stage made `stage_correction` (with `notified_at`). A synthetic C-CDA of 162 bytes
  broken off part way (no data in it) failed at the split stage as a whole (seq -1, `PARSE_UNBALANCED_ELEMENT`, 0
  records). `export --seq -1` with an EC P-256 public key printed a JWE (`ECDH-ES+A256KW`, `A256GCM`) that opened
  locally to the item as pushed (same SHA-256). The completed document (190 bytes) submitted with `correct`
  (`failure.correction_submitted`) was split by the pod within a renewal interval: the correction `PASSED`, the
  failure `CORRECTED` with `resolved_by` and `resolved_version` (`failure.corrected`), the item's end sent again
  (`stage.item_completed result=COMPLETED`) and noted (`notified_at`); the convert stage converted the one record
  and completed the item (`count=1`, `failed_count=0`), with nothing in its fail store. No pod restarted. Found
  here: the split stage's `stage.item_completed` after the correction said `count=0`, leaving out the records the
  correction added; fixed and tested in `ItemProcessorTest`, not redeployed. Not tried here: a piece's correction
  (no C-CDA makes one; `ItemProcessorTest` and `AdminCommandsTest` cover both kinds).
- **Retry, release and completing again (2026-11-09, revision (ci)).** Deployed over the existing data: the split
  stage made `split_release` and `split_item.completion` and `completed`, the convert stage `stage_item.completion`
  and `upstream_completion`, both `stage_correction.kind`; nothing failed at startup. A synthetic C-CDA of 188 bytes
  with an undeclared entity (no data in it) failed conversion; `retry` submitted it unchanged (187 bytes, kept
  encrypted), the worker failed it again and the failure went back to `FAILED` (`failure.retry_failed`), listed as
  `retry 1 FAILED ... CONVERT_XML_MALFORMED`. Declined, the item completed as `ic-convert-<id>`; reopened, the stage
  audited `stage.item_reopened reason=failure_reopened` and sent `item.progress` ending `~c1`; declined again, it
  completed as `ic-convert-<id>~c2`, once. A synthetic C-CDA of 172 bytes broken off part way failed at the split
  stage as a whole; `retry --seq -1` failed the same way and left it `FAILED`. Declined, reopened and declined
  there: the split stage sent `is-<id>`, `ip-split-...~c1` and `is-<id>~c2` (each under a `~replay-` broker ID);
  the convert stage completed the item, reopened it from upstream (`reason=upstream`), and completed it again as
  `~c2`. `release` on an item not `HELD` was refused (exit 1, "not HELD") and with neither or both flags (exit 2),
  and wrote no request; `status --item` shows `releases: none`. No item could be held here (one C-CDA splits faster
  than a deploy interrupts it); `IngestPipelineTest` covers resume and close. No pod restarted. Found here: at
  startup the landing node announced its last item again, as designed; that item, completed before this build,
  had no completion number at the convert stage (0), so the split stage's repeated `item.split` was taken as newer
  and the item was audited `stage.item_reopened` and completed again under its old ID (dropped downstream as a
  repeat). Harmless here, but it shows the gap in STAGES.md §15.6f's known limit: 3,547 convert rows and every split
  row from before (ci) carry completion 0, so reopening a failure of one would reuse message IDs already sent.
  Fixed in revision (cj): each start numbers such rows 1 (STAGES.md §15.6f).
- 2026-11-09, revision (cj): the first start numbered the earlier rows, auditing
  `split.completions_numbered count=3547`, `stage.completions_numbered` and `stage.totals_numbered` (each
  `count=3547`); no row at either stage is left at completion 0, and no item was audited `stage.item_reopened`
  at startup. A second start numbered nothing (no audit). `check` passes (5 items split and converted).
- 2026-11-09, revision (ck), items with no records (STAGES.md §16): pushed to `ccda-push` an empty item, a blank
  one (spaces, CR LF, a tab) and one line of plain text. The empty and the blank items each failed as a whole
  (`item.failing` and `failure.failed seq=-1`, `SPLIT_EMPTY`), with nothing sent to the convert stage. The text was
  split as one record of the whole item (`batch.committed count=1`, `item.split count=1`) and failed at the convert
  stage (`record.failed`, `CONVERT_XML_MALFORMED`), as designed. `decline --seq -1` of the empty item (a synthetic
  reason) sent its `item.split` again, and the convert stage completed it with 0 records. `correct --seq -1` of the
  blank item with a synthetic C-CDA document (`google-synthea-sample1.xml`) was `CORRECTED`, and both stages
  completed it with 1 record. The C-CDA splitter's version stays 1 (`ccda/1` in the version), since its cut is
  unchanged. `check` passes (5 items split and converted). No pod restarted.
- **Corrections and retries as revisions (2026-11-09, revision (cn); STAGES.md §15.8.5).** Deployed over the
  existing data: at startup each stage moved its fail store's rows out of the old states once
  (`failure.states_moved`, split `count=2`, convert `count=1`): the three `CORRECTED` failures became `SUPERSEDED`
  (`REVISION`), keeping `superseded_by` from `resolved_by`, each with an event; the `DECLINED` and `FAILED` ones
  were left as they were, and earlier events keep the state names they were written with. At the convert stage, a
  synthetic C-CDA of 128 bytes with an undeclared entity failed (`g1 r1 FAILED`). Corrected with another undeclared
  entity, r1 became `SUPERSEDED` by `g1 r1.2`, and r1.2 failed as a failure of its own, `FAILED`
  (`failure.correction_failed lineage=g1 r1.2`, then `item.progress`). Corrected again with `&#160;`, r1.2 became
  `SUPERSEDED` by `g1 r1.3`, which passed: stored as `<record>~r1.3`, sent as `record.stored` under a message ID
  ending `~r1.3`, and the item completed (`failed_count=0`). A second such record, retried, failed as `g1 r1.2`
  (`failure.retry_failed`); declined, the item completed (`failed_count=1`). At the split stage, a synthetic C-CDA
  of 114 bytes broken off part way, corrected as a whole, became `SUPERSEDED` by `g1 r2`, and both stages completed
  it with 1 record (its record still `g1 r1` at the convert stage: whole-item corrections keep the old rules until
  step 4). `check` passes (5 items split and converted). No pod restarted. The producer's results are off here, so
  the rule that operator actions send it nothing (§15.8.7) wasn't seen. Seen here, and fixed since (below):
  `failures --item-id` printed the seq's events and corrections under each of its revisions; a failure superseded
  by a revision said `changed ... by <operator>` where its event said `by pipeline`; `superseded_by` held a lineage
  (`g1 r1.3`) for new rows and a record ID for rows moved from `CORRECTED`; and the split stage's whole-item
  correction was noted as `g1 r2`, a revision no record carried.
- 2026-11-09, the four fixed: at the next start each stage named its superseded failures again
  (`failure.states_moved`, split `count=3`, convert `count=4`): every `superseded_by` a revision (`g1 r2` at the
  split stage, `g1 r1.2` and `g1 r1.3` at the convert stage), every one changed by `pipeline`, each keeping when it
  changed. `failures --item-id` shows each revision with only its own changes and the correction submitted for it,
  with the revision it makes (`correction 1 FAILED ... as g1 r1.2`, `correction 2 PASSED ... as g1 r1.3, made
  ...`). A new synthetic C-CDA broken off part way, corrected as a whole, was superseded by `g1 r2`, and its record
  reached the convert stage as `g1 r2.1` and completed. `check` passes. No pod restarted.
- **Reprocess at the convert stage (2026-11-09, STAGES.md §15.8.10 step 3).** The convert pods started with their
  own inbox public key and `sdh.stage.reprocess` on `ccda-push.split`; `check` passes. `reprocess --item-id <id>
  --dry-run` listed the item's one piece (`seq 0 g1 r1`) and recorded nothing. Run with a synthetic reason, it printed
  the run's ID; within a renewal interval a pod queued the object as `g1 r1.2` (`stage.reprocess_queued`), sent it
  to its own input, took it back (signed by itself) and stored it (`stage.reprocessed outcome=stored
  same_output=true`), and the run ended (`stage.reprocess_done count=1`). `--status --run` shows `DONE ... as g1
  r1.2: stored, the same output`; `status --item` shows the item still 1 of 1, complete, with two records sent. No
  pod restarted.
- **Reprocess at the split stage (2026-11-09, STAGES.md §15.8.10 step 4).** The splitter pods started with their
  own inbox public key and `sdh.stage.reprocess` on `ccda-push.landed`; `check` passes (5 items split and
  converted). `reprocess --item-id <id> --dry-run` listed the whole item (`seq -1 g1 r1`) and recorded nothing;
  `--seq 0` was refused, as whole items have no seq. Run with a synthetic reason, a pod queued the item as its next
  generation (`stage.reprocess_queued`), sent it to its own input, took it back, split it again
  (`stage.generation_started`, `item.split count=1`) and noted it (`stage.reprocessed`), and the run ended
  (`stage.reprocess_done count=1`). `--status --run` shows `DONE, as g2 r1: stored`. The convert stage superseded
  generation 1 (`stage.generation_superseded`), started generation 2 and completed it. No pod restarted. Interruption
  by a newer generation was not tried here (the items split in one batch); it is covered by the tests.
- **Replay's removal (2026-11-09, STAGES.md §15.8.10 step 5).** With the new images, `check` passes (5 items split
  and converted), and at the upgrade no item's end was sent again (`split_item.announced_at` took the time it was
  added). `replay` is an unknown command on the landing, split and convert admins. A synthetic C-CDA of 153 bytes
  broken off part way failed at the split stage as a whole (`PARSE_UNBALANCED_ELEMENT`, `item.progress` with 1
  open). Declined from the split admin, which sent nothing, a split pod sent the item's end 16 seconds later
  (`stage.item_completed result=FAILED`, the decline counted), and the convert stage completed the item. Reopened,
  a pod sent `item.progress` with the failure open, and the convert stage reopened the item (`stage.item_reopened
  reason=upstream`). Each end went once. No pod restarted. Not tried here: a landed item never split chosen by
  `reprocess` (a lost `item.landed` can't be made without changing the broker), which the tests cover.
- **Exact copies (2026-11-10, revision (cp); STAGES.md §15.5a).** Deployed over the existing data: the split stage
  made `split_copy`, both fail stores `resent_count`, `resent_at` and `resent_by`. `check` passes: the five samples,
  each pushed in earlier tries, were landed again with `sameAs` in the push receipt naming the earliest earlier
  item (one landed 2026-11-06, `item.duplicate_content` counting up to 19), noted in `split_copy`, and split and
  converted in full. A synthetic C-CDA of 162 bytes broken off part way failed at the split stage
  (`PARSE_UNBALANCED_ELEMENT`); one of 176 bytes with an undeclared entity split and failed conversion
  (`CONVERT_XML_MALFORMED`). Pushed again, each copy's receipt named its original, and each was processed in full
  and failed again on its own; the original's failure, at the stage it failed at, became `resent_count` 1 with an
  event by `pipeline` naming the copy (`failure.resent`, with `sdh.copy_id`), the copy's own 0. `failures` showed
  `resent=1 last=...` and `--item-id` the line `resent as <copy>`. No content in any log; no pod restarted. Not
  tried here: a resubmit with the same content (it names no `sameAs` when its replaced item is the only match;
  tested), a queue batch and a file intake (only push ran here then; a bucket intake since 2026-12-21, below).
- **The drain check (2026-11-10, revision (cq); STAGES.md §14.4a).** Deployed over the existing data with the new
  images, as a rolling update, each stage at one pod: both stages let in `first` (`stage.version_changed`), ready on
  the port 8081 probe, and `check` passed (5 items split and converted). `drain-check` in each showed the release
  (one version at the split stage, six at the convert stage: five mappings and `none`), nothing part way, and the
  earlier builds' open failures listed apart. Then, with one synthetic unfinished item added to the convert
  registry (ID `00000000-0000-4000-8000-00000000d7a1`, one of two records stored, no content), a setting changed
  (`SDH_CONVERT_MAXBYTES=65MB`) made a new release: its pod ran but wasn't ready, audited `stage.version_blocked`
  (count 1, no item IDs), while the old pod went on; `drain-check` in it named the item under the old version.
  `version --accept` there, with a reason on standard input, was audited `stage.version_forced` (no reason), the
  reason kept encrypted, and within the minute the pod was let in `forced` and the rollout finished.
  `rollout undo` brought the first release back, let in `previous` with the item still part way. With the synthetic
  rows removed, another change (66MB) was let in `drained`; removing the setting brought the first release back
  (`previous`), and `check` passed again. No pod restarted. Not tried here: a held split pod (tested), and a rollout
  with a stage at two pods (above).
- **The transform stage (2026-11-11, STAGES.md §17.10.9 step 4e).** Deployed in `sdh-fhir` with the stages
  above, at one record at a time and `max-bytes` 2 MB (FHIR stage, above). On the first images it ran out of heap
  reading silver's `records`: a compacted file of one 119 MiB row group (STAGES.md, "Found with a heap dump"). On
  images with the fix (DESIGN.md revision (cv): row groups of 8 MiB, compaction sorted, oversized files
  rewritten), one pod cleared the backlog of about 3,600 records (1,410 mapped to a bundle, 2,164 kept in the fail
  store, nearly all `TRANSFORM_CHECK_FAILED` on synthetic data) at up to 909 MiB of its 1,088, with no restart.
  `check` passed: 5 records, 2 bundles, 3 failures. It now waits for every record of the pushed items to end, not
  for their completion: an item with a failure stays open until an operator settles it (STAGES.md §15.6).
  `scale-demo` passed: 300 items, KEDA took the transform stage to two pods, which stored 190 and 110 records; the
  two together mapped about two a second once the items arrived. No stage pod restarted.
  - **Found on the way: SeaweedFS runs out of its 768 MiB.** Killed by its memory limit four times in the hour and
    a half after the cluster started: three while maintenance ran every five minutes (set for the test) and
    rewrote the oversized files, and once when the landing node's and the split stage's hourly maintenance ran at
    the same moment. While it restarts, the stages' reads and writes time out (`SdkClientException`, a failed
    multipart upload in the landing node's maintenance, retried at its next interval), and `scale-demo` slowed to
    a few items a minute for its first 15 minutes. Nothing was lost: each failed write was retried or failed
    whole. Fixed the same day without more memory (the control-plane node has 147 MiB to spare): SeaweedFS runs
    with `GOMEMLIMIT=600MiB` (`deploy/sandbox/infra/seaweedfs.yaml`), so Go collects before the limit rather
    than growing past it. Checked with maintenance every five minutes on all three stages at once and
    `scale-demo` (300 items in 468 s, with no slow phase): no SeaweedFS restart or kill, at up to 767 MiB.
  - **Found with SeaweedFS fixed: the orphan sweep runs the landing node and the split stage out of heap.** With
    storage no longer failing part way, maintenance reached `deleteOrphans` on `landed_items` and `split_records`
    (about 4,300 commits each, most within the seven days' snapshots kept), and both pods ended with
    `OutOfMemoryError` (heaps of 512 and 768 MiB), each at its run. A thread dump at the moment (SIGQUIT from a
    debug container; frames only) had the sweep in `TableMaintenance.reachable`, in `Snapshot.allManifests`: Iceberg
    keeps each snapshot's manifest list on the snapshot once read, so one sweep holds every snapshot's list at
    once. Not the compaction change; older than it, and hidden while SeaweedFS failed the runs. The convert
    stage's `records` (about 1,800 commits) passed. Fixed the same day (DESIGN.md revision (cw)): the sweep reads
    each snapshot's manifests through a copy of it. Checked with maintenance every five minutes on all three
    stages and `scale-demo` (300 items in 328 s): every run finished, twice on each table, with no restart.
  - **More than one record at a time (2026-11-11), measured; set to 2 with the user.** One transform pod drained 300
    queued records (the stage held at no pods while they were pushed and converted, then let to one), at each
    concurrency for the run (`SDH_STAGE_CONCURRENCY`), with GC logging on (`-Xlog:gc`; pause times only). 180 of
    the 300 failed a check on synthetic data, which in fail-fast mode stops a mapping early. The heap is 520 MiB:

    | At once | Records a second | Share of time in GC | Most live after a full GC |
    |---|---|---|---|
    | 1 | 4.6 | 8% | 110 MiB |
    | 2 | 7.2 | 14% | 128 MiB |
    | 4 | 8.9 | 22% | 143 MiB |

    No out-of-memory and no restart at any. Before the fix, one at a time thrashed at 350 MiB live and under 2 a
    second: the reads were the whole difference. More at once adds little live heap; the cost is collection.
- **Snapshot expiry on a week's commits (2026-11-11).** Maintenance keeps seven days of snapshots, so on tables
  four days old it had expired none. Expiry was forced on every stage, with a retention of one hour
  (`SDH_MAINTENANCE_SNAPSHOTRETENTION=1h`) and maintenance every five minutes: the first run expired 5,543
  snapshots of `landed_items`, 5,517 of `landing_ledger`, 5,249 of `split_records`, 2,112 of `records` and 357 of
  gold's `fhir`, with their compaction, and the second the few made since. No out-of-memory and no restart; on the
  landing node (512 MiB of heap) the old generation reached at most 265 MiB during expiry, by thread dumps every
  four seconds (frames and heap sizes only), an upper bound since it holds garbage until it fills. As read from
  Iceberg 1.12's classes, expiry reads each manifest list from its file, streamed, not from the snapshot, and
  keeps manifests once each, by path, so it holds what the table has, not what every snapshot listed. Nothing to
  fix. The settings were removed after; the sandbox's history before the run is gone, its data unchanged.
- **JVM metrics (2026-11-11, DESIGN.md revision (cx)).** With the new images, every stage sends the JVM's metrics
  to Prometheus in Grafana (67 to 71 series a pod: `jvm_memory_used_bytes` by pool, `jvm_gc_pause_seconds`,
  `jvm_gc_live_data_size_bytes`, `jvm_threads_states_threads`, `process_cpu_usage`), with only the JVM's tags;
  no other name is new. The share of time in GC is `rate(jvm_gc_pause_seconds_sum[5m])`, and what the heap
  needs is `jvm_gc_live_data_size_bytes`. The first deploy found the splitter's image without
  `opentelemetry-proto` (fixed). `check` passed.
- **Going back across table changes (2026-11-30, DESIGN.md (gw); UPGRADES.md §4, §7).** The release before was
  built from connectors 4be6a88 and transformer 7556ef7 (2026-11-28, before the HIPAA vendor gaps A1 to A12), and
  run over the tables the current images (as committed in 133ca61) had made and used: since 4be6a88 each stage's
  schema has gained a table (`sdh_settings_seen`, the settings ledger) and the purge requests two columns
  (`pipeline`, defaulting to false, and `origin`), which the older code doesn't know, and no Iceberg table changed
  in that span. Each of the three rounds passed `check` alike: 12 documents landed, split, converted and
  transformed, 7 bundles to gold and 5 records kept in the fail store, each time. The release before was let in
  `drained` at each stage (the split, convert and transform stages' release digests changed), the current one
  `previous` on coming forward again. No pod restarted. Not tried here: going back with items part way (the drain
  check holds a release it doesn't know until nothing is), an Iceberg column added by the newer release, the
  stages' own database roles (A7; the sandbox's stages all act as one owner), and more than a day's gap.
- **The patient index (2026-11-30, DESIGN.md (ha)).** Deployed over the tables the earlier runs had filled (gold:
  5,339 records written 2026-11-11, 4,192 on 2026-11-18, 960 on 2026-11-19), the transform stage made its patient
  index as it started, holding every record from then. Looked up by one demo patient's identifier value, with no
  system: through the index, 20 records in 5 s; after `scale-demo 120`, on two pods, 40 in 5 s, the new records
  indexed as they were stored. Listing a day's records, the scan (2026-11-11: 2,140 FHIR records, 3,258 passed
  through as plain JSON, which the lookup skips): 38 s. `patients-index` from 2026-11-11 to the next day: 10,767
  records read (5,273 FHIR, each naming a patient; 5,494 plain JSON) in 67 s, and the index then held every record
  from 2026-11-11; the same lookup then found 894 records, over every day, in 17 s, and none over 2026-11-11 alone
  (not checked against a scan of that day). **Found:** an operator command runs a second JVM in the pod
  (`container.options`), and in the transform's 1,088 MiB it doesn't fit beside the stage, which used about
  625 MiB: the day's listing and `patients-index` were killed by the kernel (exit 137) after about 18 s, even with
  a 192 MiB heap, and an indexed lookup was killed once while `scale-demo` ran. With the limit at 2 GiB
  (`kubectl set resources`, undone by the next `deploy`) every command ran. On AWS the transform pods have 3 GiB.
  Since then the transform pods have 1,920 MiB here, with the other pods placed to make room (Memory, above).
  Deployed so: the convert pod and the landing pod on one worker, the split pod, the collector and the producer on
  the other, a transform pod on each during `scale-demo 120` (both took work). Run as documented, with no heap
  option: the day's listing in 38 s, `patients-index` over 2026-11-18 to 2026-11-20 (3,029 FHIR records) in 35 s,
  the lookup in 16 s; while `scale-demo` ran, the lookup (910 records) in 20 s and the listing in 37 s. `check`
  passed (12 documents, 7 bundles to gold, 5 kept in the fail store), and no pod restarted.
- **Two control Deployments on one stage (2026-11-30, DESIGN.md (hc)).** `control-modes-check` after `harness-up`:
  every check passed (21, and the mtls pod's log holding no token or key; above). The mtls pod went beside the
  split pod, which then held two control pods. Its first runs found faults in the check, not the product (DESIGN.md
  (hc)).
- **A cryptographic erase rehearsed (2026-11-30, DESIGN.md (hb); RETENTION.md §4, §5).** `scripts/harness.sh sandbox
  failures,keys,erasure`: an item read through the split stage, the database backed up, every stage erased, the
  three KEKs the certificates named (`harness-landed-items`, `harness-records`, `harness-records-2`) deleted in
  Vault, the database restored; then each control API's pod stopped, its log saying its KEK isn't usable, and no
  stage's workers started. The stages' Vault policies grant `update`, not `create`, so the KEKs stayed gone;
  `harness-up` makes them again. **Found:** after the restore the three control pods came back while every worker
  was stopped, and filled the only worker the convert pod may go on (it keeps off the collector's and producer's),
  so a convert pod started last stayed `Pending`; the scenario now starts the convert stage's first.
- **Client certificates through the gateway's TLS passthrough (2026-11-30, DESIGN.md (he)).** `gateway-up`, then
  `gateway-check`: the 21 checks of two control Deployments passed across the transform stage's token API (through
  the HTTPS route) and its mtls one (through the `control-mtls` listener by its name), the certificate served being
  the pod's own. **Found:** the transform stage's control pods, in either mode, ran out of heap after about 13
  minutes and were restarted, each minute's release check having loaded the WSTL set again and kept it; fixed in
  the transform stage, its pods then ran 19 minutes through 19 checks without a restart. Also, Envoy Gateway's
  Service answers its node port only on the node running Envoy (`externalTrafficPolicy: Local`).
- **The full harness on the day's images (2026-11-30, DESIGN.md (hf)).** `control-modes-check` after `harness-up`
  passed again (21 checks) with the check's reworked connections. `scripts/harness.sh sandbox`: ten scenarios
  passed (`retention` passing as skipped: the sandbox target doesn't reach the stages' tables); `restore` failed,
  its convert workers neither ready nor stopped in 5 minutes after the database restore, and `erasure` after it,
  the convert stage's duties lease left expired. `restore` restarted the stages' workers landing first, convert
  last, the order the erasure scenario had stopped using that day for the same reason (above). With every
  scenario restarting convert's workers first (`Steps.RESTART_ORDER`), `restore` and `erasure` passed.
- **The reference alert rules and dashboard (2026-11-30, DESIGN.md (hg)).** `deploy/reference/prometheus-rules.yaml`
  copied into the `lgtm` pod, named in its Prometheus's `rule_files` and loaded by a `SIGHUP` (both undone when the
  pod restarts); `grafana-dashboard.json` imported through Grafana's API. During `scripts/sandbox.sh check`: all
  nine rules evaluate, `SdhFailuresOpen` fired for the check's failed items and `SdhTelemetryMissing` for the
  harness pipeline removed within the hour; every panel's query runs, and those with data showed it. Found: a
  gauge the rules and dashboard used that no stage has had since the inbox (dropped), and no `sdh.records.stored`
  from the convert and transform stages (added). Then, on images with that counter: `check` passed, and convert and
  transform each reported 12 records stored, as split did; the gauges the sandbox doesn't send (a listed intake's,
  and `sdh.process.cpu_wait`, which needs PSI, absent from the minikube kernel) were pushed once each to the `lgtm`
  pod's OTLP receiver and arrived under the rules' names; `promtool test rules` (3.15.0, in the `lgtm` pod) passed
  `prometheus-rules.test.yaml` for all nine alerts.
- **A restore to before an upgrade, checked by the current release (2026-12-02, DESIGN.md (hi)).** By hand on the
  harness pipeline: `images-before e6b156e` and `images`; `harness-up` on the release before (split let in
  `4419ff60…`, `first`), two samples complete, the database backed up as T; the current release deployed (split
  `f1cd2907…`, convert `027d18b5…`, both `drained`); the workers and control pods stopped, the database dropped and
  restored from T, the control pods started. The split and convert control pods were held (`0/1`,
  `control.version_held`; landing, keeping no releases, served), and through a port-forward `GET /stuck` and
  `GET /restore/check` answered `503 held`, `GET /version` `200` with T's history. `version --accept` by the CLI in
  each held pod (the ticket as the reason; the harness isn't under the hipaa profile, so no `--break-glass`); about
  10 seconds later each audited `control.version_matched` `let_in_by=accepted` and was ready. `restore/check` on all
  three `whole: true`; each repair, with four eyes, `done`, `whole: true`; the workers started (convert, split,
  landing), let in `drained` (nothing was in flight at T, so the acceptance wasn't what let them in); a third sample
  complete, 3 of 3 done once, none failed, no restart. **Found:** `harness-up` failed with the convert control pod
  `Pending`: the READMEs' control pods went to 1,536 MiB that morning and the harness took them as they are;
  `deploy_controls` now sets 768 (the harness's tables are small). Not tried here: the hipaa profile's
  `--break-glass`, and workers let in by the acceptance itself (items in flight at T).
- **2026-12-04, a reader never makes its source** (DESIGN.md (hm)): images built and deployed to `ccda-push`;
  `check` passed (12 documents: all split, converted and transformed, 7 to gold, 5 to the fail store), no pod waited
  (its tables were there) and none restarted. `harness-up` from an empty database and buckets: every pod ready, no
  restart; the splitter started 10 s before convert, so this first install didn't need the wait. Then the harness's
  convert pointed at a table no stage makes (`SDH_STAGE_SOURCE_TABLE=split_records_absent`): it logged "Waiting for
  table harness.split_records_absent: the stage before makes it when it first starts; this stage only reads it",
  again a minute later, stayed `0/1` and wasn't restarted, and the catalog still held only `records` and
  `split_records`. The setting removed, it was ready at once. `harness-down`, then `stop`. **Found:** sdh-it's disk
  was full (87 GB, 155 dangling images from earlier builds), so `images` failed at `docker save`; `docker image
  prune` and `docker builder prune` there freed 37 GB (the tagged images, the `before-*` ones too, and the volumes
  kept).
- **2026-12-04, the landing time on every stage** (DESIGN.md (hp)): images built and deployed to `ccda-push`;
  `check` passed (12 documents: all split, converted and transformed, 7 to gold, 5 to the fail store). Each stage
  added `landed_at` (field 34) to its own table on upgrade: `split_records`, silver's `records` and gold's `fhir`
  all have it. Read back through a port-forward (only `item_id`, `seq`, `chunk_index` and `landed_at` selected,
  with each stage's own credentials): every row of the 12 new items, in all three tables, carries the same
  instant as the item's `landedAt` from landing and `split_landed`, to the microsecond; gold's comes from the
  convert stage's message, so the messages carried it too. The rows from before read null (about 10,990 items),
  as the column is optional. No pod restarted. `stop`.
- **2026-12-06, transformation provenance and the item's digest** (DESIGN.md (hr), (hs); TRANSFORM-PROVENANCE.md
  §9): images built and deployed to `ccda-push`; `check` passed (12 documents: all split, converted and transformed,
  7 to gold, 5 to the fail store). Gold read back by a throwaway reader on the host (through port-forwards, with the
  transform stage's own database role, S3 key and Vault token; it printed IDs, counts and digests only, and its
  copies of the credentials were deleted after): each of the 7 Bundles held the stage's Device, the sandbox's
  operating Organization and its Provenance, whose `target` named every resource the set made (Bundle entries
  less the three) and whose second `source` entity was the item's `ni:///sha-256;` URI, the SHA-256 landing gave in
  the push receipt; all 12 gold rows, the 5 kept as they came included, carried the same digest in `item_sha256`.
  **Unchanged reprocess:** `reprocess --item-id` of one mapped item at the transform stage (reason on standard input)
  ended `DONE, as g1 r1.1.2: stored, the same output`; the new revision's Bundle had the same SHA-256 as the first,
  byte for byte (option A). **Provenance off:** with `SDH_TRANSFORM_PROVENANCE_ENABLED=false` on the Deployment, the
  pods logged `transform.provenance on=false reason=setting` and audited `settings.changed
  setting=sdh.transform.provenance.enabled`; the profile in force (`none`) checks nothing, and `compliance
  --sdh.compliance.profile=hipaa` refused `provenance-off: sdh.transform.provenance.enabled` (beside the sandbox's
  known plaintext transports and retention bounds). A `check` then gave 7 Bundles exactly as the set made them,
  three entries fewer, with no stage Device, Organization or Provenance; the rows still carried the digest. The
  setting removed, the pods logged `on=true`, the `hipaa` evaluation no longer named `provenance-off`, and a third
  `check` gave 7 Bundles with their provenance again. **Changed reprocess** (tried later the same day): the set
  copied with one line added to `main.wstl` (`language: "en-US"` on the Bundle, so every output differs), packed
  as a new set (its own digest) and deployed; the same item reprocessed at the transform stage ended `DONE, as g1
  r1.1.3: stored, a different output`. Gold then held all three revisions (the reader now reads every row of an
  item; `CommittedRecords.all` keeps only the first for each place, so the unchanged reprocess's byte-for-byte
  comparison above was made again from two distinct rows, and held): r1 and r1.1.2 the same SHA-256, Provenance and
  Bundle identifier; r1.1.3 with the new element, a new Bundle identifier and a new Provenance whose `revision`
  entity named r1's Provenance and whose Composition `replaces` named r1's Bundle identifier, its digest entity and
  `target` as before. The original set was deployed again after. At that start the split pod had been waiting,
  unscheduled, since an earlier start, so the landing pod took its node (its placement is only preferred, above)
  and neither the split pod nor the transform stage's rollout pod had room; the transform pod was moved and each
  of the two set changes rolled with `maxSurge: 0` patched on the Deployment for the run, put back after. No
  pipeline pod restarted. `stop`. **Traced the same day:** a restart of `kafka-0` and of minikube's `storage-provisioner`
  seen before `stop` came from the cluster's start, not the run: `kafka-0`'s first container failed at about 16:05
  and its replacement started at 16:06:01, before `deploy` (the node's pause container dates from 16:04:51);
  `storage-provisioner` exits twice at every start, while the API server comes up. The exits with 137 at 16:17:41
  (`kafka-0`, SeaweedFS, the API server) were `stop` itself, which stopped every container on the node at
  16:17:31 and killed what was still running 10 s later. Each start adds one to every pod's restart count; `kafka-0`
  has three or four more than the others, an occasional start-up failure whose log a later start doesn't keep (the
  nodes keep no journal across boots). The next start's `kafka-0` started once.
- **Security labels, DS6 (2026-12-21, revision (kc); DS4P-TAGGING.md §8).** `labels-check` on `ccda-push`, then on
  `csv-files` deployed alone (the first held at none), then `ccda-push` deployed again (the second held) and checked
  once more from start to end. **C-CDA:** `labels.configured` at split, convert and transform; the DS4P test
  document (custodian ORG-D, a Part 2 facility by organization) and `alice-newman-uscdi-v3.xml` pushed; split warned
  `labels.prefix_not_applied` (the intake's prefix facility, which a push never matches); at tier 1 under a debug
  case, the DS4P document's gold bundle had `42CFRPart2`, `NORDSCLCDS` and `R` or more on all 9 patient resources,
  the Bundle at `V` (its own high-water), the stage's Provenance at `V` only, and the gold row's `policy` naming
  `42CFRPart2`; the other document's 119 resources had no Part 2 code; neither had a facility digest at split.
  **CSV:** a file under `general/` and one under `part2-clinic/` (a Part 2 facility by prefix) dropped in the
  intake bucket, each with a row labelled by its own column, one not, and one of the wrong length; the Part 2
  file's rows had the prefix's digest and restricted labels at split (3), convert (3) and transform (2), the other's
  none; its 2 gold bundles had `42CFRPart2`, `NORDSCLCDS` and `R` or more on all 4 patient resources, the row whose
  column said `N` raised; the other's 2 kept one row's own `R` and left the other unlabelled. Convert's `shape` of
  the Part 2 file's failed row was refused (409), of the other's given (200). Convert started with the Part 2
  facility removed audited `labels.changed` (let through: profile `none`), warned `labels.mismatch` on the next
  file, and audited `labels.changed` again when put back. **Found and fixed on the way:** the check's own reason
  text had characters the control API refuses; the stage's Provenance agents carry no labels, by design (the check
  now sets the stage's provenance apart); a recursive bucket intake with the default `include` (`"*"`) listed the
  files in subfolders and skipped them without a word (the sandbox's now says `"**/*"`; the landing example and the
  buyer docs say so); `gateway-up` assumed the US Core set; the landing pod's push probe kept a bucket intake
  unready; `hold_others` looked for a label the Deployments don't have. One run's control-API half hit a refused
  port-forward and passed when run again. **Not run here:** a lowering refused at start and waived (profile
  `none`; `LabelLedgerTest`), a reader filtering gold on `policy`, `labels.facility_unknown`. No pipeline pod
  restarted. `stop` after.
- **The local test before the next AWS session (2026-12-22, revision (kl); SOAK-TESTS.md §5).** `recent-check` on
  `ccda-push` after `images` and `deploy`: `lockbox-check` passed (59 checks: the signed feed taken and two bad files
  refused, a document matched at transform with every transform pod killed, both passes, operator views refused at
  split, convert and transform, an override shown, revoked and reviewed, rematch, the audit events, the gold check
  as gold's reader (5 held records refused, 101 open read whole, none held read whole), nothing read with the
  register unreadable, promtool's rule tests, `SdhConsentFeedRefused` firing, and the register's tables put back to
  T and repaired from the control log); `labels-check` passed; `access-log-check` passed; the harness's sandbox level
  passed, all 15 scenarios; `accounting-check` balanced today's period at every stage and gold but had no past period
  with gold to close or drill (none on the sandbox). `node-loss-check` lost nothing but failed itself, the producer's
  node being the one destroyed; fixed and rerun alone, passed: `sdh-demo-m03` destroyed with 109 of 300 stored, all
  300 acknowledged ended, one push resent after its answer was lost landed as an item of its own, every item landed
  ended once at each stage. **Found on the way:** the lockbox's alert counters never fired on a pod's first count
  (fixed, images rebuilt, shown firing); killing `minikube kubectl`'s PID left its kubectl forwarding (every check's
  forwards now stopped with it); landing restarted before convert took convert's room. `stop`.
- **A new cluster, and the soak's tools (2026-12-30, revision (ma); OBSERVABILITY-REVIEW.md §5.5).** The cluster was
  **deleted by mistake** while the soak was being built: `sandbox.sh` was edited during an `up`, and bash, which reads a
  script as it runs, went on inside `delete`. All volumes were lost (synthetic data only), and the images, those of the
  release before among them: `images-before` makes them again when `going-back` needs them. The script is now read whole
  before it does anything. Making the cluster again showed four things a new one needs, all now done by the scripts:
  the shared services' volumes made on the control-plane node, the telemetry collector waited for only once a split pod
  is there to be beside, gold's reader's grants given by the gold check itself, and (by hand) the lost Vault's
  `vault-init.json` and tokens moved out of `state/`, to `state/lost-vault-2026-12-30/`. Then `soak 1.5`.
- **Alerts, traces and telemetry on a running pipeline (2026-12-30, revision (lz); OBSERVABILITY-REVIEW.md §5.4).** On
  `ccda-push`, `observability-check` in two runs: 31 alerts caused and delivered to a test receiver, 12 documents' traces
  whole, telemetry over TLS under a private CA, no test patient's detail in the telemetry, and all 510 documents sent
  during the faults through at the end. `SDH_ALERT_TOOLS` is a folder with `loki`, `prometheus` and `alertmanager`;
  `SDH_OBS_STEPS` picks steps. A search of hours of traces ran the telemetry pod out of memory, so each of its programs
  now has a limit of its own (`GOMEMLIMIT`).
- **CSV privacy end to end (2026-12-30, revision (lu); CSV-PRIVACY.md §9).** On `csv-files`, `csv-privacy-check` passed
  after two lockbox faults it found were fixed: a second copy of a restricted record was shown to operators, and a
  source-blocked record made `lineage` answer `500`. The register's table changed its key at the transform stage's start,
  and matching again wrote the copy the earlier release had missed. `labels-check` passed. On `ccda-push`,
  `csv-privacy-check` (a patient no restriction can find, and its alert) and `lockbox-check` passed after two more were
  fixed: an alert missed what a pod counted in its first minute, and one record of 6,090 was refused as damaged, being
  a copy of another length. The gold check then read 6,044 open records whole and was refused all 60 held ones. `stop`.
