# AWS proof of concept: configuration, sizing and lifecycle (2026-11-12)

**Status:**
- IAM is applied (`deploy/aws/iam`).
- The Terraform state bucket and the persistent layer were created on 2026-11-12 (81 resources; a re-plan shows
  no drift).
- A trial `up`/`down` of the cluster alone passed on 2026-11-12:
  - 2 base nodes; Postgres and Kafka on the kept volumes; KEDA; the autoscaler, with Pod Identity credentials;
    the topics (48/48/48/1/1/1 partitions; 24 until 2026-11-15, 4/6/8 until 2026-11-13) and database roles;
  - then a drain, a clean stop, snapshots, the cluster destroyed, the schedule removed, and nothing left over.
  - The guard ran once with no cluster and succeeded. On 2026-11-12 it also deleted a live cluster (fired by
    mistake, see the load test below): node groups and cluster gone in 11 minutes; `poc.sh down` afterwards found
    no cluster, snapshotted both volumes and left nothing running.
  - Postgres holds a table `sdh_poc_marker` with one row: the next `up` should find it, which proves the data
    survives a new cluster.
- The pipeline ran on AWS on 2026-11-12 (`poc.sh up --hours 2`, then `down`):
  - `apply.sh` deployed the four stages; every stage got its credentials from Pod Identity, with no API token
    mounted, and used KMS and S3 with no errors;
  - the two landing pods ran on different nodes, exactly one holding the lease;
  - the smoke test, `deploy/aws/k8s/pipeline/check.sh`, put the 12 sample documents in the intake bucket: all
    12 were landed (and deleted from the intake), split, converted and transformed (12 records, 7 mapped to a
    bundle, 5 kept as they came), and no log held document content or an object key;
  - KEDA scaled split to 2, convert to 2 and transform to 4 on the backlog, and back;
  - the marker table `sdh_poc_marker` was found on the new cluster, so the data survives one.
  - The Spot burst nodes couldn't be launched (`UnfulfillableCapacity`), so 3 transform pods stayed Pending
    until the backlog cleared. Not the quota, as first thought: see the load test.
- A load test ran on 2026-11-12 (`deploy/aws/k8s/pipeline/load-test.sh`, 2,450 objects, 312 MB: 80 copies of
  each of mapping's 30 test documents and 10 of each of the file connector's 5 error inputs). It was stopped
  part-way, as below. What it showed:
  - **The split stage can't keep up, and slows as bronze grows.** It reads each landed item with a scan of
    `ccda_push_landing.landed_items`, which is partitioned by day, so a lookup by item ID reads every manifest of
    the day, and every commit adds one (corrected 2026-11-12: it isn't unpartitioned): about 800 manifests
    and 10 s a lookup by the time 800 items had landed, rising with each item. Split (and so convert and
    transform) went from about 6 items a minute to about 1. `split_records` has the same shape (85, then 324
    manifests; 1–4 s a lookup), and so does any reader of it: the gold check read only about 6 bundles a minute.
    From 22:45 UTC throughput rose about tenfold (75–90 items per 5 minutes) for reasons not found: the deployer
    can't read bronze's metadata, by design. **Needs a fix in the connectors** before a larger load: lookups by
    key that prune manifests (partitioning or sorting the tables by item ID) and regular manifest rewriting.
  - Landing kept up: all 2,450 objects were in the intake 22 s after the server-side copy began, and landed at
    about 80 a minute. When the stages were paused, about 475 items had been split, 470 converted and 225
    transformed (245 records `TRANSFORM_CHECK_FAILED`, the set's expected failures), about 715 bundles were in
    gold, and about 2,000 landed items were still queued for the split stage (kept; they resume next session).
    The split and convert error inputs were all still queued, so their handling wasn't seen at volume.
  - **Landing failover:** the lease holder was deleted with 1,576 objects still in the intake. The lease moved in
    84 s, never two landing at once, but to the pod that replaced it, not to the standby that had waited 19
    minutes. The new holder's reconcile then scanned `landed_items` (12–18 s a scan) before landing resumed.
  - **Unopenable messages** (junk put on `.split` and `.records`) are rejected and dropped by the convert and
    transform stages (`stage.message_rejected reason=MALFORMED`), not dead-lettered: a dead-letter queue is for
    messages that open. Both DLQs stayed empty.
  - **Spot:** one burst node launched and got a Spot interruption notice 80 s later; every launch after that was
    `UnfulfillableCapacity`. So the quota is not the cause (the node launched): it is Spot capacity for
    `t4g`/`m7g`/`m6g.large` in us-east-2a. Burst capacity here needs more instance types or zones, or on-demand.
  - **The gold check didn't complete.** It needs about 1 CPU and 2.5 GiB, more than the base nodes had free
    while the stages ran, and it read too slowly (above) to finish before the guard fired. Locally, against
    mapping's baseline, it gave the expected results (30 of 30 documents' resource counts; validator errors
    matched for the three bundles tried).
  - **A mistake:** `poc.sh extend --hours 2` (it takes `extend 2`) scheduled the shutdown for that moment.
    Rescheduling 20 s later didn't stop the run the scheduler had already taken, and the guard deleted the
    cluster mid-check. `extend` now refuses anything but a positive number of hours.
- **Fixed after the load test, 2026-11-12, and run on AWS, 2026-11-13** (results below):
  - **Landing failover:** the 84 s wasn't the standby's fault. A listing is one Camel exchange, so the deleted
    holder couldn't stop its route within Kubernetes' default 30 s, was killed, and left its lease to run out
    (60 s TTL). The node now stops listing at the next item when it starts to stop, and the landing pods have
    `terminationGracePeriodSeconds: 90` to finish that item and release the lease (DESIGN.md revision cy). The
    standby should then take over within its 2 s poll, before the replacement pod is even scheduled (the
    anti-affinity keeps it off the node until the old pod is gone). After a crash, with no release, either pod
    may still win once the TTL passes; both are equally ready, since neither loads anything before its lease.
  - **Spot:** the burst group now has six arm64 types of 2 vCPUs and 8 GiB (`t4g`, `m6g`, `m6gd`, `m7g`, `m7gd`,
    `m8g` `.large`, all offered in us-east-2a, 2b and 2c) in all three zones. `poc.sh up --on-demand-burst` puts
    the burst nodes on demand for a performance test (about $0.07/hour each; the on-demand vCPU quota must cover
    8, iam/spot-quota.sh).
  - **The gold check** tolerates the burst taint, so with burst nodes it gets the room it lacked. Its reading is
    as slow as split's (the same lookups), so until the performance work it is run after a small load.
  - **`poc.sh reset`** puts the pipeline back to nothing: the database `sdh`, each pipeline's topics and every
    consumer group, the bronze, silver and gold buckets and the intake prefixes are deleted, then the pipeline is
    deployed again. The keys, the state directory and the tools bucket are kept, and so is the audit archive's
    bucket, which its lock (GOVERNANCE, a day) keeps from being emptied: a reset database beside it reads its older
    chains as deleted, so each database archives under a prefix of its own, written by `reset` (`$STATE/audit-prefix`;
    the harness's `$STATE/audit-prefix-harness`, by `harness-up`) and read by `k8s/pipeline/apply.sh`.
- **Run on AWS, 2026-11-13** (`poc.sh reset`, then `load-test.sh 5 2`: 160 objects, 26 MB; report
  `load/load-20261113T030404Z`):
  - **Landing failover:** the holder was deleted at 30% landed; the standby took the lease **2 s** later (was 84 s).
  - **Spot:** one burst node launched on Spot and stayed; KEDA ran transform at 4 pods and split at 2.
  - **Errors as expected:** split `PARSE_UNBALANCED_ELEMENT` 2 and `PARSE_XML_UNSUPPORTED_ENCODING` 2, convert
    `CONVERT_XML_MALFORMED` 2, transform `TRANSFORM_CHECK_FAILED` 84 (the US Core set's); junk rejected 3 each at
    convert and transform; both DLQs empty.
  - **Gold is readable and right:** the gold check read 238 messages and 78 bundles, 76 of them matched to
    mapping's test documents; every per-document check passed, and the HL7 validator found nothing beyond
    mapping's baselines in the 32 bundles validated.
  - **Throughput** (small, not a performance figure): 868 s end to end, landing 20.6 items/min, split
    11.4 items/min. Split is still the bottleneck (the lookups above).
  - **No duplicate, though the report said so:** it counted 161 `.landed` messages for 160 objects, but 160
    distinct items were split. The standby, on taking the lease, announces the last item landed again (by
    design, STAGES.md §13.2), and the split stage drops the repeat. The one document with 6 bundles is the load
    test's exact resend of the first AliceNewman copy. The load test now checks exactly once by the split
    stage's distinct items, and reports the messages beside them.
  - **Fixed on the way:** `poc.sh reset` left the stages at 0 replicas (they leave replicas to KEDA, and their
    scaling is made last), so it now deletes the stages' workloads and `apply.sh` makes them as on a new cluster.
    The gold check named no bundle, so its per-document checks ran on nothing: it hashed whole files, but a split
    record is only the root element with the XML declaration before it. It now hashes the root element on both
    sides (GoldCheck in the transformer, and gold-check.sh).
  - The session started on images built from the committed connectors plus these fixes. An `up` on a kept
    database whose last load left items part way stays held at split's drain gate (`stage.version_blocked`) until
    those items drain, or `reset`.
- **Outage test, AWS, 2026-11-13** (`load-test.sh 5 2`, outage at 40% for 10 minutes; report
  `load/load-20261113T044533Z`; docs/PERFORMANCE.md §3.6). Every stage, Postgres and Kafka were killed at once
  at 78 of 160 landed. Afterwards every item arrived exactly once, none was left part way, and the gold check
  passed (32 bundles, nothing beyond mapping's baselines). Recovery was slow: split ran at 3 items/min on
  tables holding two runs, and the gold check's read took 23 minutes, longer than `gold-check.sh` waits. The
  message-losing variant (`SDH_LOAD_OUTAGE_LOSE`) is not yet run.
- **Performance baseline, AWS, 2026-11-13** (docs/PERFORMANCE.md §10): 1,020 documents, stopped by agreement after
  103 minutes with 744 in gold: 0.12 documents/s, landed → gold p99 5,526 s, nearly all of it waiting for split;
  KMS signing caps the pipeline at ~41 documents/s. Split slows within a pod as it runs (16 to 6 items/min in 40
  minutes after a restart); the cause is step 1's first job. The run also found the stages' metrics blocked by
  the network policies (now open on 4318) and two pods' metrics colliding in one series (now one per pod).
- **Control harness, AWS, 2026-11-22** (`poc.sh up --hours 3 --on-demand-burst`, `scripts/harness.sh aws`, then
  `down`; docs/CONTROL-API-DESIGN.md §15.12): the ten control API scenarios against the harness pipeline,
  ccda-push held meanwhile, all passed in 15 minutes; `harness-down` removed what it stored and gave ccda-push
  back.
- The prices are approximate us-east-2 on-demand list prices, not checked against the Pricing API.

**Decided with the user, 2026-11-12:**

- Synthetic data only (so §9 does not apply).
- Kafka as one broker pod in the cluster.
- The deployer gets a scoped policy, and Claude writes and applies the Terraform.
- arm64 Graviton nodes.
- **The PoC runs only while in use, at most 8 hours a day**, except for a resilience or performance test. When
  not in use it is shut down, at the lowest cost that keeps its data (§3).
- Postgres runs as a pod on a kept EBS volume, not on RDS. A stopped RDS instance restarts itself after 7 days,
  and it is one more thing to start and stop.

## 1. Goal and constraints

- Run the whole C-CDA → FHIR pipeline on AWS, with every part exercised: landing, split, convert and
  transform; Kafka, Postgres leases and registries, Iceberg on S3, AWS KMS, KEDA and failover.
- Cost money only while it runs, and as little as possible then.
- Expect about 2 GB of source C-CDA (§8 on going bigger).
- Account 493469777520, region us-east-2, identity `claude-poc-deployer` (scoped policies in `deploy/aws/iam`).
- The account's default VPC 172.31.0.0/16, with public subnets in us-east-2a, 2b and 2c.

## 2. Architecture

```
 S3 intake bucket ──► landing (1 active + 1 warm standby, Postgres lease)
                          │  bronze: landed_items, landing_ledger
                          ▼  Kafka <p>.landed  (48 partitions)
                       split (KEDA 1..2)
                          │  silver: split_records
                          ▼  Kafka <p>.split   (48 partitions)
                       convert (KEDA 1..3)
                          │  silver: records
                          ▼  Kafka <p>.records (48 partitions)
                       transform (KEDA 1..4, concurrency 2)
                          │  gold: sdh_fhir.fhir
                          ▼  Kafka <p>.fhir (1)   + DLQs, results
 Iceberg catalog: JDBC on the Postgres pod, through PgBouncer  ·  data: S3 (SSE-KMS)  ·  keys: AWS KMS
 duties: a pod a scaled stage (<stage>-duties) on the on-demand duties node
```

## 3. Two layers, so it can be shut down

| Layer | What | Lifetime | Cost |
|---|---|---|---|
| **Persistent** (`deploy/aws/terraform/persistent`) | KMS keys, S3 buckets, ECR, the Postgres and Kafka EBS volumes and their snapshots, IAM roles, the S3 gateway endpoint, the auto-down state machine | Created once by `poc.sh bootstrap`, never destroyed (keys, buckets and volumes have `prevent_destroy`) | **About $18/month** (§3.2) |
| **Compute** (`deploy/aws/terraform/compute`, plus the Kubernetes objects `poc.sh` applies) | The EKS cluster, its node groups, add-ons and Pod Identity associations, and everything running in it | Created by `poc.sh up`, destroyed by `poc.sh down` or by the guard | **About $0.25/hour** while it exists, $0 after |

Why it works this way:
- The EKS control plane costs $0.10/hour even with no nodes, so scaling the nodes to zero isn't a shutdown.
  Destroying the cluster is.
- Postgres (catalog, leases, registries, fail store) and Kafka keep their data on two 10 GiB EBS volumes from the
  persistent layer. Each new cluster mounts them as static PersistentVolumes, so the Iceberg tables, the leases
  and the consumer offsets carry on across sessions.

### 3.1 The session lifecycle (`deploy/aws/poc.sh`)

1. **`up`:**
   - first schedules the automatic shutdown on AWS;
   - then creates the cluster (about 15 minutes);
   - starts Postgres and Kafka on the kept volumes;
   - installs KEDA and the Cluster Autoscaler;
   - makes the topics and database roles;
   - deploys the pipeline.
2. **`extend N`:** moves the shutdown to N hours from now, within the day's remaining hours.
3. **`down`:**
   - pauses intake and waits for every consumer group's lag to reach 0 (up to 20 minutes);
   - scales the stages to 0 (KEDA paused at 0);
   - stops Kafka and Postgres cleanly;
   - snapshots both volumes and keeps the last 3;
   - destroys the cluster and removes the schedule;
   - warns about anything the cluster left behind.
4. **The guard:**
   - An EventBridge Scheduler one-off schedule, `sdh-poc-auto-down`, starts the Step Functions state machine
     `sdh-poc-auto-down` at the session's end.
   - It deletes the node groups and then the cluster.
   - So a session ends on time even if the laptop is off or asleep, or `up` failed half way.
   - Postgres and Kafka then stop as in a crash, which the pipeline is built to recover from.
   - It never touches the persistent layer.
5. **The 8-hour day:**
   - `poc.sh` keeps a session log in its state directory and counts every session in the local calendar day.
   - `up` refuses once 8 hours are used, and otherwise sets the deadline to what is left.
   - `--long-test "reason" --hours N` (N ≤ 24) lifts the limit for one session, for resilience or performance
     tests; the reason is logged.
   - A session the guard ended counts up to its planned end.

### 3.2 Costs

| | Item | Approx. cost |
|---|---|---|
| Per running hour | EKS control plane | $0.100 |
| | 3 × `t4g.large` on demand (two base nodes and, since revision (dz), the duties node) | $0.202 |
| | 1 × `m7g.xlarge` on demand, the state node (since revision (fk)) | $0.163 |
| | 4 public IPv4 addresses | $0.020 |
| | Node root volumes | $0.007 |
| | **Total** | **≈ $0.49/hour, ≈ $3.9 per 8-hour session** |
| | Spot burst nodes, only when KEDA scales out | ≈ $0.02–0.03/hour each |
| Per month, always | 15 KMS keys (3 KEKs, 4 signing keys, 1 infra key; the control harness's 4 KEKs and 3 signing keys, since 2026-11-22) | $15 |
| | 2 × 10 GiB gp3 state volumes | $1.60 |
| | Snapshots (incremental, last 3 each) | < $0.50 |
| | S3, ECR and Terraform state at this volume | < $1 |
| | **Total** | **≈ $18/month** |

| Usage | Monthly total |
|---|---|
| 40 hours a month | ≈ $38 |
| 8 hours every working day (160 h) | ≈ $97 |
| Plus, per long test | ≈ $0.49 an hour |

These were ≈ $0.25 an hour, $28 and $58 before the duties node (revision (dz)) and the state node (revision
(fk)). An every-weekday month now passes the budget alarm's $80 (below).

The budget alarm `sdh-poc-monthly` stays as a backstop: $80/month (8 hours every weekday is about $62 with the
control harness's keys, so the $60 before was reached by an ordinary month), with emails at 50% and 100% of
actual spend and at 100% of forecast. A cluster left running would cost about $190 a month, so the forecast alert
catches it within days. Lowered from $250 on 2026-11-12; raised from $60 on 2026-11-22, by the admin's
`deploy/aws/iam/apply-admin.sh` (it changes an existing budget's limit and keeps its alerts).

## 4. Choices, and why they are cheap

| Concern | Choice | Rejected, and why |
|---|---|---|
| Kubernetes | EKS 1.37, standard support only (`upgrade_policy`: a version in extended support costs $0.60/hour) | k3s on EC2: no control-plane fee, but no second node for landing's standby |
| Nodes | Managed node groups: `base-a` and `base-b`, one on-demand `t4g.large` each, `duties`, one more for the stages' duties pods (since revision (dz)), `state`, one on-demand `m7g.xlarge` for Postgres, PgBouncer and Kafka alone (since revision (fk)), plus `burst-a`, `-b` and `-c`, one a zone, 0–6 Spot in all (five arm64 `.large` types, not `t4g`, whose surplus credits make it the dearest busy node: PERFORMANCE.md §10; on demand with `--on-demand-burst`), with Cluster Autoscaler (`--max-nodes-total=10`). Managed Spot groups replace a node at risk of reclaim (Capacity Rebalance, which can't be turned off for them): run 49's 25 burst nodes shut down two at a time, and the stages now take that in their stride (revisions (dy), (dz)); self-managed groups or Karpenter could turn it off. One group a zone since 2026-11-18 (DESIGN.md revision (dv)): a group over three zones let Auto Scaling end busy nodes to rebalance its zones, without a drain | Karpenter or Auto Mode: more to set up, or a fee on every instance |
| Postgres | `postgres:18.4` StatefulSet on a kept 10 GiB gp3 volume, snapshotted at each `down` | RDS: restarts itself after 7 days stopped, and is a second start/stop. Aurora Serverless v2: dearer while running. |
| Kafka | 1 KRaft broker (`apache/kafka:4.2.2`) on a kept 10 GiB volume, RF 1 | MSK: ≥ $100/month, or about $540/month serverless |
| Iceberg catalog | JDBC on that Postgres (tested) | Glue: not supported by the code. S3 Tables, Polaris: untested, or one more pod |
| Object store | S3: `sdh-poc-{intake,bronze,silver,gold}-493469777520`, and `sdh-poc-audit-493469777520` for the audit archive (Object Lock, GOVERNANCE, one day; applied 2026-12-14). Intake uses SSE-S3, so the deployer can upload samples; the others SSE-KMS with a bucket key. TLS only, unfinished uploads removed after a day. Bronze, silver and gold keep versions, noncurrent ones for 7 days (§8.1) | — |
| Keys | AWS KMS (`wrap-provider: aws-kms`), the sandbox's Vault keys one for one; rotation off (it adds $1/month per key) | `local`: free, but wouldn't exercise KMS |
| Intake | S3 bucket intake (§5.3.17, claimed by a conditional write) | EFS, Transfer Family SFTP: cost |
| Networking | Default VPC, public subnets, inbound closed; the API endpoint open only to the operator's address, private access for the nodes; S3 gateway endpoint (free) | NAT gateway ($32/month and up) |
| Images | ECR `sdh-poc/<image>`, immutable tags, last 5 kept | — |
| Observability | No control-plane logs (they cost $0.50/GB); pod logs through `kubectl`; OTel collector later if wanted | Container Insights: billed per metric |

## 5. Per-stage configuration

The heap is `MaxRAMPercentage=50` of the limit in every stage. Memory request = limit (Guaranteed QoS).

| Pod | Replicas | CPU req | Mem req = limit | Notes |
|---|---|---|---|---|
| landing | 2 (1 active, 1 standby); never KEDA | 750m | 1 Gi | `SDH_LANDING_STANDBY=true`; required anti-affinity on hostname, so one on each base node; PDB `maxUnavailable: 1`; `Recreate` |
| split | KEDA 1–3 | 1100m | 2 Gi | `<p>.landed`, 48 partitions, lag 5, 8 consumers of 8 items a pod |
| convert | KEDA 1–3 | 400m | 1.25 Gi | `<p>.split`, 48 partitions, lag 5, results off |
| transform | KEDA 1–4 | 1600m | 2 Gi | `<p>.records`, 48 partitions, concurrency 4, 2 consumers, lag 5, results off (below) |
| kafka | 1 | 1 | 3 Gi | on the state node; heap 1 GiB; SASL_SSL only on the network (revision (fk); 200m, 768 MiB and a 384 MiB heap before) |
| postgres | 1 | 1500m | 4 Gi | on the state node; `max_connections` 300, `shared_buffers` 1 GiB; TLS only (revision (fk); 500m, 2 GiB and 128 MiB of buffers before) |
| pgbouncer | 2 | 500m each | 256 Mi limit | on the state node; every stage connects through one of them, over TLS, transaction pooling, at most 110 server connections each, 220 in all (DESIGN.md revisions (ea), (fk); one of 100m before) |
| splitter-, convert-, transform-*-duties | 1 each; never KEDA | 250m each | 1.5, 1 and 2 Gi | `SDH_STAGE_DUTIES_ONLY=true`: the duties alone, no input; required onto the duties node (revision (dz)) |
| KEDA (3 pods), Cluster Autoscaler, CoreDNS, CNI, EBS CSI, Pod Identity agent | — | ~0.5 | ~1.5 Gi | — |
| otel-collector, prometheus | 1 each | 150m | 768 Mi | the stages' metrics for measure.sh (docs/PERFORMANCE.md §10); Prometheus on an emptyDir, so lost at `down` |

- The scaled stages tolerate the `sdh-poc/burst` taint and prefer the base nodes; everything else runs on the base
  nodes only. They have 90 s to stop (DESIGN.md revision (dv)), within a Spot reclaim's two minutes' notice, to
  finish the batch in hand and hand back its claims and any duties lease. Since revision (dz) their duties are
  their duties pods', on a third on-demand node (`aws_eks_node_group.duties`, t4g.large, tainted
  `sdh-poc/duties`, in the second zone), so a Spot reclaim no longer moves them; the stage pods take them up only
  once the duties lease has been free 3 minutes (`SDH_STAGE_DUTIES_FALLBACKAFTER`), as when the duties node is
  lost and its group replaces it, and hand them back after 30. The Cluster Autoscaler's cap counts the duties
  and state nodes (`--max-nodes-total=10`), and the on-demand vCPU quota must cover them (2 and 4 more vCPUs:
  10 at rest, 22 with six burst nodes on demand).
- Producer results are off at every stage, changed from "on at transform" on 2026-11-12: with a bucket intake no
  producer listens for them, and they would need a producer key pair and a results topic. Turn them on at the
  transform stage only if a test needs them (its README).
- The landing pods have no readiness port (a bucket intake opens none), so `apply.sh` tells the active node from
  the standby by its `lease.acquired` audit event.
- Postgres, PgBouncer and Kafka run on the state node (`aws_eks_node_group.state`, an on-demand `m7g.xlarge`
  in us-east-2a, where the volumes are, tainted `sdh-poc/state` for them alone; DESIGN.md revision (fk)). On
  the burstable base node they shared there before, they had 0.6 of a CPU between them once its credits ran out,
  so a run partly measured the node; production gives its database and broker machines of their own. Every
  stage and its Iceberg catalog clients connect to `pgbouncer.sdh-infra.svc:5432`, never to Postgres itself
  (`check-config.sh` checks it); psql, `poc.sh` and the gold check (whose role `gold-check.sh` makes, so
  PgBouncer doesn't know it) go to Postgres directly. PgBouncer's users
  are the stages' roles, written by `poc.sh` (`setup_database`) to the secret `pgbouncer-users`.

**Totals:**
- At rest, on the base nodes, about 8 GiB and 4.65 vCPU requested: more CPU than they have (about 14 GiB and
  3.86 vCPU allocatable), so one Spot burst node stays up while the stack is (about $0.02 an hour): transform's
  one pod asks for 1.6. What runs only on the base nodes asks for about 1.65 vCPU (landing 2 × 0.75, the system
  pods, the collector), so 2.2 is left there for split's and convert's resting pods (1.1 and 0.4); landing asked
  for 0.25 a pod until 2026-11-16 (docs/PERFORMANCE.md §3.4), and Postgres, PgBouncer and Kafka were there too
  until revision (fk).
- The state node holds Postgres, PgBouncer and Kafka alone: about 7.4 GiB and 3.56 vCPU of its ~14.5 GiB and
  ~3.9 vCPU (revision (fk)); the totals here leave it out.
- The duties node holds the three duties pods alone: 4.5 GiB and 0.75 vCPU of its ~6.9 GiB and ~1.9 vCPU
  (revision (dz)); the totals here leave it out.
- At the maximum, about 23.3 GiB and 13.4 vCPU, which needs up to five Spot burst nodes (six allowed): the
  stages ask for the CPU they use under load (split 0.9, transform 1.6, convert 0.4 a pod;
  [PERFORMANCE.md](PERFORMANCE.md) §10), split runs up to 3 pods and transform up to 4.

## 6. Landing exclusivity on AWS

- What exists already:
  - the Postgres lease `landing/<intake>` (TTL 60 s, expiry by the DB clock);
  - the fencing epoch on the bronze tables;
  - the bucket claim.
- Together they let only one landing node land, even if Kubernetes briefly runs two.
- The standby takes over within 60 s after a crash.
- PoC tests (as long tests):
  - kill the active pod;
  - drain its node;
  - terminate its instance;
  - isolate it with a NetworkPolicy (the VPC CNI's policy agent is on).
  - Each time, check the landed items for duplicates.

## 7. IAM

- The deployer's policies and the permissions boundary are in `deploy/aws/iam`.
- The roles in `terraform/persistent/iam.tf`: cluster, node, EBS CSI, Cluster Autoscaler, one per stage, the guard
  and its scheduler.
- All are under `/sdh-poc/` with the boundary.
- The stages use EKS Pod Identity (not yet tested in this code, DESIGN.md:2634).

| Role | S3 | KMS |
|---|---|---|
| landing | intake, bronze: read and write | landed-items KEK; own signing key |
| splitter | bronze: read; silver: read and write | landed-items and records KEKs; own signing key |
| convert | silver: read and write | records KEK; own signing key |
| transform | silver: read; gold: read and write | records and fhir KEKs; own signing key |

All four may also read every signing key's public half, and use the infra key through S3 only (SSE-KMS).

The control harness's pipeline, `harness` (CONTROL-API-DESIGN.md §15.12), has keys of its own: landed-items and
records KEKs, a second of each for its keys scenario to rotate to, and a signing key for each of its three stages
(`alias/sdh-poc-harness-*`). The landing, splitter and convert roles also hold those, and its namespace's service
accounts (`sdh-harness/landing`, `splitter`, `convert`) are linked to the same roles; its control APIs run as them.
It has no transform stage.
Database passwords and the stages' key files are Kubernetes Secrets, made by `poc.sh` from its state directory at
each `up`, not Secrets Manager ($0.40 per secret per month).

## 8. Data volume and storage

- **Storage:**
  - At 2 GB in, bronze, silver, gold and Iceberg metadata come to an estimated ≤ 10 GB, under $0.25/month.
  - Storage costs almost nothing at this scale; the hours the compute runs are what cost money.
- **Time to run 2 GB:**
  - Split is the bottleneck: 1.25 items/s for small documents (DESIGN.md:1986-1999).
  - At about 150 KB per document, 2 GB is about 14,000 documents.
  - That takes about 3 hours on one split pod, or 1.5–2 hours on two, so it fits one 8-hour session.
- **A 10–20 GB soak run as a long test** (about $3–5 of compute):
  - It exercises compaction and snapshot expiry under load, the day-partitioned manifest reads, real-S3
    throughput (never measured, DESIGN.md:2067), and a standby taking over a large ledger.
- Include a few large documents (50–400 MB): they set split's memory and transform's `max-bytes`.

### 8.1 Backups, and restoring to a point in time (2026-11-24, HIPAA.md §11.4 L4)

Built, not yet applied on AWS: the next `poc.sh bootstrap` applies the persistent layer's part, after the IAM
changes it lists are reviewed.
- **Object versions.** Bronze, silver and gold keep versions. A version that stops being current is kept for
  `versions_kept_days` (7), then expires; a delete marker with nothing under it is removed. The stages check this
  under the hipaa profile (`store-versioning`, DESIGN.md §7.6), so their role may `s3:GetBucketVersioning`.
  `poc.sh reset` and `harness-down` empty buckets with deletes, so what they delete stays as noncurrent versions,
  at the usual storage price, for 7 days. **Once applied, it can't be undone:** S3 lets a bucket's versioning be
  suspended, never removed.
- **WAL archiving.** Postgres (stock `postgres:18.4`) archives each WAL segment by copying it into an outbox on its
  data volume (`archive.sh`, synced before Postgres is told it is safe), and closes a segment at least every
  minute (`archive_timeout`). A sidecar, the official `amazon/aws-cli` image pinned by digest, sends the outbox
  to `sdh-poc-backup-<account>` under the role `sdh-poc-postgres-backup` (Pod Identity, service account
  `postgres-backup`), which may read and write that bucket only. A segment is written once (if-none-match), and is
  deleted from the outbox only once it is in S3, so one archived but not yet sent outlasts a restart.
- **Base backups.** `poc.sh up` takes one (`pg_basebackup`, tar, compressed, with the WAL it needs) after the
  database is set up, and `poc.sh db-backup` takes one at any time. It is made on the volume and moved whole into
  the outbox; it is skipped, with a warning, if the volume hasn't twice the databases' size free. `down` closes
  the last segment and waits for the outbox to empty before Postgres stops.
- **Restore.** `poc.sh db-restore --to <time>` stops every stage, flushes the WAL, stops Postgres, and runs a
  one-off pod on the volume (`k8s/infra/restore.yaml`): the newest whole base backup before the time, every
  archived segment, then the data directory moved aside (kept as `$PGDATA.before-<time>`), the base unpacked in
  its place, and recovery set to the time. Postgres replays to it and is promoted; a base backup is taken on the
  new timeline. The stages stay stopped: each stage's check and repair come next (HIPAA-OPERATIONS.md §7), then
  `poc.sh db-resume`, which brings landing up first and lifts each stage's pause as it applies the stage (since
  2026-12-14, DESIGN.md (ix)). The restore covers the whole server (every pipeline's database), so it refuses while the
  harness pipeline is up. Delete the kept data directory by hand once the restore is checked.
- **Window.** Backups expire after 7 days like the versions, so the oldest point a restore reaches is the oldest
  base backup still kept: with no session for a week, none is left until the next `up` takes one.
- **Capacity guard.** The outbox, the WAL and the database share the 10 GiB volume, so a shipper that can't send
  would fill it, and a full volume stops Postgres. Four guards:
  - `poc.sh up` refuses to start without the backup bucket and role (run `bootstrap` first), the likeliest cause;
  - the sidecar `capacity-guard` (`guard.sh`) checks the free space every 30 s, warns under 25%, makes Postgres
    read-only under 10% (`ALTER SYSTEM SET default_transaction_read_only`, kept across restarts), and lifts its
    hold at 20%. While held, the stages' writes fail and are retried, as in a database outage, and `poc.sh`'s own
    writes (`reset`, `harness-up`) fail too;
  - the wal-shipper warns once a minute while anything has waited over 10 minutes;
  - `poc.sh status` (and `up`) show the volume's free space, the outbox, the archive's last failure and any hold.
  The hold hasn't been tried on AWS: what each stage does on a read-only database is untested there.
- **Limits.** A base backup is one object per file (`aws s3 cp`), so one over 5 TB is out of reach, which
  the PoC's databases are far from.

### 8.2 Nothing in plaintext on the network (2026-11-24, HIPAA.md §11.4 L2 and L5)

First for the harness's pipeline (DESIGN.md revision (fi); built, not yet run), then for every pipeline
(revision (fk)), so a performance run measures what a production deployment does. The performance pipeline ran
this way on AWS on 2026-11-24 (runs P and Q, PERFORMANCE.md §10), after three fixes found on the way up:
- the Kafka image's start script (`/etc/kafka/docker/configure`) ends with "unbound variable" unless
  `KAFKA_OPTS` is set when a SASL listener is advertised: it is now set (the listener's own login is in
  `listener.name.sasl_ssl.scram-sha-512.sasl.jaas.config`);
- a StatefulSet doesn't replace a pod that is crash-looping when its spec is fixed: `kafka-0` had to be deleted
  by hand once;
- PgBouncer's rollout added a third pod, for which the state node had no CPU: it now rolls one at a time with
  no extra pod (`maxSurge: 0`), the other serving meanwhile.

What it is:
- **A CA of the PoC's own** (state directory, `pki/`) issues Postgres's, PgBouncer's and Kafka's certificates, by
  their Services' names, made once by `poc.sh up` (secrets `postgres-tls`, `pgbouncer-tls`, `kafka-tls`).
- **Postgres** takes TLS only (TLS 1.2 or later): `pg_hba.conf`, a ConfigMap, has `hostssl` lines and a
  `hostnossl ... reject`, and the harness's database, `sdh_harness`, takes its own roles only. Only psql and
  `pg_basebackup` in the pod use the socket.
- **PgBouncer** (two of them since revision (fk)) takes TLS only from the stages (`client_tls_sslmode =
  require`; the stages check its name, `verify-full`) and verifies Postgres's (`server_tls_sslmode =
  verify-full`). This is L2 on the PoC; the Testcontainers harness doesn't try it yet.
- **Kafka** has no plaintext listener on the network: clients use SASL_SSL on 9094, with SCRAM-SHA-512, and the
  standard authorizer with `allow.everyone.if.no.acl.found=false`. The controller, the broker's own connections
  and the admin tools that `poc.sh` and `load-test.sh` run in its pod use plaintext listeners on 127.0.0.1, which
  nothing outside the pod can reach; their principal, `User:ANONYMOUS`, is the only super user. The Service and
  the network policies have 9094 only.
- **Every Kafka client has a user of its own** (`poc.sh` `pipeline_kafka`, at `up`): each stage of each pipeline
  (`landing-<p>`, `splitter-<p>`, `convert-<p>`, `transform-<p>`) with the rights
  `deploy/reference/kafka-acls.sh` grants; `keda`, which may only describe the stages' inputs and groups, to
  read their lag (a `TriggerAuthentication`, `keda-kafka`, beside each `ScaledObject`); and
  `gold-check-<p>`, which may only read `<p>.fhir`. Each password is in the state directory, given to its pod in
  a secret (`SDH_KAFKA_JAAS`).
- **The performance pipelines run the hipaa profile**, with nothing waived (`ReferenceConfigurationTest` checks
  all four stages' settings): Kafka over SASL_SSL, Postgres through PgBouncer with `verify-full`, both servers'
  CA at `/run/secrets`. The gold check goes to Postgres itself with `verify-full`, and to Kafka as its user.
- **The harness pipeline** (`poc.sh harness-up`, `k8s/harness/apply.sh`) is deployed from
  `deploy/reference/*-application.yml`, straight to Postgres with `verify-full` (not through PgBouncer), with its
  database and roles from `deploy/reference/postgres.sql`. Changed from the reference files, and only: the
  landing source (an HTTP push intake, for the harness), the key aliases (`alias/sdh-poc-harness-...`), and the
  convert stage's next registry (there is no transform stage). `AwsTarget` cuts the database off by stopping
  Postgres, since the harness doesn't go through PgBouncer.
- **Runs before and after aren't comparable** (PERFORMANCE.md §10): TLS, SCRAM logins, two PgBouncers and the
  state node all change at once. The new baselines are runs P (35/s: 32.5 documents a second, p99 124 s) and Q
  (100/s: 62.6 documents a second, $12 a million).
- **What's left in plaintext:** the stages' metrics to the collector beside them (no PHI; the profile allows it),
  and inside the Kafka pod, on its loopback.

## 9. If the data were real PHI

This configuration is for synthetic data only. Real PHI would need:
- a BAA;
- private subnets with a NAT gateway or interface endpoints (about $35–100/month);
- Kafka TLS and ACLs, and Postgres TLS, for every pipeline (built since revision (fk), run on AWS for the performance pipeline: §8.2);
- CloudTrail data events.

The full list, with the HIPAA provisions behind each item, is [HIPAA.md](HIPAA.md) §8.5; what the product itself still lacks is §8.1.

## 10. Order of deployment

0. **Access:** done (`deploy/aws/iam`).
   - After the 2026-11-12 lifecycle change, the admin re-runs `deploy/aws/iam/apply-admin.sh` once to load the
     new policy versions: EBS volumes and snapshots, the guard, and no more RDS.
1. **Tools on the operator's machine:** `terraform` ≥ 1.10 and `kubectl` (deploy/aws/README.md). Done (1.17.2, 1.37.2).
2. **`poc.sh bootstrap`:** the state bucket and the persistent layer. Done, 2026-11-12.
3. **Images:** `deploy/aws/build-images.sh` builds the four customer images for arm64 in sdh-it, with no
   emulation, and pushes them to ECR.
   - First built 2026-11-12 (tag `0.1.0-SNAPSHOT-20261112T1836Z`).
   - The digests are in the state directory's `images.env`.
   - Not signed yet (`scripts/sign-release.sh`).
4. **Pipeline:** `deploy/aws/k8s/pipeline/apply.sh`, which `poc.sh up` runs (written 2026-11-12, not yet run on
   AWS). It is derived from `deploy/sandbox` and the stages' README Deployments:
   - AWS KMS (`alias/sdh-poc-<p>-*`) in place of Vault, and S3 in place of SeaweedFS, through each stage's role
     (EKS Pod Identity), so no token or access key is in a secret;
   - the bucket intake, `s3://sdh-poc-intake-<account>/<p>/`, in place of HTTP push; objects are deleted once
     landed;
   - the sizes, service accounts and KEDA maxima in §5 and §7;
   - egress only to DNS, Postgres, Kafka, AWS's HTTPS endpoints and the Pod Identity agent.
   - The stages' inbox key pairs and gold's readers' key pair are made once in the state directory's `keys/`,
     beside the KMS signing keys' public halves. Run it again on its own to apply a change.
5. **Tests:**
   - a smoke set (`deploy/aws/k8s/pipeline/check.sh`; passed 2026-11-12), then 2 GB;
   - a load with each stage's error inputs (`deploy/aws/k8s/pipeline/load-test.sh`; tried 2026-11-12, stopped
     part-way: the split stage's lookups, Status), followed by the gold check (`gold-check.sh`): every bundle in
     gold read as a downstream reader would, checked against mapping's baselines, and a few of each document
     run through the HL7 FHIR validator (US Core 6.1.0), in the cluster, as the read-only role gold-reader;
   - failover (§6) and scaling (each stage to its maximum and back), as long tests;
   - the failure and correction commands (STAGES §15);
   - a drain-and-deploy;
   - the soak run.
6. **`poc.sh down`** after every session.
