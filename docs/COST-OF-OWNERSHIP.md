# Cost of ownership

What running a pipeline costs a buyer on AWS, beyond the licence: the infrastructure that bills whether or not
documents arrive, the storage that grows with every document kept, and what each document costs to process.
Written 2026-11-30 for buyers, their finance teams and the delivery teams sizing a deployment. It prices the
reference deployment (`deploy/reference/aws`, [INSTALL-AWS.md](security/INSTALL-AWS.md)) with the sizes and rates
measured on the AWS proof of concept ([PERFORMANCE.md](PERFORMANCE.md), [DEPLOYMENT.md](DEPLOYMENT.md)).

**How to read the figures:**
- **Prices are AWS's published on-demand list prices for us-east-1** checked on 2026-11-30 (§2). They are not a
  quote. Check them in the AWS Pricing Calculator for your region and date before relying on them. Any
  discounts you hold (Savings Plans, reserved instances, an enterprise agreement) lower them.
- **Sizes are measured, not modelled.** They come from C-CDA documents: 90,000 copies of 30 sample documents of
  about 119 KB each, on the PoC. Real documents may compress differently. Other formats differ, most of all in
  Postgres, which grows by records rather than bytes (§4.3).
- **"Estimated" means not measured.** Each such figure says how it was reached.
- **Not included:** people, support, the licence, the FHIR server or warehouse that reads gold, the buyer's SIEM
  and audit store, a second region for disaster recovery, and the account's own baseline (§8).

## 1. Summary

A pipeline costs money in three layers:

| Layer | What it is | Bills when idle? | Order of size |
|---|---|---|---|
| **Standing infrastructure** (§3) | The cluster, its nodes, the database and broker instances, the network controls, the keys | **Yes**, by the hour, whether or not documents arrive | **About $1,300 a month** for the reference platform |
| **Storage kept** (§4, §5) | The documents and records in S3, the registries in Postgres, the broker's 30 days, the audit log | **Yes**, by the GB-month, and it grows with every document kept | Tens of dollars a month in year 1 for a small population; **thousands a month** after 5 to 10 years for a large one, unless managed |
| **Processing** (§6) | Compute beyond the standing nodes, KMS and S3 requests, audit log intake | No: per document | **About $45 to $60 a million documents** (S3 and KMS measured 2026-12-01) |

For a population's daily flow, the standing nodes do the processing, so the first two layers are nearly all of the
bill. **Postgres, not S3, becomes the largest storage cost over the years** (§5): the stages' registries keep a
row for every record by default, on Multi-AZ database storage that costs ten times S3 Standard a GB. Registry
retention, the audit journal's export and pruning, and S3 storage classes are the buyer's levers (§7).

Monthly totals for a population's daily flow, at 4 documents a person a year (§5.1):

| Population | Year 1 | Year 5, everything kept as is | Year 5, managed (§5.2) | Year 10, kept as is | Year 10, managed |
|---|---|---|---|---|---|
| 5 million | about $1,450 | about $1,900 | about $1,550 | about $2,350 | about $1,700 |
| 30 million | about $2,450 | about $4,750 | about $2,900 | about $7,600 | about $3,650 |
| 40 million | about $2,850 | about $5,950 | about $3,450 | about $9,700 | about $4,450 |

Each total is the standing infrastructure (§3, $1,300), the storage at that year (§5; year 1 as kept as is) and
the year's processing (§6, at $47 a million, measured; until 2026-12-01 these used an estimate of $20). It doesn't include a larger database instance, which the "kept as
is" columns would need long before year 5 (§5.3).

## 2. Prices used

| Service | Item | Price (us-east-1, on demand) |
|---|---|---|
| EKS | Control plane, standard support | $0.10 an hour |
| EC2 | `m7g.xlarge` (4 vCPU, 16 GiB) | $0.1632 an hour |
| | `t4g.micro` (the bastion) | $0.0084 an hour |
| EBS | gp3 | $0.08 a GB-month |
| RDS for PostgreSQL | `db.t4g.medium`, Multi-AZ | $0.129 an hour |
| | gp3 storage, Multi-AZ | $0.23 a GB-month |
| | Backup storage beyond the database's size | $0.095 a GB-month |
| MSK | `kafka.t3.small` broker | $0.0456 an hour |
| | Broker storage | $0.10 a GB-month |
| S3 | Standard, first 50 TB / next 450 TB / beyond | $0.023 / $0.022 / $0.021 a GB-month |
| | Glacier Instant Retrieval | $0.004 a GB-month |
| | PUT, COPY, POST, LIST / GET | $0.005 / $0.0004 a thousand |
| KMS | A key | $1 a month, plus $1 a month for each of its first two rotations |
| | Symmetric requests (`Encrypt`, `Decrypt`) / asymmetric ECC (`Sign`) | $0.03 / $0.15 per 10,000 |
| Network Firewall | An endpoint | $0.395 an hour, plus $0.065 a GB processed |
| VPC | NAT gateway | $0.045 an hour, plus $0.045 a GB |
| | Interface endpoint, a zone | $0.01 an hour, plus $0.01 a GB |
| | Public IPv4 address | $0.005 an hour |
| CloudWatch Logs | Ingestion / storage | $0.50 a GB / $0.03 a GB-month |
| Secrets Manager | A secret | $0.40 a month |
| WAF | A web ACL / a rule | $5 / $1 a month, plus $0.60 a million requests |

Checked against the AWS Price List API (`pricing:GetProducts`, us-east-1) on 2026-11-30. A month is 730 hours.
Sizes here are decimal (10⁹ and 10¹² bytes); AWS bills storage by the binary GB (2³⁰ bytes), so the storage
costs here are about 7% high.

## 3. Standing infrastructure: what bills whether or not documents arrive

The reference platform (`deploy/reference/aws/terraform/platform` and `keys`), as its defaults make it, for one
pipeline:

| Item | As the reference makes it | A month |
|---|---|---|
| EKS control plane | One cluster | $73 |
| Nodes | 3 × `m7g.xlarge` on demand, one a zone, fixed (no node autoscaling) | $357 |
| Node disks | 3 × 50 GiB gp3 | $12 |
| Postgres | RDS `db.t4g.medium`, Multi-AZ | $94 |
| Postgres storage | 100 GiB gp3, allocated (billed whether used or not; grows itself up to 400 GiB) | $23 |
| Kafka | MSK, 3 × `kafka.t3.small` | $100 |
| Kafka storage | 3 × 100 GiB | $30 |
| Egress firewall | AWS Network Firewall, one endpoint | $288 |
| NAT gateway | One, with its address | $37 |
| Interface endpoints | 10 services (KMS, STS, EKS auth, ECR × 2, Logs, EC2, SSM × 3) in 3 zones | $219 |
| Bastion | `t4g.micro`, SSM only | $8 |
| KMS keys | 3 KEKs, 4 signing keys, 1 platform key | $8, rising to $14 as the KEKs rotate yearly |
| Secrets | 7 broker logins (one more for each gold reader) | $3 |
| WAF | The push intake's web ACL, 5 rules | $10 |
| CloudWatch Logs | Flow, DNS, firewall, cluster, database and broker logs at idle (365 days), the audit group (§6) | $10 to $30, estimated; grows with traffic |
| Audit archive writes | Each stage and control pod writes a new object a minute while its journal grows (HIPAA-OPERATIONS.md §3.4): about 15 pods at idle, 21,600 PUTs a day | About $3; more pods under load, at most one PUT a pod a minute. Estimated |
| Cognito | The operators' user pool | Nothing for a few operators |
| **Total** | | **About $1,300 a month, $15,500 a year** |

The hourly part (about $1.61 an hour) agrees with what the installation's test environment is expected to cost
([INSTALL-AWS.md](security/INSTALL-AWS.md) §0.4, about $1.66 an hour).

**Why it never stops:**
- **The pipeline is always on.** The landing node runs two pods (one serving, one standby). Each scaled stage keeps
  at least one pod, so an item is taken up when it arrives. Each control API runs two. Their CPU requests come to
  about 4.8 vCPU of the 12 the three nodes have. None of it can be scaled to zero without stranding items or
  missing deliveries ([DEPLOYMENT.md](DEPLOYMENT.md), "Scaling").
- **The security controls bill by the hour:** the firewall endpoint, the NAT gateway and the interface endpoints
  are about $540 a month, 42% of the total, with no traffic at all. They keep the pipeline's traffic off the
  internet and its egress to named hosts ([HIPAA.md](HIPAA.md), [HARDENING.md](security/HARDENING.md)). Fewer
  zones for the endpoints saves about $73 a month a zone, at the cost of the endpoints' availability in that zone.
- **The database and broker are Multi-AZ by design,** so a zone's loss doesn't stop the pipeline. A single-zone
  database costs half as much, but a zone's outage then stops every stage until it is back.

**What it carries.** The three nodes carry a population's daily flow: on the reference's pods, an estimated 10 to
15 documents a second, from the per-pod rates measured on the PoC (PERFORMANCE.md §10). That is not measured on the
reference itself. Even a 40-million population averages about 5 a second, perhaps 15 to 25 at a weekday peak
([DESIGN.md](DESIGN.md) §5.3.2a), so a peak queues for a while and clears. An initial load needs more nodes for its
duration (§6.2).

**One platform a pipeline.** The reference makes a whole platform for each pipeline. A second pipeline on the same
cluster, database and broker would share most of the standing cost, but the reference doesn't provide that layout.

**What lowers it:**
- **Savings Plans and reserved instances** for the nodes, the database and the brokers. These are about $550 of the
  $1,300. AWS's published one-year discounts are roughly a third; three years, more.
- **An account that already has a firewall, NAT and endpoints** (a landing zone with shared egress) need not pay
  for them again. The pipeline's network rules still apply ([NETWORK.md](security/NETWORK.md)).

## 4. Storage: what each document leaves behind

### 4.1 Per document, measured

| Where | What | Per C-CDA document | Kept | Price a GB-month |
|---|---|---|---|---|
| S3 `intake` | The document as delivered, deleted once landed; its noncurrent version stays for the recovery window | about 119 KB | 35 days (`recovery_window_days`) | $0.023 |
| S3 `bronze` | The document as received, encrypted and compressed (`landed_items`) | about 11 KB | The legal term: what must be kept | $0.023 |
| S3 `silver` | The split and converted records (`split_records`, `records`) | about 36 KB | Any term; can be rebuilt from bronze | $0.023 |
| S3 `gold` | The FHIR resources | about 12 KB | The legal term: what must be kept | $0.023 |
| Postgres | The stages' registries, the landing ledger, the Iceberg catalog, the audit journal | about 14.7 KB (4.5 of it the audit journal) | For ever by default (§4.3) | $0.23 (Multi-AZ) |
| Kafka | The four topics' messages, signed and sealed, one copy | about 21.9 KB, times 3 copies | 30 days | $0.10 |
| CloudWatch Logs | The audit events (13 a document) | about 4.5 KB, estimated from the journal | 6 years (`audit_log_retention_days`) | $0.03 |
| S3 `audit` | The same events in the audit archive, gzipped JSON lines with each entry's hash | about 1.5 KB, estimated (not measured) | Counsel's period, six years by default, locked | $0.023 |

Sources: DESIGN.md §5.3.2a (run 54) for S3; DEPLOYMENT.md, "Sizing Postgres and Kafka for an initial load" (runs 62
and 63) for Postgres and Kafka.

### 4.2 Per million documents kept

| Kept | GB | A month |
|---|---|---|
| Bronze and gold, S3 Standard | 23 | $0.53 |
| Bronze and gold, Glacier Instant Retrieval | 23 | $0.09 |
| Silver, S3 Standard | 36 | $0.83 |
| Postgres, all of it | 14.7 | $3.38 |
| Audit events in CloudWatch | 4.5 | $0.14 |
| The audit archive, S3 Standard (Glacier Instant Retrieval allowed under the lock) | 1.5, estimated | $0.03 |

A document kept in Postgres costs about four times what it costs in all of S3's layers together.

### 4.3 What decides how much stays

- **Bronze and gold** are the record. Keep them for the legal term, set as each stage's retention
  ([RETENTION.md](security/RETENTION.md) §2.1). They are the floor of the storage cost.
- **Silver** can be rebuilt from bronze, so its retention may be shorter, a year or less.
- **The registries** in Postgres keep a row for every record at every stage, for ever by default. A **registry
  retention** (DEPLOYMENT.md, "Registry retention") deletes the convert and transform stages' rows a set time after
  each item completes. What it never deletes is the split stage's registry and the landing ledger: an estimated
  5 KB a document at most, from their measured schemas.
- **The audit journal** stays in each stage's schema until exported and pruned (HIPAA-OPERATIONS.md §3.3). A
  pruning schedule keeps it to the export window. The exported copy goes to CloudWatch (6 years by default) and the
  buyer's SIEM.
- **Records, not bytes, grow Postgres.** A CSV row or an X12 transaction is a record, so a format with many records
  an item grows Postgres by its records. Only C-CDA (one record a document) is measured.
- **Replaced versions.** Every bucket is versioned, so S3 also holds, for 35 days, every file replaced by compaction
  or deleted by a retention run. That is not measured. Allow up to a month's writes more.

## 5. Storage over the years

### 5.1 Assumptions

- **4 documents a person a year,** about one an encounter: the least certain figure, 2 to 10 is plausible
  (DESIGN.md §5.3.2a). The totals scale with it.
- **Daily flow only:** no initial load of history (that is §6.2).
- **Prices as §2,** constant. Storage prices have historically fallen, not risen.

### 5.2 Two ways of keeping it

- **Kept as is:** the reference's defaults. Every layer in S3 Standard, every registry row for ever, the audit
  journal kept in Postgres.
- **Managed:** what a buyer would likely choose:
  1. Silver kept a year.
  2. Bronze and gold older than a year moved to Glacier Instant Retrieval by an S3 lifecycle rule.
  3. A registry retention of 90 days on convert and transform.
  4. The audit journal exported and pruned monthly.

  The reference makes none of the lifecycle rule's transitions (step 2) today; the buyer adds them.

### 5.3 Projections

What is stored at the end of each year, and its monthly cost:

**Kept as is:**

| Population | Year | Documents | S3 (all layers) | Postgres | Kafka, a broker | S3 a month | Postgres a month | Kafka a month | Audit a month | **Storage a month** |
|---|---|---|---|---|---|---|---|---|---|---|
| 5 million | 1 | 20 M | 1.4 TB | 0.3 TB | 36 GB | $32 | $68 | $11 | $3 | **$113** |
| | 5 | 100 M | 6.1 TB | 1.5 TB | 36 GB | $141 | $338 | $11 | $14 | **$503** |
| | 10 | 200 M | 12 TB | 2.9 TB | 36 GB | $277 | $676 | $11 | $16 | **$980** |
| 30 million | 1 | 120 M | 8.5 TB | 1.8 TB | 216 GB | $194 | $406 | $65 | $16 | **$681** |
| | 5 | 600 M | 37 TB | 8.8 TB | 216 GB | $846 | $2,029 | $65 | $81 | **$3,020** |
| | 10 | 1,200 M | 72 TB | 18 TB | 216 GB | $1,638 | $4,057 | $65 | $97 | **$5,857** |
| 40 million | 1 | 160 M | 11 TB | 2.4 TB | 288 GB | $259 | $541 | $86 | $22 | **$908** |
| | 5 | 800 M | 49 TB | 12 TB | 288 GB | $1,128 | $2,705 | $86 | $108 | **$4,027** |
| | 10 | 1,600 M | 96 TB | 24 TB | 288 GB | $2,167 | $5,410 | $86 | $130 | **$7,792** |

**Managed:**

| Population | Year | S3 (all layers) | Postgres | S3 a month | Postgres a month | Kafka a month | Audit a month | **Storage a month** |
|---|---|---|---|---|---|---|---|---|
| 5 million | 1 | 1.4 TB | 0.15 TB | $32 | $34 | $11 | $3 | **$80** |
| | 5 | 3.2 TB | 0.55 TB | $40 | $126 | $11 | $14 | **$190** |
| | 10 | 5.5 TB | 1.1 TB | $49 | $241 | $11 | $16 | **$317** |
| 30 million | 1 | 8.5 TB | 0.9 TB | $194 | $204 | $65 | $16 | **$479** |
| | 5 | 19 TB | 3.3 TB | $238 | $756 | $65 | $81 | **$1,140** |
| | 10 | 33 TB | 6.3 TB | $294 | $1,446 | $65 | $97 | **$1,902** |
| 40 million | 1 | 11 TB | 1.2 TB | $259 | $272 | $86 | $22 | **$639** |
| | 5 | 26 TB | 4.4 TB | $318 | $1,008 | $86 | $108 | **$1,520** |
| | 10 | 44 TB | 8.4 TB | $392 | $1,928 | $86 | $130 | **$2,535** |

S3 includes the intake bucket's 35 days of documents as delivered: 0.2 TB for 5 million people, 1.8 TB for 40
million. Kafka and the intake bucket hold a window, not history, so they don't grow with the years. The audit
events stop growing after their 6 years.

**What the tables don't show:**
- **The database instance must grow too.** A `db.t4g.medium` (4 GiB of memory) serves the reference's 100 GiB.
  With terabytes of registry, the indexes outgrow memory and every claim slows (DESIGN.md §5.3.2a). A larger class
  costs hundreds to thousands of dollars a month more, Multi-AZ. Kept as is, a 30- or 40-million population needs
  one within the first year or two. Managed, Postgres still grows by what is kept for good, so plan the class with
  the volume. This is the strongest reason to set a registry retention.
- **The reference's volumes must be raised.** For a 30-day retention, a broker must hold 30 days of messages:
  216 GB at 30 million people and 288 GB at 40 million, against the reference's 100 GiB. Raise
  `kafka_volume_gib` before the flow starts, or shorten the topics' retention. Shortening it limits how long an
  outage can last without a rebuild ([PERFORMANCE.md](PERFORMANCE.md) §12). Postgres grows itself up to 400 GiB
  (`max_allocated_storage`). Past that, raise `db_allocated_storage`. RDS volumes reach 64 TiB.
- **Database backups.** RDS keeps 35 days of point-in-time backups. Backup storage up to the database's size costs
  nothing, beyond it $0.095 a GB-month. With a busy database, the 35 days of changes may pass its size. Not
  measured.
- **Replaced versions** in S3 (§4.3).

## 6. Processing: what each document costs

### 6.1 The daily flow

The standing nodes (§3) process a population's daily flow, so its compute costs nothing beyond them. What each
document adds:

| Item | Per million documents | How it was reached |
|---|---|---|
| S3 requests | about $35 | **Measured** (INSTALL-AWS.md §7 step 7, 2026-12-01: 33,000 C-CDA documents on the reference platform): 5.2 PUT or LIST requests a document ($0.005 a thousand) and 23.4 GET or HEAD ($0.0004 a thousand), across intake, bronze, silver and gold. Silver's are most of them (3.3 PUTs, 12.6 GETs): its files are written in small batches and rewritten by compaction. The estimate before was up to $15. **Measured again 2026-12-04** (part 3, after DESIGN.md (hj) and (hk), the restore drill's requests included): 4.8 PUT or LIST and 24.2 GET or HEAD a document, silver's 3.2 and 14.5: about $34. (hj) and (hk) cut the bytes (bronze's GETs 5.8 → 2.1 MB a document, silver's uploads 12% and its noncurrent versions 27%), not the count of requests. |
| KMS requests | about $10 | **Measured** the same way: 3.2 requests a document (1.75 `Decrypt`, 1.25 `Encrypt`, 0.21 `GenerateDataKey`; `Sign` 0.003), 85% by the stages' pods, the rest by AWS services on their behalf. The estimate before was under one a document. |
| Audit events into CloudWatch | about $2 | 13 events a document, about 4.5 KB, at $0.50 a GB. |
| **Total** | **about $47** | |

For a 40-million population (about 13 million documents a month), that is about $630 a month.

Data leaving AWS costs extra, if gold's readers or the producers are outside it (about $0.09 a GB to the internet).
In the same region, S3 through the gateway endpoint costs nothing to move.

### 6.2 An initial load

An initial load of a population's history needs more than the standing nodes. On the PoC, extra nodes were added
only while the queues had work: Spot nodes, priced at on-demand rates in the figures that follow.

| | Measured on the PoC | Source |
|---|---|---|
| Rate | 60 to 72 documents a second, one pipeline | PERFORMANCE.md §10, runs 41 to 59; PERFORMANCE-MILESTONES.md |
| Compute | **$10 to $13 a million documents** (nodes at on-demand prices, EKS, KMS signing; storage and S3 requests not counted) | Runs 41 and 42, 53 |

So, for **15 million documents** (about 3 days at 60 a second):

| Item | One-off | Then a month, while kept |
|---|---|---|
| Compute | $150 to $200 | |
| S3 requests, KMS, audit intake (§6.1) | about $700 | |
| Storage added: bronze and gold 345 GB, silver 540 GB | | $20 |
| Postgres added: 220 GB | | $51 (until a registry retention prunes it) |
| Kafka: 329 GB a broker held 30 days | | $99, for the month after |

The broker's volume and the database's must be sized for the load before it starts (DEPLOYMENT.md, "Sizing
Postgres and Kafka for an initial load"). A load of 10 years' history for 40 million people is about 1.6 billion
documents. That is 100 times the above, run as several pipelines or intake shards at once (DESIGN.md §5.3.2a).

## 7. The buyer's levers

| Lever | Saves | At the cost of | Where |
|---|---|---|---|
| A registry retention (convert, transform) | Most of Postgres's growth, and the larger instance it would need | A message replayed by hand after the window is processed again; a pruned item's status queries say nothing | DEPLOYMENT.md, "Registry retention" |
| Export and prune the audit journal | 4.5 KB a document of Postgres | The export must run and be checked | HIPAA-OPERATIONS.md §3.3 |
| Silver kept for less than bronze and gold | Most of S3 | A reprocess of older items rebuilds silver from bronze first | RETENTION.md §2.1 |
| Older bronze and gold in a colder S3 class | About 80% of their S3 cost | A retrieval charge when an old document is read; 90-day minimum in the class | An S3 lifecycle rule, added by the buyer |
| Savings Plans and reserved instances | Roughly a third of nodes, database and brokers | A one- or three-year commitment | The buyer's AWS account |
| Shared egress (firewall, NAT, endpoints) from a landing zone | Up to $540 a month | The pipeline's rules applied there | NETWORK.md |
| A shorter broker retention | Broker storage | A shorter outage before messages must be rebuilt | PERFORMANCE.md §12 |

What a buyer should not cut: the Multi-AZ database and broker, the encryption and its keys, the versioning and
Object Lock that a restore needs, and the bronze and gold kept for the legal term. Each is part of what the
product's HIPAA capabilities rest on ([HIPAA.md](HIPAA.md)).

## 8. Not covered here, and still to measure

**Not covered:**
- People to operate it, the vendor's support, and the licence.
- The FHIR server, warehouse or other gold reader, and the buyer's SIEM and audit store.
- A second region for disaster recovery. Its cost would be close to a second standing platform, plus cross-region
  replication of the buckets.
- The account's own baseline: CloudTrail, GuardDuty, Security Hub, Config and the like, usually run once for an
  organization.
- Other clouds: the pipeline runs elsewhere ([DEPLOYMENT.md](DEPLOYMENT.md)), but only AWS is priced here.

**Measured 2026-12-01** (INSTALL-AWS.md §7 steps 6 and 7, 33,000 C-CDA documents on the reference platform):
S3 and KMS requests a document (§6.1, above); the reference platform's own rate, 3.8 documents a second on its
three nodes, with transform and split pods left `Pending` for want of CPU requests (§3); and the versioned
buckets' replaced files: silver kept 441 KB a document of noncurrent versions beside its 113 KB current, gold 31 KB
beside 87 KB (§4.3; their expiry is the lifecycle rule's). Cost Explorer for the whole of part 2 (about 18 hours up, the load included): $40.36 before tax, $2.22 an hour (INSTALL-AWS.md §0.4).

**Measured again 2026-12-04** (part 3, the same documents on a platform installed afresh, PERFORMANCE.md §14.1; its cost read 2026-12-06: **$25.97 before tax for about 10.75 hours, $2.42 an hour**, against part 2's $2.22; INSTALL-AWS.md §0.4. Cost Explorer's S3 and KMS request counts for each day agree with the per-document rates, its day totals 3–28% higher for the day's other work: INSTALL-AWS.md §7 step 7): 4.2 documents a second; S3 requests about $34 a million (§6.1); silver's noncurrent versions 10.65 GB for the 33,000 (about 320 KB a document, part 2's 441), nearly all Iceberg metadata files, which (hk)'s hour of snapshots bounds only on a load longer than an hour. The reference platform's rate is set by its settings, not its size: split took one batch at a time a pod (KNOWN-GAPS.md §5), so the standing platform's cost a document at an initial load's pace is still to measure once that is set.

**Still to measure:**
- The audit archive's size a document and its requests under load (KNOWN-GAPS.md §5, the combined AWS session).
- Postgres and S3 per record for formats other than C-CDA ([DEPLOYMENT.md](DEPLOYMENT.md), "Formats: what has
  been tested").
- RDS backup storage beyond the free allowance.
- Real documents' compression, against the sample documents measured.
