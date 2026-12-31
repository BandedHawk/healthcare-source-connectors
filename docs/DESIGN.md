# Healthcare Source Connectors — Design

Status: **Draft for review; one spike item open (§16)** · Date: 2026-11-05 · Scope: parent project, `connector-contract`, `connector-core`, `connector-kms`, `connector-queue-reader`, `connector-runtime`, `file-connector`, `landing-connector`

Revision 2026-10-28 (b): added the `connector-queue-reader` consumer library and `connector-contract` (§3, §10.2). Replaced the Iceberg-property lease with a Postgres lease plus fencing tokens (§9.3). Folded publish marks into batch commits (§9.2). Made host disk capacity an operator responsibility (§17). Recorded the §16 spike results.

Revision 2026-10-28 (c): built the splitters (§6). Resume uses a `ResumePoint` (offset plus PHI-free context offsets) instead of a bare offset, saved in the checkpoint as `resumeAt` (§6.1, §9.1). Records are lists of literal parts and source ranges. The FHIR splitter uses a byte-level structural scanner instead of Jackson. Added X12 `GS`/`ISA` boundaries and TA1 handling.

Revision 2026-10-28 (d): built the split phase of the pipeline (§9.4). Multi-chunk records are read twice (hash, then encrypt) so memory stays at one chunk (§7.2). Commit retries check the checkpoint first so a batch is never appended twice (§9.2). The checkpoint gained `format`, `itemSize` and the `ABANDONED` state (§9.1). Fingerprints and checkpoint MACs use labelled HMACs (§5.1, §9.1). Archiving, failure handling and broker adapters are not built yet.

Revision 2026-10-28 (e): built archiving and failure handling (§4.1, §11). Added the `FAILING` state, so the decision to fail a file is durable before anything else happens. Archive tables keep file-level values on a summary row (§8.2). The digest chain, the local fallback format and the completion order are now specified (§5.1, §11.1, §11.2). Broker adapters and the Camel wiring are not built yet.

Revision 2026-10-28 (f): wired the file connector (§5, §5.2, §10.3, §14). Startup order, the Camel route, the broker adapters and the `local` key provider are built. Found and fixed a Camel default that broke oldest-first pickup (§5, §16). The configuration shape changed in a few places (§14). Cloud KMS providers, admin commands and OpenTelemetry export are not built yet.

Revision 2026-10-28 (g): added the Docker integration suite, which runs on minikube (KVM2) (§15). Running it against real services found five problems, all fixed:
- the Camel Service Bus producer can't set per-message sessions or IDs;
- both Azure clients reorder sends that are in flight together;
- `S3FileIO` needs the AWS `kms` module;
- SeaweedFS 4.x needs S3 identities;
- committed records could go unannounced when a file failed mid-publish.

See §10.3, §8.1, §11.2 and §16. MinIO images are no longer published, so S3 is tested on SeaweedFS only.

Revision 2026-10-28 (h): built table maintenance (§8.4): retention, compaction, snapshot expiry and orphan-file cleanup, scheduled between files under a writer lock. Retention now purges PHI files in the same run (a marker commit makes the delete expirable). Retention settings moved to `sdh.maintenance.retention` (§14).

Revision 2026-10-28 (i): built observability (§12): OpenTelemetry traces, metrics and audit events, exported over OTLP through PHI filters, and checked end to end against a real collector.

Revision 2026-10-28 (j): built the cloud key providers (§7.4) in a new `connector-kms` module: AWS KMS, Google Cloud KMS, Azure Key Vault and Vault Transit, for wrapping and for ES256 signing. Each is tested against an emulator or, for GCP, a fake KMS (§15.1).

Revision 2026-10-28 (k): built the container image (§14.1) and `ContainerImageIT` (now `ServiceImageIT`), which runs it locked down (read-only root filesystem, noexec `/tmp`, no capabilities, secrets as a Kubernetes-style volume). It found that the packaged app exited right after starting: Camel 4 ignores the old `camel.springboot.main-run-controller` setting, now `camel.main.run-controller`. Key files may now be group-readable (0440), as Kubernetes secret volumes with an `fsGroup` always are (§7.4).

Revision 2026-10-28 (l): built the operator commands `restore`, `decrypt-fallback` and `status` (§11.4). They are read-only, need `SDH_OPERATOR` and audit every run. Restores now always verify the digest, including partial ones. The image's JVM options moved to `/app/jvm.options`, shared with an `sdh-admin` wrapper (§14.1). Recording `replaces_file_id` on resubmission is not built yet.

Revision 2026-10-28 (m): the connector now runs against a real Iceberg REST catalog, Apache Polaris 1.8.0, in `PolarisIT` (§8.1, §15.1). Fencing, ingest, downstream read-back, archive restore, maintenance and the admin `status` command all pass unchanged. The REST catalog settings in §14 now include OAuth and an explicit `rest.auth.type`.

Revision 2026-10-29 (n): built the throughput tests (§13.1, `scripts/perf.sh`). Small records are bound by per-message public-key crypto, about 0.55 ms of CPU each with a P-256 recipient. Fixed a queueing problem that stalled splitting while the previous batch was sealed: sealing now has its own pool (§13), which made small records 25–40% faster.

Revision 2026-10-29 (o): records are now converted to JSON before they are stored (§6.4). The JSON shapes are:
- CSV: an array of fields by position, with the header dropped;
- C-CDA: Google Data Harmonization's XmlToJson style, driven by the CDA schema and checked against Google's own published outputs;
- X12 and EDIFACT: segment and element arrays, with every position kept.

FHIR, generic XML and delimited records are stored as split. A record that fails conversion is stored in its original form, marked with an error code, and announced with a new `record.failed` message; the file still completes. Also:
- added an EDIFACT splitter (§6.2);
- contract version 2.0 (§10.1);
- three new `records` columns (§8.2).

Revision 2026-11-03 (av): built step 4 of landing, SFTP and SMB intakes (§5.3.14). They use JSch and smbj directly, polled by a Camel timer, with explicit settings in place of a Camel URI (§5.3.9). SMB is SMB 3 with encryption required and NTLMv2; a share that doesn't encrypt, and a guest or anonymous login, are refused. A problem reaching the source is reported once by reason as `intake.unreachable` (`NETWORK`, `AUTH`, `PERMISSION`, `HOST_KEY`, `NOT_FOUND`, `ENCRYPTION`) and `intake.reachable` when it ends; all but `NETWORK` are retried only every `auth-retry-interval`. An item cut off part way resumes from its checkpoint, which also fixes a crash after a read failed mid-item (§5.3.4). Tested against embedded SSHD, and against OpenSSH and Samba containers behind Toxiproxy. New dependencies: JSch, smbj and Bouncy Castle (§14.2).

Revision 2026-11-04 (aw): built step 5 of landing, HTTP push (§5.3.15). `sdh.landing.source.type: http` starts a web server, and only then; the other intakes still run without one. Decided 2026-11-04: the endpoint is a Spring MVC controller on Spring Boot's Tomcat with Spring Security, not Camel's `platform-http`, because `platform-http` reads the whole request body before the route runs, into memory or a plaintext temporary file. A push is authenticated by OAuth2 (a JWT checked against the issuer's keys, audience and scope) or mTLS (a client certificate from a trusted CA, with a listed subject), streamed straight into landing, and answered `202` with a receipt that carries the SHA-256 of the body. An `Idempotency-Key` is scoped to its sender. A push waits up to `max-wait` for the one before it, then gets `503` with `Retry-After`. The ledger gained `item_size` and `item_sha256`, and `landed_items` gained `item_sha256` (§5.3.2). New dependencies: Spring Web MVC, Spring Security with the OAuth2 resource server, Tomcat and Nimbus JOSE + JWT (§14.2).

Revision 2026-11-04 (ax): built step 6a of landing, queue intakes for Kafka, SQS, RabbitMQ and Artemis (§5.3.16), and the splitter's handling of message batches. `sdh.landing.source.type: queue` consumes `sdh.landing.broker`, and lands messages in batches, one item per batch, with a message index (each message's offset and the keyed hash of its broker ID) on the summary row (§5.3.2). A message is acknowledged only once its batch is committed. Decided 2026-11-04: Camel consumers, as for the other intakes, except Artemis, which uses the JMS client directly because both of Camel's JMS components acknowledge a message as soon as their listener returns. A message delivered again is recognised by its ID within `dedup-window` (1 hour) of the last landed batch, not 7 days as first said. The splitter splits a batch message by message; a message that can't be split, or holds a record over the limit, is stored raw as one `record.failed`, and the rest of the batch carries on. Pub/Sub, Service Bus and Event Hubs are step 6b. No new dependencies.

Revision 2026-11-04 (ay): built step 6b of landing, queue intakes for Pub/Sub, Service Bus and Event Hubs (§5.3.16), all by Camel consumers. Pub/Sub uses `ackMode=NONE`: each exchange completes at once and carries an acknowledgement that is used once the batch is landed. Service Bus holds each exchange open in peek-lock mode, with Camel renewing the lock. Event Hubs holds each exchange open, with a blob checkpoint store and start positions the node supplies (`sdh.landing.broker.eventhubs`). Changed for every broker (decided 2026-11-04): a batch that can't be landed is now tried again in place, keeping its messages, instead of being handed back. Handing it back raised each message's delivery count, so on a broker with a delivery limit (Service Bus and Artemis, 10 by default; RabbitMQ 4 quorum queues, 20) a long storage outage would have dead-lettered messages. Messages are handed back only when the route stops, as soon as Camel prepares it for shutdown. After a fatal error the consumer is held back, rather than its messages handed back repeatedly until the node exits. Service Bus messages are identified by sequence number, Event Hubs events by partition and sequence number, and Pub/Sub messages by message ID.

Revision 2026-11-04 (az): built step 7a of landing, bucket intakes for S3 (and S3-compatible stores), Azure Blob Storage and Google Cloud Storage (§5.3.17). Decided 2026-11-04: each store's SDK directly, polled by a Camel timer, as for SFTP and SMB, not Camel's `aws2-s3`, `azure-storage-blob` and `google-storage` consumers, so that a broken read resumes with a ranged read, every timeout is set, and no key is logged. Decided the same day: a bucket is found by listing its prefix every `poll-interval`; event notifications may be added later as an option. `path` and `move-to` are key prefixes. An object's version is its time and its ETag (S3, Azure) or generation (GCS), recorded as `<millis>:<tag>`, so an object written again with the same bytes is a new version, as a file would be. Reads, copies and deletes are conditional on the tag where the store allows. Bucket items are landed as kind `object`. Iceberg tables are step 7b. No new dependencies: the SDKs were already on the class path for Iceberg's file IO and the key providers.

Revision 2026-11-04 (ba): built step 7b of landing, Iceberg table intakes (§5.3.18), and a `parquet` splitter (§6.2). `sdh.landing.source.type: iceberg` follows a table through its own catalog, read-only: each Parquet data file an `append` snapshot adds is landed as one item of kind `table-file`, its bytes as they are; a `replace` (compaction) is passed over; an `overwrite` or `delete` raises `intake.table_rewrite` and nothing is landed for it. Decided 2026-11-04: the splitter's `parquet` format makes one JSON record per row (mapping `parquet-row/1`), resuming by row group and row; the landed copy stays the original file. Decided the same day: on the first start the intake lands every data file of the current snapshot, then each later append (`start: earliest`, the default), or only later appends (`start: latest`). Progress is a snapshot ID kept, MAC'd, in a property of the ledger table and committed under the lease's fence, so a restart carries on and a compaction after snapshot expiry can't land rows again. Changed in `connector-core`: a resume point is now ordered by its offset, then its context (`ResumePoint.isAfter`), so several records can share an offset; and a splitter may set a record's origin itself, which `RecordOrigins` then keeps. New error codes `PARSE_PARQUET_MALFORMED` and `PARSE_PARQUET_UNSUPPORTED_TYPE`. No new dependencies: `parquet-hadoop`, already there through Iceberg, is now declared by `connector-core`.

Revision 2026-11-04 (bb): built step 8 of landing, producer feedback (§5.3.8). Decided 2026-11-04 with the user: producers are outside organisations, each seeing only its own items; results go to a results queue per intake, sealed to the producer's own key; a resubmission is recorded as a link only, and both items are kept in full, because landed data is PHI and nothing may be lost or replaced automatically. The landing node sends `item.received` when an item lands; the splitter sends `item.result` when it finishes one, completed or failed, with each problem's error code, record, byte offset, line, column and, for a message batch, the message and its broker ID, in parts. Both are sent before the step that follows is committed, so a crash means a resend with the same message ID, never a loss. Contract 2.3 (§10.1). An HTTP intake with results must admit one sender (`oauth2.subject`, or one `mtls.subjects` entry). Push takes `X-Correlation-Id` and `Replaces` headers; directory, SFTP, SMB and bucket intakes take a `<name>.sdh-replaces` marker. Queue and table intakes can't name an item they replace yet.

Revision 2026-11-04 (bc): built the landing metrics (§5.3.7). Decided 2026-11-04 with the user: the first metrics are renamed to the planned names (`sdh.items.landed` is now `sdh.landing.items`; `sdh.landing.source_reachable` is now `sdh.intake.up`; `sdh.landing.items_waiting` is now `sdh.landing.backlog`), and the rest are added: bytes, duplicates, ledger size, batch size, listing time and size, oldest wait, push requests and lock wait, and the intake health gauges of §5.3.4 for listing intakes and Artemis. `IntakeHealth` now holds an intake's reachability for both; the Artemis route reports again when the reason changes, as §5.3.4 says. Directory polls are timed by a Camel poll strategy, which also replaces Camel's log of a failed poll. Left for a spike: how each Camel broker's consumer reports giving up, or losing and regaining its broker, so the health gauges can cover them.

Revision 2026-11-04 (bd): built broker health for the Camel queue intakes (§5.3.16). A spike cut each broker off through Toxiproxy: all six consumers came back on their own, but only SQS told Camel, and Pub/Sub's consumer gave up for good on a deleted subscription while its route still said it had started. Decided 2026-11-04 with the user, broker by broker: SQS by a poll strategy; RabbitMQ by a connection listener and a passive queue check; Kafka, Pub/Sub, Service Bus and Event Hubs by a check through the broker's own client every `sdh.landing.broker.check-interval` (30 s), a fallback for want of a Camel hook. A Pub/Sub consumer that gave up is restarted once its subscription is found again. The intake health gauges now cover every queue intake. `IntakeHealth.problem()` gives the current reason. Pub/Sub's check needs `pubsub.subscriptions.get`.

Revision 2026-11-04 (be): queue and table intakes can name what they replace (§5.3.8). Decided 2026-11-04 with the user: a queue message names the earlier message it replaces, item and message, in an `sdh_replaces` header (`<itemId>/<messageId>`), kept per message, encrypted, in `landed_items.message_replaces_enc` (§5.3.2), and reported per message in `item.received` and in each problem of `item.result`; a table append names the item its files replace in its snapshot property `sdh.replaces`. As for markers, a link that is malformed or names an item the intake never landed is ignored with `item.replaces_ignored`, and the data is landed without it. SQS consumers now ask for the `sdh_replaces` attribute. Contract 2.4 (§10.1). A status endpoint for producers stays unbuilt, until a producer needs one.

Revision 2026-11-04 (bf): items given up are cleaned up, and remote sources are claimed. Decided 2026-11-04 with the user: the chunks of an item given up part way are kept for a grace period, `sdh.maintenance.retention.given-up` (7 days, at least 1), then removed by maintenance and audited as `item.purged` (§5.3.13). Each give-up is recorded, MAC'd, in the commit that clears its checkpoint, so none is missed, and a landed item is never removed. `TableMaintenance` takes a purge step of the caller's, run before expiry so the removed files leave storage in the same run, and shares its row copying with compaction. Decided the same day: every read-write source is now claimed (§9.5), SFTP and SMB through their connections (§5.3.14) and buckets by a conditional write (§5.3.17), checked once per listing. `InboundDirectoryClaim` keeps its claim through a `ClaimFile`.

Revision 2026-11-04 (bg): documentation only. The order of work (§5.3.10) marks step 3b built and drops the claims and replaces links now built from what is left for later. `item.resumed` is marked built (§5.3.4), and the audit events of §5.3.7 are split into built and planned: `item.discovered` and `item.skipped` are not built either. The status line names every module and the one open spike item.

Revision 2026-11-04 (bh): the ledger's memory, measured, and kept within a share of the heap (§5.3.2). Measured with 1 to 50 million random entries: the index took 48 to 96 bytes an item, not the 36 planned, because the digest set used 16-byte slots too and a set doubles when two-thirds full; 10 million items took 528 MiB and needed a 768 MiB heap to load, more than the README's 512 MiB. Decided 2026-11-04 with the user: the digest prefixes move to a set of plain longs (`LongSet`), so an item takes 36 to 72 bytes (10 million: 384 MiB); the sets are sized from the table's metadata before loading, so loading never grows them; the index may take half the heap, and startup fails with `LEDGER_TOO_LARGE` if it would take more; and `ledger.memory_low` warns when the next doubling would pass that half. The keys stay 128 bits. Still to check: the splitter's inbox (§5.3.10).

Revision 2026-11-05 (bi): documentation only. Decided 2026-11-05 with the user: a pipeline (an intake, its landing node and its splitter) carries one type of content, and types are never mixed in the same landing storage or the same split storage (§5.3). This settles the question of several formats in one intake, which is no longer listed as still to check (§5.3.10); mixing them is out of scope (§17).

Revision 2026-11-05 (bj): performance measured for each part of the consolidated pipeline, in shared columns (§13.1). Decided 2026-11-05 with the user: the real landing node and the real splitter, each in process; per stage plus end to end; bulk files plus many small documents; a shared summary; end to end by replaying the landing run's timeline in the splitter; and the existing benchmark kept as the split micro-benchmark (`core`). New `LandingPerf` and `SplitterPerf`, shared support in `connector-core`'s test JAR, one output directory (`target/perf/`) with `pipeline-summary.md`, and six NetBeans actions. First results: bulk files split as fast in the app as in the micro-benchmark; small documents split at about 1 a second, against 10 landed, which is the next thing to look at.

Revision 2026-11-05 (bk): the demonstration shows the whole current pipeline, landing and splitting (§15.3). Decided 2026-11-05 with the user: the landing node and the splitter as two processes, run from their JARs; the telemetry kept as files plus a report; two pipelines, a watched directory and HTTP push with mTLS; and, for landing, duplicate content, refused pushes and a resubmission link. The apps export OTLP to a receiver in the demo, which follows each item by its audit events and writes `telemetry/report.md`. Locally, Artemis replaces the SEDA stand-in. The NetBeans actions now build both apps.

Revision 2026-11-05 (bl): the deployment shape and its rationale are written up in [DEPLOYMENT.md](DEPLOYMENT.md): separate images and deployments for the landing node and the splitter, with the queue between them on the customer's broker; the other shapes considered, and why not. Decided 2026-11-05 with the user, after testing what could strand an item: the splitter now reconciles its inbox with `landed_items` (§5.3.12), at startup and every 15 minutes, adding an item landed more than 10 minutes ago whose `item.landed` never arrived (`inbox.recovered`), because the landing node's resend at startup covers only its own crash, not a broker that lost a message. An `item.landed` of a contract major version the splitter can't read is no longer dropped but left unacknowledged until the splitter is upgraded (`inbox.unreadable_version`, §10.2), so the splitter is upgraded first. New `sdh.landing.reconcile` settings; new tests `ContractVersionTest`, two in `FileConnectorApplicationTest` and one in `IntakeServiceTest`; `MessageSealer.seal(Map)` for tests of other versions.

Revision 2026-11-05 (bn): demo sandbox (§15.4, docs/SANDBOX.md). `scripts/sandbox.sh` runs a three-node minikube cluster laid out as a customer would run the pipeline: a 3-broker Kafka, SeaweedFS with a bucket per medallion layer (bronze landed, silver records, gold reserved for the FHIR stage) and an S3 key per stage, Postgres, Vault Transit for every KEK and signing key, network policies (Calico), and OpenTelemetry to Grafana. Both stages are deployed from their READMEs' Deployments, by image digest from the cluster's registry, with the landing node's active and standby on different nodes. The FHIR stage's namespace, quota, topics, bucket, keys and credentials are made ready. The project's minikube profiles now live under `SDH_SANDBOX` (`scripts/minikube-home.sh`); `sdh-it` is 8 CPUs and 8 GB. The landing README now says a push intake's Deployment needs `Recreate`: a standby is never ready, so a rolling update stalls (found in the sandbox).

Revision 2026-11-05 (bm): third-party attribution made complete, and the images built from Maven (§14.1–§14.3). Every license, notice and copyright file a bundled jar ships is now in `THIRD-PARTY.txt`, Apache-2.0 components included, so the licenses and copyright lines of code that components bundle (jBCrypt in JSch, the SCRAM libraries in the PostgreSQL driver, BoringSSL in `grpc-netty-shaded`) are no longer left out. JSch's licenses are marked as all applying, not as a choice. Spring Boot's jar mode tools, which repackaging adds, are attributed. Distribution builds fail on a license text that couldn't be fetched. New `ThirdPartyAttributionIT` checks both jars against what they bundle, in `-Pit`, `-Pdist` and `-Pimages`. New `images` profile and NetBeans action build all four images into the VM; the tarball action builds both applications' tarballs.

Revision 2026-11-05 (bo): steps 1–3 of the parallel-stages refactor ([STAGES.md](STAGES.md) §11). Step 1: "section" became "record", and "file" became "item" where it means an item, throughout; contract 3.0. Step 2: receiving from and sending to every broker moved into a new library, `connector-broker` (§3), which the landing node's queue intake now uses (§5.3.16); the broker watch's log events are now `broker.*`. Step 3: a new library, `connector-stage`, the worker every pipeline stage will run on: a stage's processor does its own work, and the worker claims each record in a Postgres registry, commits each batch once, keeps each stored record's sealed message until it is sent, counts records per item and sends the item-complete message, recognises duplicates and reports conflicts to the stage's dead-letter queue as the new `record.conflict` message (§10.1). New error codes `RECORD_CONFLICT` and `STAGE_BATCH_FAILED`. Fixed in `connector-broker`: a Kafka or Artemis batch being retried now gives up as soon as Camel prepares its route to stop, as the other brokers' did, instead of holding the route until its shutdown timed out (§5.3.16); found by the stage's integration test. Tested by `StageRegistryTest`, `StageWorkerTest`, `StagePropertiesTest` and `StageWorkerIT` (every broker).

Revision 2026-11-06 (bp): producer results are not guaranteed (§5.3.8). Decided 2026-11-06 with the user: problems in a producer's data are found by our operators, from what the pipeline records, and resolved with the producer by steps both organisations agree; `item.received` and `item.result` help, but a producer must not rely on them being complete. A result can name no message for a failed record that reached its stage by reconciling (audited `convert.placement_unknown`), isn't sent again on a replay unless an operator asks, and an item lost between stages has none until it is recovered ([STAGES.md](STAGES.md) §13). An operator's problem report, which works out placement from landing, is planned.

Revision 2026-11-06 (bq): step 4d of the parallel-stages refactor ([STAGES.md](STAGES.md) §11). `file.started` and `file.completed` are removed from the contract (still 3.0); the stages' `item.split` and `item.converted` replace them (§10.1). The operator commands moved to `connector-stage`, so every stage has them (§11.4): the split stage's `restore --item-id` and `status`, the convert stage's `status`; `decrypt-fallback` and the local fallback format are removed (§11.3). The convert stage ships like the others, as a distribution kit and tarball (`convert-stage-<v>`) and images `sdh/convert-stage` and `sdh/convert-stage-service`; the split stage's images are renamed `sdh/split-stage` and `sdh/split-stage-service` (§14.1, §14.3). The integration tests run the stages: the storage tests on the split stage alone, `FullStackIT` and the image tests on both. Running them found that retention on a stage's tables didn't purge at once: the marker commit added no snapshot under the stages' committer, so the deleted files stayed until the delete expired. The marker is now an empty append of its own (§8.4). The demo and the sandbox run both stages, the convert stage as a third app per pipeline (§15.3, §15.4); the demo found that the convert stage didn't start with no format options set. Sections that describe the single splitter before the stages are marked as such.

Revision 2026-11-07 (br): recovering from lost or purged queue messages, after the sandbox run of step 4d ([STAGES.md](STAGES.md) §8, §13.2). Decided 2026-11-07 with the user. The split stage's reconciler also takes on an item left part way whose message was then lost: one in progress whose checkpoint hasn't been written for longer than the grace, whenever it was landed (`ItemCheckpoints.stalled`; `split.recovered`, reason `CHECKPOINT_STALLED`). Before, such an item had a checkpoint, so the reconciler passed it by, and nothing ever finished it. A message of an earlier contract major version is now rejected (`MessageRejectedException.Reason.EARLIER_VERSION`; `split.rejected` or `stage.message_rejected`) rather than held: no upgrade will read it, so holding it blocked its partition for good. The sandbox found this, when the previous build's landing node re-announced an item before its upgrade. A later major version is still held. The landing node has operator commands (§11.4), on the stages' CLI, with `replay --item-id`, the first replay of §13.2: it sends a landed item's `item.landed` again under a broker ID of its own. For it, the landing node keeps each batch's time to the microsecond, as the table does, so a message rebuilt from the summary row is the one first sent. Tested by `ItemCheckpointsTest`, `FileConnectorApplicationTest`, `ContractVersionTest`, `StageWorkerTest` and `ReplayCommandTest`.

Revision 2026-11-07 (bs): the convert stage's reconciler keeps a watermark ([STAGES.md](STAGES.md) §9, §13.4). Decided 2026-11-07 with the user. Each run looked back only `sdh.reconcile.lookback` (2 days), so a `record.split` lost during an outage longer than that (an SQS queue keeps messages 4 days by default, or a queue purged meanwhile) was never found. The registry now keeps how far the reconciler has checked, `stage_reconcile.checked_to` (created with the registry's tables, only ever moved forward). A run looks from the earlier of it and the lookback, a day at a time, holding one day's record IDs, and saves its progress after each day; a catch-up is audited `convert.reconcile_catching_up` and `convert.reconcile_caught_up`. With no row yet, a stage starts at the lookback, as before. A full scan of `split_records` at startup was rejected: it holds every record ID kept. `status` shows the watermark. Known, documented for operators and left open (resolved by revision (bt)): after an outage longer than the grace, the reconciler can't tell a queued `record.split` from a lost one, so it converts the backlog's records too, serially on the duties pod; nothing is converted twice, but the backlog drains more slowly, and a failed record it reaches first loses its placement (`convert.placement_unknown`) (STAGES.md §12, §13.4). Tested by `StageRegistryTest`, `StageAdminTest` and `ConvertStageTest`.

Revision 2026-11-07 (bt): the convert stage's reconciler waits for a backlog to drain ([STAGES.md](STAGES.md) §9, §13.4). Decided 2026-11-07 with the user; resolves what revision (bs) left open. A record that looked lost might only be queued behind a backlog, after an outage or whenever the queue fell more than the grace behind under load, and the reconciler converted those itself, serially on the duties pod, slowing the backlog and losing a failed record's placement. Now every pod notes when a record older than the grace comes off its queue (`BacklogWatch`, from the commit time of the `split_records` snapshot the message names), in the registry's `stage_backlog`, at most once a minute, by the database's clock. While that is within `sdh.reconcile.backlog-quiet` (15 minutes), a run rebuilds nothing and leaves the watermark (`convert.reconcile_deferred`, reason `BACKLOG`). A pod newly holding the duties also waits one quiet time at startup, before the pods have received anything (reason `STARTING`). After `sdh.reconcile.max-deferral` (6 hours) of waiting it goes ahead anyway (`convert.reconcile_deferral_capped`), so a queue always behind can't hide a real loss. A drained-queue signal from the brokers was rejected: none is common to the seven. Tested by `StageRegistryTest`, `ConvertStageTest` and `ConvertPropertiesTest`.

Revision 2026-11-07 (bu): step 5 of the parallel-stages refactor, KEDA in the sandbox ([STAGES.md](STAGES.md) §10, [SANDBOX.md](SANDBOX.md)). Decided 2026-11-07 with the user: the split and convert stages always keep at least one pod (`minReplicaCount: 1`), since the duties pod reconciles and a lost message adds no backlog to wake a stage scaled to zero; and the landing node is never scaled, with only its lease holder in service, since landing in parallel could land one file twice. `scripts/sandbox.sh up` installs KEDA 2.21.0 from its release manifest, checked against a pinned SHA-256; each pipeline has a `ScaledObject` per stage on its Kafka consumer lag (1 to 2 split pods, 1 to 3 convert pods), the stages' input topics six partitions, and the Deployments no `replicas`, so a deploy doesn't undo KEDA. `scripts/sandbox.sh scale-demo` pushes copies of the samples and reports the pods each stage ran and the items each finished. The stages' READMEs gain "Autoscaling", the landing node's README the reason not to, DEPLOYMENT.md "Scaling". The sandbox found a bug in revision (bt): on a stage where no backlog had ever been seen, the convert reconciler's wait at startup never ended, so it never reconciled. The wait was recorded by updating the stage's `stage_backlog` row, which only noting a backlog made. It is now an upsert, and `seen_at` may be null (a table made by (bt) has its `NOT NULL` dropped). Tested by `StageRegistryTest.keepsAWaitWithNoBacklogEverSeen` and `ConvertStageTest.endsTheWaitAtStartupWithNoBacklogEverSeen`. Running the demo also found that the sandbox's control-plane node runs out of memory under load, and that an outage then can fail a valid item as `RESUME_NO_PROGRESS` (SANDBOX.md "Checked", STAGES.md §12); both open.

Revision 2026-11-07 (bv): an outage no longer fails a valid item as `RESUME_NO_PROGRESS` (§9.2, [STAGES.md](STAGES.md) §12). Decided 2026-11-07 with the user, for what revision (bu) found: an attempt whose error says a service was down takes its restart back, while crashes and other errors count as before. The errors are recognised by `Outage`, an allow-list. `KeyServiceUnavailableException` is new in `connector-contract`: Vault reports itself unreachable or not serving (429, 502 to 504; sealed is 503) with it, and the cloud KMS providers do the same for their clients' equivalents, where before Vault sealed was a plain `IllegalStateException`. `ItemCheckpoints.replace` writes a splitting item's checkpoint and leaves a pending batch for resume. Tested by `IngestPipelineTest` (`anOutageDoesntCountTowardsFailingAnItem`, `anOutageMidCommitLeavesTheBatchForResume`, `otherErrorsStillCount`), `OutageTest`, `KafkaOutageTest`, `KmsSupportTest` and `VaultTransitKeyProviderTest`. An item already failed this way still needs an operator (STAGES.md §12).

Revision 2026-11-07 (bw): the sandbox's memory is sized so that neither the workstation nor a node can be starved ([SANDBOX.md](SANDBOX.md) "Memory"), after its control-plane node ran out of memory in revision (bu)'s demo. Decided 2026-11-07 with the user: the sandbox's landing node runs as one pod with no standby (Kubernetes starts another if it dies), and KEDA gives each stage at most two pods. Measured: minikube offered pods each node's whole memory, though a node's own use is about 1.5 GiB, and turned eviction off; every shared service's volume is on the control-plane node, where pods had asked for 95% of it and their limits came to 158%. Built: `scripts/sandbox.sh up` gives the VMs their memory while stopped (7.5 GiB for the control-plane node, 6.75 GiB for each other), sets each kubelet's `systemReserved` (2,304 and 1,664 MiB) and an eviction threshold (256 MiB), taints the control-plane node for the shared services (which tolerate it) and KEDA, and pushes the registry's images again after a restart. Every pod's request equals its limit; Vault has 384 MiB (it exceeded 256), the split stage 1.5 GiB in the sandbox, KEDA's pods 128 MiB. Each stage's two pods run on different nodes, so a node always has room for one of each. Every script that starts a VM checks first that the VMs together leave the host 9 GiB (`SDH_HOST_RESERVE`, `minikube-home.sh`); the cluster and `sdh-it` therefore no longer run at once, and `images` stops the cluster while it builds. The landing node's README keeps its active node and standby.

Revision 2026-11-07 (bx): a stage worker that stops releases the claims it holds on records it didn't store, once its threads have stopped, rather than leaving them to expire after `sdh.stage.claim.ttl` (60 s); another pod takes them over at once, still counted as one more attempt ([STAGES.md](STAGES.md) §10, "Scaling down, as found"). A worker whose threads don't stop within the claim's time to live, or that can't reach Postgres, leaves them to expire, as before.

Revision 2026-11-07 (by): a Kafka batch the receiver gives up (as it stops, or FATAL) is no longer passed by. Found on the sandbox: Camel's Kafka consumer only logs a poll that fails and polls on from past it, so the next poll's commit moved its partition past records never handled, and two items of 300 were never converted; Camel also commits only the partition of a poll's last record. The receiver now commits each partition of a handled poll, and seeks each partition of a poll not handled back to its start before giving up ([STAGES.md](STAGES.md) §10). The convert reconciler, which hadn't repaired them, now rebuilds a record whose claim expired with nothing stored, and completes an item stored in full with its total (`convert.item_completion_recovered`).

Revision 2026-11-07 (bz): a Kafka consumer no longer leaves its group while a batch is retried or a long item split ([STAGES.md](STAGES.md) §10). Decided 2026-11-07 with the user. Camel handles a poll on its polling thread, so a batch retried in place stopped the consumer polling; past `max.poll.interval.ms` (5 minutes) it left its group, its partitions moved, and its commit failed, so records were handled again. Kafka keeps no delivery count, the reason for retrying in place on the other brokers, so on Kafka a batch to be tried again now waits its pause (at most 1 minute), its poll's handled records are committed and the rest sought back, and the route returns for the next poll to bring them again. The stages' longest pause is 1 minute, not 5. The split stage, which holds a message while its item is split, sets `maxPollIntervalMs` to 30 minutes unless its URI does; an item taking longer is moved to another pod, which waits for its lease, and is announced again. The sandbox's stages use Kafka 4's group protocol (`groupProtocol=consumer`, KIP-848), under which a rebalance doesn't wait for a busy pod; it isn't the default, since a broker before 4.0 refuses it. New `ReceiveSettings.withKafkaDefault`. Tested by `KafkaRewindIT` (both protocols) and `ReceiveSettingsTest`, and on the sandbox with Vault sealed for 8 minutes.

Revision 2026-11-07 (ca): the landing node rides out a key service outage, and every node waits for a KMS that is down at startup. Decided 2026-11-07 with the user, after the sandbox's 8-minute Vault seal of (bz), in which the landing node restarted 7 times and took pushes again only about 3 minutes after the unseal. Two causes. Running: signing a message through a KMS that is down fails as `KmsJwsSigner`'s `JOSEException`, which `MessageSealer` turns into an `IllegalStateException`, and the landing node took every `IllegalStateException` as a broken invariant and exited. Now one an outage caused (`Outage`, checked down the chain of causes, as the stages do since (bv)) isn't fatal: a push is answered unavailable, or lands with its message sent before the next push (`push.finish_deferred`), and a queue or directory intake retries with its backoff. A lost lease, an unknown commit outcome, a tampered checkpoint and a claimed directory still stop it, whatever caused them. Starting: `KeyMaterial`'s probes of the KEKs and the signing key failed startup, so a node started while the KMS was down exited, into Kubernetes' growing restart delays. Now an outage is waited for, trying again 1 s, 2 s, … up to every 30 s, for as long as it takes (`crypto.kms_waiting`, then `crypto.kms_ready`); the node isn't ready meanwhile. Any other failure, a missing key or permission, still refuses startup at once. Every node loads its keys this way: the landing node, the split stage and the convert stage. Tested by `PushServiceTest.staysUpWhileTheKeyServiceIsDown`, `IntakeServiceTest.anOutageIsntFatal` and `KeyMaterialTest.waitsForAKmsThatIsDownButNotOneThatRefuses`.

Revision 2026-11-07 (cb): an item the pipeline failed for a reason that wasn't the item's can be landed again, as a new item that replaces it ([STAGES.md](STAGES.md) §13.5). Decided 2026-11-07 with the user: a new linked item, as a producer's resubmission is, rather than splitting the failed item again in place, which would have the convert stage take a second total for an item it had completed and complete it twice. The landing node's `resubmit --item-id` (§11.4) leaves a request in the lease database (`sdh_landing_resubmit`), since admin commands take no lease and the running node holds it; the node holding the intake's lease carries out open requests every 10 seconds (`ResubmitPoller`), under the intake's writer lock and after its own recovery, landing the item's bytes from `landed_items` with its kind, original name, message index and producer's references, and `replaces_item_id` set, then recording and announcing it as the intake does its own items (`LandingIntake.resubmit`, for listing, push and queue intakes). The new item's ID is noted on the request before landing, so a request tried again finds the item it landed instead of landing a second; an item already landed again is refused unless `--again`. A store or service that is down leaves the request open, to be tried again. Tested by `PushServiceTest` and `ResubmitCommandTest`. Found trying it on the sandbox, and fixed: no operator command could start on an HTTP push node, `replay` included, since `WebServerSwitch` set a web server for the node's intake type over the command's none; an application already set to none now keeps it (`WebServerSwitchTest`).

Revision 2026-11-07 (cc): the split and convert stages' replays, the rest of [STAGES.md](STAGES.md) §13.2, and `QueueReader` dropping repeats. `replay --item-id` on the split stage sends every `record.split` of an item it has finished (`COMPLETED` or `FAILED`), rebuilt from `split_records` and placed in its landed message as when first sent, then its `item.split`, rebuilt from its checkpoint (`SplitMessages`, which the stage's own resend and re-announce now use too). On the convert stage it sends every `record.stored` and `record.failed` of an item it has completed, rebuilt from `records`, then its `item.converted`, at the time the registry says it completed; with `--with-result`, the producer's `item.result` too (§11.4). Both send under broker IDs of their own and wait for the broker (`Replayer`), and refuse an item not finished. `QueueReader.decodeNew` drops a message whose contract `messageId` it has decoded recently, by default the last 100,000 (`repeatMemory`), so a record sent again after a crash or by a replay is returned once (§10.2). Tested by `AdminCommandsTest`, `ConvertStageTest`, `ReplayerTest` and `QueueReaderTest`.

Revision 2026-11-08 (cd): a version at every stage after landing, kept with the data ([STAGES.md](STAGES.md) §14, §15.7 step 1). Decided 2026-11-08 with the user, with the failure handling still to build (§15). The split stage states a version as the convert stage does: its build, the splitter's format and own version (`RecordSplitter.version`), and a digest of the split settings. Every row of `split_records` and `records` names the version of the stage that wrote it (`stage_version`), and a `records` row the split version of its input (`input_version`); the record messages carry `version`, and `item.split` and `item.converted` the versions an item's records were made under (contract 3.0, optional fields). A record delivered again is a duplicate whatever its version: it is no longer processed again to compare (which could stop the worker without end, §13.1), and a version that differs is audited `record.version_differs`. An item part way through splitting, begun under another version, is held (`HELD`, `split.version_held`) rather than resumed, since a changed splitter may cut differently. Tested by `ContractRoundTripTest`, `CheckpointCodecTest`, `IngestPipelineTest`, `StageWorkerTest`, `StageRegistryTest` and `ConvertStageTest`.

Revision 2026-11-08 (ce): the fail store and item progress ([STAGES.md](STAGES.md) §15.3, §15.6, §15.6a, §15.7 step 2). A stage's failures are no longer sent downstream: a piece the splitter couldn't parse stays in `split_records`, a record that failed conversion in `records`, each recorded once in the stage's fail store (`stage_failure`, Postgres, state `FAILED`; audited `failure.failed`; gauges `sdh.stage.failures_open` and `sdh.stage.failures_oldest_age`), in place of `record.split` with an error and `record.failed`. An item is complete at a stage only when none of its failures is open: until then the stage sends `item.progress` (contract 3.0, new; its ID carries its counts), and a stage after takes its total as one that may grow, completing only on the item-complete message. The producer's result, still sent by the convert stage, is `incomplete` while a failure is open, and lists the problems of both stages, read from their tables. Reprocessing to compare and `record.conflict` are removed. Tested by `ContractRoundTripTest`, `ItemProcessorTest`, `StageWorkerTest`, `StageRegistryTest`, `ConvertStageTest`, `ConvertProcessorTest`, `ResultReporterTest`, `FileConnectorApplicationTest` and `AdminCommandsTest`.

Revision 2026-11-08 (cf): operators decline and reopen failures ([STAGES.md](STAGES.md) §15.6b, §15.7 step 3). Every stage with a fail store has `failures` (list, one item's history), `decline` and `reopen`; the reason is read from standard input, encrypted per event with a data key wrapped by the stage's records KEK, and kept in `stage_failure_event`, one row per change. Only these two commands open a database connection that may write. After a change the split stage sends the item's end again (`item.split` once none is open); the stage library's workers revisit items whose failures changed each renewal interval, completing them. Tested by `FailureCommandsTest`, `StageWorkerTest` and `AdminCommandsTest`.

Revision 2026-11-08 (cg): operators correct and export failures ([STAGES.md](STAGES.md) §15.4, §15.6c, §15.7 step 3). Decided with the user: the stage's workers apply corrections, the corrected content is kept in Postgres (`stage_correction`, encrypted per correction under the records KEK), and `export` encrypts the failed record to the operator's own public key (JWE). `correct` moves the failure to `CORRECTION_PENDING`; a worker processes the correction as the record would have been, stores a new row of `records` with `correction_of`, sends it on, and moves the failure to `CORRECTED` (with `resolved_by`) or `FAILED_CORRECTION`, then completes the item. `records` gains the optional column `correction_of`. At the convert stage (the stage library) only; the split stage's corrections come next. Tested by `StageWorkerTest`, `FailureCommandsTest` and `ConvertStageTest`.

Revision 2026-11-09 (ch): operators export and correct the split stage's failures ([STAGES.md](STAGES.md) §15.6d), asked for by the user. A piece the splitter couldn't parse is corrected alone: its correction must split into exactly one passing record, stored in `split_records` at the piece's number and place with `correction_of` naming the failed row. An item that couldn't be split to its end is corrected whole: the records already stored must come out of it unchanged (`CORRECTION_CHANGES_PASSED` otherwise), and those after them are stored with `correction_of` the item's ID. Every pod applies pending corrections each renewal interval under the item's lease (`SplitCorrections`): commit, send, note the outcome in the fail store, send the item's end again (`notified_at`); a correction committed but not noted is sent and noted from its rows, not stored twice. `item.split` counts a corrected piece as passed and names no failure once the whole item is corrected. The convert stage's result, reconciler and the split replay take the corrected records in. `file-connector` now depends on `connector-queue-reader` (for `export`). Tested by `ItemProcessorTest`, `AdminCommandsTest` and `ConvertStageTest`.

Revision 2026-11-09 (ci): operators retry failures and release held split items, and an item completes again after a failure is reopened ([STAGES.md](STAGES.md) §15.6e, §15.6f), finishing §15.7 step 3 but for `reprocess`. Decided with the user: a retry is a correction without an edit (`stage_correction.kind` `RETRY`), and one that fails leaves its failure `FAILED`, not `FAILED_CORRECTION`; `release --resume|--close` resumes a held item under the running version or closes it (`CLOSED`) for landing again, applied by the split stage's pods under the item's lease (`split_release`); `reprocess` is designed first, for review (§15.8, not built). Completions are numbered (`split_item.completion`, `stage_item.completion`, `upstream_completion`): `item.split`, `item.converted`, `item.progress` and `item.result` carry `completion`, a later completion's ID gains `~c<n>`, and a stage after reopens its item on an upstream `item.progress` at or above the completion it took and ignores older ones. `record.split` and `record.stored` carry `resolves` for a corrected or retried record. Contract 3.0 gains the optional fields `completion` and `resolves`. Tested by `StageWorkerTest`, `StageRegistryTest`, `FailureCommandsTest`, `ItemProcessorTest`, `IngestPipelineTest`, `AdminCommandsTest`, `ContractRoundTripTest` and `ConvertStageTest`.

Revision 2026-11-09 (cj): rows from before (ci) are given completion numbers at each start ([STAGES.md](STAGES.md) §15.6f), found on the sandbox, asked for by the user. They carried completion 0, so reopening such an item would have reused message IDs already sent, which the stages after drop as repeats. The stage library numbers 1 an item completed with no number, and a complete total taken with no number (`stage.completions_numbered`, `stage.totals_numbered`); the split stage numbers 1, and marks complete, an ended item none of whose failures is open (`split.completions_numbered`). This build numbers what it writes, so only earlier rows match, and each changes nothing once done. `StageRegistry.item` now gives the item's completion. Tested by `StageRegistryTest` and `ItemProcessorTest`.

Revision 2026-11-09 (ck), decided and built: items that give no records ([STAGES.md](STAGES.md) §16), raised by the user. Today a split with no records completes the item unseen, and the splitters disagree on blank input (§6.2). Decided with the user: an empty or blank item fails as a whole and an operator decides (`SPLIT_EMPTY`); blank input is empty in every text format (CSV skips blank lines); content the splitter can't cut is taken as one document, the whole item one record, for the stages after to judge, unless the splitter can tell from its start that it isn't its format (`PARSE_*`, as now). Each stage after judges only its own part, in every format: the converter whether a record converts to well-formed JSON, the transformer whether that JSON is what the format must be (a C-CDA document, an X12 transaction, a CSV feed's columns). A container the splitter read and found empty (a CSV header alone, an X12 or EDIFACT envelope with nothing inside, FHIR `[]`, a Parquet file with no rows, separators alone) fails `SPLIT_NO_RECORDS`; each message of a batch is held to the same rules, so an empty message fails alone. A single document stays one record. Built as `WholeItemSession` around every split session, `SplitSession.emptyContainer()`, and splitter version 2 for `csv`, `x12`, `edifact`, `fhir`, `parquet` and `delimited`.

Revision 2026-11-09 (cl), decided, not built: reprocess, generations and revisions ([STAGES.md](STAGES.md) §15.8), worked out with the user. An operator may reprocess an object from any stage, for a changed stage or a lost message; `replay` is the same operation and goes. Only the split stage fans out, so a reprocess there makes the item's next generation, a new set of records never lined up with the old; a reprocess, retry or correction of one record makes its next revision. The latest is current as soon as it is made, even if it fails later; everything earlier is superseded, kept and readable, and can't be acted on. Each stage judges by what has reached it, and marks what arrives after something newer superseded on arrival. A retry is a reprocess; a correction is a revision marked `corrected`. Interrupted splits end `INTERRUPTED` and are audited. Outputs carry the generation, the line (a revision per stage), the cause and the run; what to do with them after the transformer is decided there. Producers take no part: no operator action (reprocess, retry, correction, decline, reopen) sends them a result. A reprocess is queued like any input, with no pacing. Fail store states become `FAILED`, `REVISION_PENDING`, `DECLINED`, `SUPERSEDED`.

Revision 2026-11-09 (cm), built, not yet tried on the sandbox: step 1 of reprocess ([STAGES.md](STAGES.md) §15.8.10). Every record, failure, key and message ID now carries its lineage, the item's generation and a revision per stage (`Lineage`, in the contract), left out at its first value so earlier IDs and rows are unchanged. The records tables gain `generation` and `line`; the fail store's key takes both, with `superseded_how` and `superseded_by`. Each stage applies the currency rule (§15.8.3) as it stores: a newer generation starts the item again and supersedes older failures; a late arrival is stored but not counted, its failure superseded on arrival; a newer revision supersedes the one at its place. Totals of older generations are dropped. Outputs already superseded are flagged on their messages. The renames of the fail store's states wait for step 2.

Revision 2026-11-09 (cn), built and tried on the sandbox: step 2 of reprocess ([STAGES.md](STAGES.md) §15.8.5, §15.8.10). A correction or retry is the next revision of its place, noted when submitted, and stored through the currency rule like any object: its failure is superseded whether or not it passes, and a revision that fails is a failure of its own. The fail store's states are `FAILED`, `REVISION_PENDING`, `DECLINED` and `SUPERSEDED`; rows in the states that went are moved once at start, with events, earlier events kept as written. A correction overtaken by something newer is stored late, not refused. The producer gets a result only for an item's first report; no operator action sends it another. A correction of a split item as a whole keeps its rules until step 4 makes it a generation, the records it adds the split's next revision. After the sandbox try: `superseded_by` always names a revision, a supersession is by `pipeline`, and `failures --item-id` shows each revision's own history.

Revision 2026-11-09 (co), built: steps 3 to 5 of reprocess ([STAGES.md](STAGES.md) §15.8.10, each "as built"). Step 3 reprocesses records at the convert stage, step 4 whole items at the split stage, as generations, and step 5, decided with the user, removes `replay` from landing, the split stage and the convert stage: a reprocess at the next stage does what it did, and a landed item never split is chosen and split as generation 2. No admin CLI sends to a broker any more: after a `decline` or `reopen` at the split stage, a pod sends the item's end again, as the convert stage's workers already did (`split_item.announced_at`). Each stage's broker rights, its own input included, are in [DEPLOYMENT.md](DEPLOYMENT.md), "Broker rights".

Revision 2026-11-10 (cp), built and tried on the sandbox: exact copies ([STAGES.md](STAGES.md) §15.5a, decided with the user, replacing the §15.5 sketch). A copy of an earlier item is processed in full at every stage, in case a stage changed; landing only recognises it, naming the earliest earlier item with the same content as `sameAs` (§5.3.3), which every message about the copy carries on. Each stage flags the earlier item's open failures `resent`. §10.1 is brought up to date with every field added under contract 3.0.

Revision 2026-11-10 (cq), built: the drain check ([STAGES.md](STAGES.md) §14.4a, decided with the user, replacing §14.4). A split or convert pod starts work only once its release (every version it stamps) is let in: the current or previous release, one whose new versions are already in flight, one with no item part way under a version it wouldn't stamp, or one an operator accepted (`version --accept`, with an encrypted reason, `stage.version_forced`). Until then it is not ready: its ready port (`sdh.stage.ready-port`, 8081, a `tcpSocket` probe) opens only once let in. Work waiting on an operator never holds a change; `drain-check` lists it with the items part way. The stages' Deployments move from `Recreate` to a rolling update that adds a pod first, so the old pods finish the items while the new one waits ([DEPLOYMENT.md](DEPLOYMENT.md), "Changing a stage's version").

Revision 2026-11-10 (cr), built: step 1 of the shared record stage, the contract ([STAGES.md](STAGES.md) §17.8, decided with the user). `record.failed` is removed: no stage has sent a failed record since the fail store (revision (ce)), and its last use, reading a failed row for `failures export`, is now a `RecordLocation` (record ID, item ID, seq, length, chunk count, storage ref) that every record message gives (`location()`) and `QueueReader.openRecord`/`readRecord` take. `record.transformed` and `item.transformed` are added for the transform stage; `item.converted` carries `producerRef` and `replaces` on from `item.split`, so a later stage can send the producer's result. The record messages share `resolves`, `cause` and `withCause` (the worker sets a reprocess's cause on any of them), and the item ends an `ItemEnd` interface; `StageMessages` says, per record stage, what it takes and makes. Still 3.0: nothing released.

Revision 2026-11-10 (cs), built: step 2 of the shared record stage, the `connector-record-stage` library ([STAGES.md](STAGES.md) §17.8b, decided with the user). A record stage is now a `RecordTransform` (what it makes of a record, its versions and limits) on a shared processor, reconciler, result reporter, runtime and admin, reading the source and storing in the sink that `sdh.stage.source` and `sdh.stage.sink` name. Three contract gaps were filled: `record.stored` and `record.transformed` carry a record's queue message on (`message`, `messageRef`, `messageReplaces`), so the next stage keeps it on a failed row; item ends carry the item's `failure` on; and `item.converted` and `item.transformed` say whether a result was sent (`resultsSent`), so a second stage with results on is audited (`stage.results_twice`). Still 3.0: nothing released. The convert stage is unchanged until step 3.

Revision 2026-11-10 (ct), built: step 3 of the shared record stage ([STAGES.md](STAGES.md) §17.8c). The convert stage runs on `connector-record-stage`: what is its own is the conversion (`ConvertTransform`), its application and `sdh.convert` (`options`, `max-bytes`, `memory`). Its tables are named by `sdh.stage.source` and `sdh.stage.sink` (`split_records` and `records` by default), replacing `sdh.storage` with no aliases; `sdh.stage.autostart` replaces `sdh.convert.autostart`; its reconciler and result events are `stage.*`, with `sdh.stage`. Its versions are unchanged, so the drain check lets this build in beside the one before. The kit, the sandbox, the ITs and the demo move with it.

Revision 2026-11-10 (cu), built: step 4a of the transform stage, the changes in this repository ([STAGES.md](STAGES.md) §17.10.6, decided with the user). A `RecordTransform` can give a failure as a line and column of the record (`Result.Failed.at`), as a mapping's issue does, beside a byte; the stage moves either to the item's line and column by the record's origin. Five error codes for the transform stage: `TRANSFORM_UNSUPPORTED`, `TRANSFORM_SKIPPED`, `TRANSFORM_TOO_LARGE`, `TRANSFORM_CHECK_FAILED` and `TRANSFORM_FAILED`. A project built on this one, such as `healthcare-data-transformer`, takes the root `pom.xml` as its parent and the new `connector-build-kit` (a zip of `src/license/`, `docker/` and the image scripts), and points `sdh.license.dir` and `sdh.build-image`, the two paths the parent's licence, attribution and image steps now use, at the kit (§14.2); `build-image.sh` takes a module's folder, here or in such a project, and each application's `images` profile passes its own.

Revision 2026-11-11 (cv), built: small row groups, and sorted compaction (§8.2, §8.4; [STAGES.md](STAGES.md) §17.10.9, 4e, decided with the user). Found in the sandbox: reading one record holds the columns of each row group it reads, whole, and compaction wrote unsorted files of one 128 MiB row group, so no read could skip any; the transform stage's pods ran out of heap holding 119 MiB a read. Every writer now writes row groups of 8 MiB (`IngestTables.ROW_GROUP_BYTES`, in the write-time overrides, so older tables get it too) and new tables target 64 MiB files. Compaction aims for 64 MiB at most, writes each new file sorted by the table's sort order, and rewrites once any file with a row group over 16 MiB. The reader is unchanged: with files and row groups sorted, Iceberg's statistics let it skip what an item isn't in.

Revision 2026-11-11 (cw), built: the orphan sweep holds one manifest list at a time (§8.4; [STAGES.md](STAGES.md) §17.10.9, 4e). Found in the sandbox once its object storage stopped failing maintenance part way: the sweep read every snapshot's manifests through the table's own snapshots, which keep each list once read, so a sweep held them all; the landing node and the split stage ran out of heap on tables of about 4,300 commits. It now reads each through a copy of the snapshot (`TableMaintenance.detached`). Tested (`TableMaintenanceTest`, 13 in all: after a sweep, an older snapshot's list is read again, not kept); checked in the sandbox with maintenance every five minutes on every stage under `scale-demo`.

Revision 2026-11-11 (cx): JVM metrics are exported (§12.2, decided with the user). Boot already registers Micrometer's JVM meters; the Micrometer OTLP registry is now on, sending to `sdh.telemetry`'s endpoint, with an allow-list of names (`jvm.`, `process.`, `system.`) and of tags (memory pool, collector, collection, thread state). On whenever telemetry is, `sdh.telemetry.jvm-metrics: false` to turn off.

Revision 2026-11-12 (cy), built: a landing node with a remote intake stops between items (§5.3.5, §5.3.14). Found in the AWS proof of concept ([AWS-POC.md](AWS-POC.md), Status): one listing is one Camel exchange, so a node stopped part-way through a long listing (1,576 objects) couldn't stop its route before Kubernetes killed it. Its lease was left to run out instead of being released, and the takeover took 84 s instead of a few seconds. `RemoteIntakeRoute.stopListing()`, called on Spring's `ContextClosedEvent` before Camel stops its routes, ends the listing after the item being landed, without reporting the listing's end, as for a broken connection. The rest of the listing is landed by the next holder. A Deployment should give the pod time to finish one item and release the lease: the AWS PoC's has `terminationGracePeriodSeconds: 90`.

Revision 2026-11-13 (cz), built: the measurement harness of [PERFORMANCE.md](PERFORMANCE.md) §10, step 0, before any performance change. Decided with the user: an item's time to gold is measured from the registries, not carried in the messages (no contract change), and the baseline on today's code is 1,000 documents, larger loads once split is fast. The split stage notes each item's `landed_at`, from its summary row, in `split_landed` (`ItemCheckpoints.noteLanded`; STAGES.md, Split stage); with `split_item.ended_at` and each stage's `stage_record.stored_at` that gives landed → split → convert → transform per item. A histogram `sdh.stage.phase_duration` (stage, phase; new `Attr.PHASE`) times the steps inside the stages: in `StageWorker`, `open`, `claim`, `process`, `commit`, `seal`, `register`, `send`, `complete` and `batch`; in `RecordStageProcessor`, `read` and `transform`; in `ItemSplitter`, `lookup` (the landed table's refresh and summary lookup, §2.1 of PERFORMANCE.md) and `item`. `sdh.commit.duration` and `sdh.publish.duration` take the seconds buckets the other durations have (they had OpenTelemetry's defaults, from 0 to 10,000). On AWS, a collector and a Prometheus with its OTLP receiver (`deploy/aws/k8s/infra/telemetry.yaml`) take the stages' metrics, and `deploy/aws/k8s/pipeline/measure.sh`, run by `load-test.sh`, reports a run. Each stage pod is its own metrics instance (`OTEL_RESOURCE_ATTRIBUTES=service.instance.id=<pod>`, from the downward API), and the pipeline namespaces may reach the collector on 4318. measure.sh counts commits from the metadata version in the catalog and KMS signatures from the messages written. Tested by `ItemCheckpointsTest`; measure.sh against a local Postgres with made-up rows. First run, the baseline: PERFORMANCE.md §10.

Revision 2026-11-13 (da), built: split's item is timed step by step, to find why split slows within a pod (PERFORMANCE.md §10, baseline). `ItemProcessor` adds to `sdh.stage.phase_duration`, stage `split`: `open` (the source item opened), `split` (records written and committed to `split_records`), `failed_rows` and `correction_rows` (the two point lookups on `split_records` at the item's end), `fail_store` (failures recorded and counted), `announce` (the item announced and published) and `checkpoint` (the checkpoint committed). measure.sh adds a table of split's mean step times by quarter of the run, so a step that grows as the tables do stands out. No behaviour changes.

Revision 2026-11-13 (db), built: step 1 of [PERFORMANCE.md](PERFORMANCE.md) §11, its first part: reads by location (§3.2), after the split timing run showed split's time is three planned reads of the landed table and two of `split_records` per item (§10). `StorageRef` gains `file`, `fileSize` and `firstRow` (optional in the payload; a message without them, or rebuilt from a scan, reads by scan as before). `RecordBatchWriter` notes each record's first row and `locate`s it, so `record.split`, `record.stored` and `record.transformed` say which data file and rows hold the record. `DataFileRows` (connector-contract, beside the records schema, so both writers and the queue reader have it) reads rows by position through the table's `FileIO`: the footer, the offset index of the largest column read, and only the pages holding the rows (parquet-java's `readFilteredRowGroup` with row ranges), as Iceberg records. `RecordInputStream` reads that way when the message gives a file, checks the rows' item and seq, and scans when the file is gone or the rows aren't the record's. The landing node's final batch holds the item's last chunks and then its summary row; `item.landed` names that file and the summary row's position, and the splitter reads the summary there once (`LandedItemSource.summary`) and the chunks in that file by position (chunk i at row i - (chunkCount - summaryRow)); chunks of earlier commits, for an item larger than a commit, are found by scan. At an item's end, `failedRows` doesn't read `split_records` for an item this process split from its start with no record failed, and `correctionRows` only when the correction store holds any correction of the item (`CorrectionStore.any`, the primary key's first columns). The contract module now depends on iceberg-core, parquet-column, parquet-common, parquet-hadoop and the trimmed hadoop-common. Found on the way: the 8 MiB row-group limit (`ROW_GROUP_BYTES`) isn't enforced by Iceberg's writer here (a 15.8 MB batch came out as one row group); with reads by page it no longer bounds a read, so it is noted, not fixed. Tested by `DataFileRowsTest` (rows as a scan finds them, across row groups and every value type; a small record read in under 256 KiB of a 15 MB file), `QueueReaderTest` (by position, without a file, file gone, wrong rows) and `LandedItemSourceTest` (by message, single and multi-commit items, wrong file).

Revision 2026-11-13 (dc), built: the rest of step 1 of [PERFORMANCE.md](PERFORMANCE.md) §11 (§3.3, §3.4). **Housekeeping (§8.4):** snapshot expiry keeps 24 hours or 2,000 snapshots, whichever keeps more (was 7 days or 10); every few minutes (`sdh.maintenance.manifests`, 5m), between the hourly runs and at the end of each, a table's small data manifests (under half `commit.manifest.target-size-bytes`) are rewritten into one per partition, once there are at least 48 (`TableMaintenance.rewriteManifests`), so a lookup by day opens a few manifests, not one per commit. New tables are written with `write.object-storage.enabled`, so data files' paths start with a hash. **Not done: partitioning new tables by `bucket(16, item_id)` too.** The batch writers (`RecordBatchWriter`, `ItemLander`) write each commit's rows to one file under one partition key: with an item bucket in the spec, a batch's rows would need a file per bucket (up to 16 per commit, so 16 times the PUTs and small files), or be filed under the wrong bucket. With reads by location the hot path no longer plans, so pruning by item would only speed the fallback and the reconcilers. **Split concurrency (§3.4):** a split pod splits up to `sdh.split.concurrency` items at once (default 4), and takes batches as large (`sdh.stage.input.batch.max-messages`, now `${sdh.split.concurrency:4}`): `SplitHandler` splits a batch's items each on a virtual thread, and `ItemSplitter`'s pod-wide lock is a semaphore of that size. Each item's lease still keeps it to one split at a time, in this pod or another: a live lease is refused to its own owner too. A batch is held until each item is split, as before; one retried is only announced again. **Queue reader:** a snapshot a message names that is missing even after a refresh is remembered as expired (the last 4,096), so a backlog older than the snapshot retention costs a refresh per commit, not per message. **AWS:** the stages' input topics get 24 partitions (`STAGE_PARTITIONS` in `poc.sh`), grown at `up` if fewer. Tested: `TableMaintenanceTest.rewritesSmallManifestsByPartitionOnceThereAreEnough`, `FileConnectorApplicationTest.splitsABatchsItemsAtOnce`. Not yet measured on AWS.

Revision 2026-11-13 (dd), built: two fixes from measuring step 1 on AWS ([PERFORMANCE.md](PERFORMANCE.md) §10). **A retried split batch skips what it split.** A batch can hold two messages for one item: the reconciler announces again an item whose message it takes for lost. Split at once (revision (dc)), one took the item's lease, the other was refused it, the batch was retried and both ran again, so the batch never ended and its partition stopped. `SplitHandler` now remembers, until the batch is done, the messages it split, by broker ID (a Kafka batch left for the next poll comes again as new objects; by identity where a broker gives no ID), and splits only the rest when it comes again; the duplicate then finds its item split. Tested: `FileConnectorApplicationTest.aRetriedBatchSplitsOnlyTheItemsLeft`. **The AWS landing node's readiness:** `deploy/aws/k8s/pipeline/landing-application.yml` gave `ready` and `after` as nested keys, which the flat `sdh.landing.source` settings ignore, so the node waited the default `settle`, 2 minutes, after each start; now `ready: settled`, `settle: 0s`, `after: delete`.

Revision 2026-11-13 (de), built: step 2 of [PERFORMANCE.md](PERFORMANCE.md) §11, group commit (§3.1). **Landing:** a ready item listed from a source, of known size up to `sdh.storage.group.max-item-bytes` (8 MB), waits in memory; the items waiting are landed in one data file, under one data key, in one commit (`ItemLander.landAll`), once there are `max-items` (500), they hold `max-bytes` (64 MB), the first has waited `max-wait` (1 s), or the listing ends. Each is read whole before any of it is written, so an item whose source changed is left out (`item.changed`) and the rest go ahead. The commit leaves the checkpoint done at the last item and records every item (`sdh.landing-batch.<intake>`, `LandingBatch`: item IDs, data file, size, rows; MAC'd); a commit that lands one item alone removes it. Then one ledger commit for all of them, their `item.landed` messages sent at once and acknowledged (`Announcer.announceAll`), and the source side finished for each. A step that fails is tried again from where it stopped (the ledger rows only for items without one). Larger items, items of unknown size, pushes and message batches are landed alone, as before; an item landed alone first lands the items waiting before it, so order is kept. Recovery (§5.3.2) repairs the ledger for, and announces again, every item of the last commit, read from its data file by position without the ciphertext; a group tried again after its commit went through is not landed twice (`ItemLander.landAll` returns its items again, and lands any that joined it since). **The ledger is written after the items, as before**, not before them as PERFORMANCE.md §3.1 first proposed: recovery needs only the checkpoint. **Grouped items need time-ordered IDs:** Parquet keeps a file's UUID bounds unsigned and Iceberg compares them signed, so a file holding item IDs with the top bit both set and clear is skipped by lookups by item ID; the intakes' UUIDv7 IDs never set it, and `landAll` refuses one that does. **Split:** the items split at once on a pod append their batches to `split_records` together (`GroupAppender`): one thread commits, and the batches that arrive while it does go in its next commit, so nothing waits when idle and a commit takes every batch waiting under load (up to 500). A batch whose item's lease is lost is left out and its item told; each item's checkpoint is prepared before and saved after, and a retry checks first whether its batch was committed, as before. Convert and transform already commit a poll's records together. Tested: `ItemLanderTest` (group commit, recovery, a changed item, a group tried again, refusals, tampering), `LandingLedgerTest.repairsTheEntriesOfTheLastGroup`, `IntakeServiceTest` (a group at the end of a listing, when full or waited, a large item after a group, a crash before the messages, a group tried again after its commit, a changed item), `GroupAppenderTest`. Measured on AWS 2026-11-14 ([PERFORMANCE.md](PERFORMANCE.md) §10): landing ~10 items/s, 2 commits for 1,020 items; split is now the limit.

Revision 2026-11-14 (df), built: a fix from measuring step 2 on AWS ([PERFORMANCE.md](PERFORMANCE.md) §10). **A takeover no longer announces an announced group again.** Recovery sent every item of the last commit again, so a landing failover sent up to 500 repeats (507 in the run), each a lookup for split. Once a group's messages are all acknowledged, the intake records it (`ItemLander.markAnnounced`: the table property `sdh.landing-announced.<intake>`, the group's last item, MAC'd; a commit of its own, one per group), and recovery sends the group again only if the record doesn't name the checkpoint's item. A tampered or stale record only has them sent again. An item landed alone is still announced again at recovery, as before: one repeat. Tested: `ItemLanderTest.knowsWhenTheLastGroupWasAnnounced`, `IntakeServiceTest.anAnnouncedGroupIsntAnnouncedAgainAtARestart`.

Revision 2026-11-13 (dg), built: step 3 of [PERFORMANCE.md](PERFORMANCE.md) §11, pod signing keys (§3.5). **Each pod signs the pipeline's messages with a key of its own,** made in memory; the stage's key, through its KMS, signs a statement about it (`PodStatement`: a compact JWS of type `sdh-pod-key+jws` under the stage's key ID, with the statement's ID, the stage, the pod, the public key and its validity, an hour by default), renewed at half the lifetime (`PodSigner`). Decided with the user: every message carries the statement in its protected header (`sdh_stmt`) with its signing time (`sdh_iat`); there is no table. `MessageOpener` verifies a statement once against the trusted stage key the message names (a cache of 4,096), refuses one listed as revoked (`REVOKED_SIGNER`) and a signing time outside it (`STATEMENT_INVALID`), then verifies the message with the pod's key. A message signed by the stage's key itself still opens, for the rollout. If KMS can't sign the next statement, the pod keeps its key until it expires. Settings: `sdh.crypto.pod-keys.enabled` (true), `lifetime` (1h), `revoked` (statement IDs, logged as `crypto.pod_statement` when made); `QueueReader.Builder.revokedStatement`. `KeyMaterial.messages()` signs the stages' messages; `signer()`, the stage's KMS key, still signs results for producers. Tested: `PodSigningTest` (one KMS call for many messages, renewal, an outage until expiry, revocation, a signing time outside the statement, a statement the stage didn't sign, another key under a real statement, stage-signed messages).

Revision 2026-11-14 (dh), built: a fix from measuring step 2 on AWS ([PERFORMANCE.md](PERFORMANCE.md) §10, §3.4). **A split pod takes several batches at once.** Split was the limit, under 1 item/s a pod: a pod took one batch of `sdh.split.concurrency` (4) items at a time, and a batch is acknowledged only once each of its items is split, so each batch waited for its slowest item (2.4 s on average, 4.9 s at p95, most of it waiting on S3, the catalog and Kafka). `sdh.split.consumers` (default 1) gives the pod that many Kafka consumers (Camel `consumersCount`), each handling its own batches, so a slow item holds back only its own batch; the item limit (`ItemSplitter`) is `concurrency × consumers`, shared by all. `SplitHandler` keeps a batch's split items, for its retries, per consumer thread. More than one consumer on another broker, or a `consumersCount` in the input's URI, is refused at startup. On AWS: 8 consumers of 2 (16 items a pod; 2 pods × 8 within the 24 partitions). Tested: `KafkaRewindIT.twoConsumersHandleTheirBatchesAtOnce` (each consumer's batch is handled while the other's waits; every record once, both partitions committed), `SplitConsumersTest`, `ConnectorPropertiesTest.splitsConcurrencyTimesConsumersItemsAtOnce`.

Revision 2026-11-14 (di), built: a fix from measuring step 3 on AWS ([PERFORMANCE.md](PERFORMANCE.md) §10). **An item's end sent again reads no rows if it was split clean.** A landing failover announced a group of 290 items again; split took each, found it split, and sent its end again, first reading `split_records` for its failed pieces (p95 23 s each), since only the pod that split an item, before a restart, knew it had none. The checkpoint now says so: `Checkpoint.clean`, set as an item split whole with none failed goes to `ARCHIVING`, kept through the states after, and stored (MAC'd, as `clean`) only when true, so checkpoints from before still verify; `IngestPipeline.failedRows(Checkpoint)` reads nothing for a clean one. Also: `measure.sh` counts the KMS Sign calls as the pod statements logged (`crypto.pod_statement`), not the messages written, which since revision (dg) aren't KMS calls. Tested: `IngestPipelineTest.aCleanItemsEndSentAgainReadsNoRows` (with the table purged, a clean checkpoint still answers none, one not known clean fails to read), `CheckpointCodecTest.cleanIsStoredOnlyWhenSetAndIsProtected`.

Revision 2026-11-15 (dk), built: from measuring on AWS ([PERFORMANCE.md](PERFORMANCE.md) §10). **A data file's rows are read in as few requests as the store allows.** `DataFileRows.read` opens its file through `RangedInputFile`, a Parquet `InputFile` over the table's `FileIO`: the file's last 128 KB (footer and page indexes) is read once, in one request, and kept; a read before it takes 256 KB from where it starts, kept until a read falls outside; a read of 256 KB or more is a request of its own. Through Iceberg's `RangeReadable` (S3's, GCS's and ADLS's streams) each is a closed-range GET read to its end, so the connection is kept; a stream that isn't is read by seek, as before. A missing object (`NoSuchKeyException`, known by name) is Iceberg's `NotFoundException`, as the plain stream gives, so a reader still finds the rows by scan. One record is two requests, not eleven. **Also:** `DataFileRows` loads Parquet's codecs once, on a platform thread, when the class is first used: the first decompression initializes Hadoop's `JobConf`, which takes every `Configuration`'s lock, and on virtual threads that deadlocked a two-CPU split pod (a class being initialized holds its carrier, as does each thread waiting for it). The split stage scales to 3 pods (3 × 8 consumers for the 24 partitions), the burst node group to 4. Tested: `RangedInputFileTest`, `DataFileRowsTest.readsASmallRecordInFewRequests`, `DataFileRowsThreadsTest`.

Revision 2026-11-15 (dl), built: from measuring on AWS ([PERFORMANCE.md](PERFORMANCE.md) §10). **A split pod's group of files is one fast append on the table, not a transaction.** `GroupAppender` commits `table.newFastAppend()` itself, checking every lease before each attempt, and tries 10 times over Iceberg's own retries, as `LeasedCommitter` did. A transaction read, after each commit, the manifest list of every snapshot added since it began (its own and other pods') to find files to clean up, which an append never has, and refreshed the table once more before and after: one or more fewer reads a commit. **Also:** new ingest tables gzip their metadata file (`write.metadata.compression-codec`), which lists every snapshot kept and is read and written at every commit: 55 KB against 499 KB at 600 snapshots. Tested: `GroupAppenderTest.appendersOnTwoPodsAllCommit`.

Revision 2026-11-15 (dm), built: [PERFORMANCE.md](PERFORMANCE.md) §3.7, from measuring (dl) on AWS. **The split pods commit `split_records` through one queue, so their commits no longer conflict.** `QueuedCommits`, a `GroupAppender.Committer`, writes a pod's group of files into a manifest itself (no snapshot ID, so the commit's is inherited), and queues it in the stage database: a row in `<registry schema>.append_queue` (the manifest, encoded, and `WAITING`) with each file's item lease name and epoch in `append_queue_lease`. The pod then locks the table's row in `append_lock` (`SELECT … FOR UPDATE`). If its own group is still waiting, it commits every waiting group of the table (the oldest 64) in one fast append, with their IDs in the snapshot's summary (`sdh.appends`), and marks them `COMMITTED` with the snapshot ID; a group whose lease is no longer current in the lease table (by epoch, and with the lease's safety margin before it expires) is `REFUSED`, its manifest deleted and its pod told the lease was lost. Otherwise another pod has committed it, and it takes that snapshot. A committing pod that dies part way leaves its groups waiting: the next commit looks for their IDs in the summaries of the table's snapshots since they were queued, and marks those found committed rather than appending them again. A commit whose state is unknown leaves its groups waiting, settled the same way. When an item is leased again, its new holder settles, under the lock, the earlier epochs' groups still waiting (`GroupAppender.settle`, from `IngestPipeline.resume`) before checking what the table holds: committed if found in a summary, refused if not. Settled rows are deleted after a day. Settings: `sdh.split.commit.shared` (default `true`; `false` commits a pod's own groups, as in (dl)) and `sdh.split.commit.interval` (default `0s`), the least time between a table's commits, which bounds the snapshots kept (§3.7). Split pods get a pool of 3 connections (`sdh-append`) to the lease database for it. Convert's and transform's tables still commit as before. Tested: `QueuedCommitsTest` (two pods' groups in one commit; 30 and 30 files each committed once; a group without its lease refused; a new holder settling the old one's group; a commit whose pod died found, not repeated; an unnamed lease refused), `ConnectorPropertiesTest`. Measured on AWS (§10): 5 of 335 commits retried (97 of 309 before), split 1.38 s an item (1.85).

Revision 2026-11-15 (dn), built: from clearing a backlog on AWS ([PERFORMANCE.md](PERFORMANCE.md) §10). **A record stage's pod can take several batches at once.** A transform pod used 1.1–1.3 of its 1.6 cores: `StageWorker` processes a batch's records `concurrency` at a time, then commits, registers, sends and completes its items, and the threads sit idle until the next batch. `sdh.stage.consumers` (default 1) gives the pod that many Kafka consumers (Camel `consumersCount`), each handing its own batches to the one worker, whose records share its `concurrency` threads, so one batch's records are processed while another's commit. The processor's commits still go one at a time (the worker's commit lock); a batch's outputs wait for its commit in memory, so a pod holds up to `consumers` batches' outputs at once. The worker already took batches from more than one thread: the reconciler hands it rebuilt messages while the receiver's batches run. `ReceiveSettings.withConsumers` holds the checks split's `sdh.split.consumers` had (Kafka only, no `consumersCount` in the URI), now shared; the split stage refuses `sdh.stage.consumers` above 1, as its consumers share its item limit. On AWS: transform 2 consumers (4 pods × 2 within the 24 partitions); measured 2026-11-15 (`load-20261115T222406Z`): 18.3 records a second clearing a backlog at 4 pods (14.1 with one), 4.6 a pod, using all of its 1.6 CPU, a record's mapping no slower. Tested: `StageWorkerTest.processesOneBatchWhileAnotherCommits` (a second batch's records are processed while the first's commit waits; one commit at a time; every record once, both items complete), `ReceiveSettingsTest.addsKafkaConsumers`, `StagePropertiesTest.givesARecordStageItsConsumers`, `SplitConsumersTest`.

Revision 2026-11-16 (do), built: from the message-losing outage test on AWS ([PERFORMANCE.md](PERFORMANCE.md) §3.6). **A lost item end is sent again by the stage that sent it**, reversing the decision of 2026-11-06 that it is recovered by hand (decided with the user: the stage that sent it resends, not the next stage rebuilding it from a table). A 10-minute outage that deleted the queued messages left 973 items stuck at convert and transform. The next stage's `RecordReconciler`, finding an item whose records are all there but whose total never came, now also marks its row (`StageRegistry.wantTotal`: `stage_item.total_wanted_at`, indexed with the stage). `ItemEndResender`, run on the stage before's duties pod after its reconciler (`StageDuties.Reconciler.both`), reads those marks from the next stage's registry (`sdh.stage.next-registry-schema`; the next stage's name from `StageMessages.after`; a registry not made yet wants nothing) and has the stage send each item's end again, up to 1,000 a run, audited `stage.item_end_resent`. The split stage's `ItemSplitter.resendEnd` takes the item's lease and sends `item.split` (or `item.progress`) from its checkpoint, as `announce` makes it, without numbering a new completion or auditing the item as ended again. A record stage's `StageWorker.resendEnd` rebuilds its item end from `StageRegistry.ended` (the counts, versions and completion number it was sent with) through `StageProcessor.itemCompleteAgain`, with the time the registry noted, or sends its last `item.progress`. The ID is the one sent, so the next stage drops a repeat. On AWS and in the sandbox, split names convert's registry and convert names transform's. Not covered: an item with no records at the next stage. Tested: `StageRegistryTest.marksAMissingTotalAndKeepsAnEndedItemsCounts`, `ItemEndResenderTest`, `StageWorkerTest.sendsAnItemsEndAgainUnderItsId` and `sendsAnOpenItemsProgressAgain`, `ItemProcessorTest.sendsAnItemsEndAgainUnchanged`, `ConvertStageTest.reconcilesRecordsWhoseMessagesWereLost` (the reconciler's mark found by the split side; convert's own end resent). On AWS (2026-11-16, PERFORMANCE.md §3.6): the same outage left 0 items behind, and all 2,430 reached gold, against 1,602 before; the last item was transformed 2,735 s after the restart, paced by the 15-minute reconcile interval. Transform asked for 231 of convert's item ends again, and all 231 came; the gold check passed.

Revision 2026-11-16 (dp), built: step 4 part 1 of [PERFORMANCE.md](PERFORMANCE.md) §11 (§3.4). **The landing node reads, and finishes at the source, several of a group's items at once.** Landing measured ~74 ms an item, ~11 items/s, nearly all S3 round trips made one after another: a GET to read each item, then, after the ledger and the messages, a HEAD, a conditional delete and a HEAD for a `.replaces` marker. `ItemLander.landAll(items, maxItemBytes, readers)` reads up to `readers` items ahead of the one being written, each whole on its own virtual thread (`Reads`), and still writes, commits and so lands them in the order given; at most `readers` are held in memory besides the one being written, and those read but not taken, after a failure, are zeroed once their reads end. `IntakeService` finishes a group's items at the source as many at once (`finishAtSource`); one that fails stays to be tried again and the others are finished all the same. Both only for a source whose requests stand alone (`IntakeSource.concurrent`: the bucket sources and a directory); SFTP and SMB stay one at a time. One setting, `sdh.storage.group.concurrency`, default 8 (`IntakeService.Grouping.concurrency`). Landing's steps are timed as `sdh.stage.phase_duration` under the stage `landing`, and `measure.sh` shows them. Unchanged: one active landing node, the listing's order, the ledger, recovery. Tested: `ItemLanderTest.readsSeveralAtOnceAndLandsThemInOrder` and `aFailedReadAheadCommitsNothing`, `IntakeServiceTest.finishesAGroupAtTheSourceSeveralAtOnce`; the other intake tests run with 4 at once. Measured on AWS the same day ([PERFORMANCE.md](PERFORMANCE.md) §3.4, 7,200 documents): landing 30.9 items/s (~11), each exactly once, all to gold, the gold check passed; 15.1 documents/s overall, split now the pace; of a group's 28 ms an item, announcing (still one message at a time) and finishing at the source take 8 and 9 ms.

Revision 2026-11-16 (dq), built: step 4 of [PERFORMANCE.md](PERFORMANCE.md) §11, after (dp) (§3.4). **A group's `item.landed` messages are sealed several at once.** (dp)'s timings showed announcing at 8 ms an item; the messages were already sent together and their acknowledgements awaited together, so the time was sealing each (an ES256 signature, then ECDH-ES encryption to the splitter's inbox key) one after another, on a pod with 0.25 CPU. `Announcer.announceAll` now seals up to `sealers` messages at once, each slice on its own virtual thread (`sealAll`), and sends them in the order given; one that can't be sealed, or isn't acknowledged, is sent again on its own as before. `sealers` is `sdh.storage.group.concurrency` (the new constructor `Announcer(…, receipts, sealers)`; the others seal one at a time). Sealing and sending are timed as `seal` and `send` under the stage `landing`. On AWS landing's CPU request is 0.75 (from 0.25; AWS-POC.md §5). Unchanged: message IDs, order, the announced marker, recovery. Tested: `AnnouncerTest`. Measured on AWS the same day (§3.4, 7,200 documents): landing 60 items/s (30.9), sealing and sending 2.3 ms an item (8), each item exactly once, the gold check passed; transform now sets the pace, 14.4 documents/s overall.

Revision 2026-11-17 (dr), built: [HIPAA.md](HIPAA.md) §8.1 item 6, decided 2026-11-17 with the user. **Every stage starts under a compliance profile, `hipaa` by default** (§7.6). Before any other bean is made, the profile reads the node's settings and JVM options, and refuses to start on any of these:
- a plaintext endpoint;
- Postgres that doesn't verify the server;
- a broker without TLS;
- a connection it can't judge;
- keys held locally;
- no audit export;
- storage without authentication;
- a JVM that may dump memory.

It names each check and setting, never a value. A check can be waived with a one-line reason, which is audited at every start. `sdh.compliance.profile: none` turns the profile off, which is audited too. The tests, the demonstration, the sandbox and the AWS PoC set it to `none`: they hold synthetic data, on local keys and plaintext test services.

Revision 2026-11-17 (ds), built: [PERFORMANCE.md](PERFORMANCE.md) §3.7, from AWS runs 37 and 40 (§10), where transform's batch commits to gold took 4.1 s on average (p95 13.8) at 100 documents a second and set the latency at 35. **A record stage's pods can commit their batches to the sink through split's queue (dm).** With `sdh.stage.commit.shared: true`, `RecordStageProcessor.commit` hands its batch's one data file to `QueuedCommits` (a pool of `consumers + 1` connections, `sdh-append`) rather than appending it itself, and each record's location names the snapshot the queue returns (before, the table's current snapshot after the commit, which another pod's commit could already have passed; the file is in either, so nothing was misread). The groups carry no leases: a record stage's registry settles what was stored (STAGES.md §6), as it does now for a batch committed alone, so the queue refuses none and a pod that dies with a group queued has it committed by the next turn, an unreferenced copy at most, as a commit just before a pod dies leaves now. `QueuedCommits` now takes the stage's name for its timings (`commit_manifest`, `commit_turn`, `commit_combine`), which were all split's. Settings: `sdh.stage.commit.shared` (default `false` until measured) and `sdh.stage.commit.interval` (default `0s`). On for transform in the sandbox and AWS configurations; convert unchanged. Tested: `QueuedCommitsTest` (groups with no leases from two pods in one commit), `RecordStageProcessorTest` (a batch through a shared committer, its records naming the snapshot returned even after a later commit), `StagePropertiesTest`. Checked in the sandbox (2026-11-17): the samples' `check` and a 300-document scale demo on 2 transform pods passed; all 11 of gold's commits went through the queue, each committed, none refused or retried. Two pods' batches of up to 100 records never waited together, so the gain needs AWS's pod counts to show. Measured on AWS (2026-11-18, PERFORMANCE §10): with 18 transform pods, a commit's turn took 0.46 s on average (p95 0.95), against 4.1 s (p95 13.8) for each pod's own commit. At 100 documents a second the pipeline ran at 65.1 a second (39.2) for $11 per million documents (19). At 35 a second, landed → gold p99 was 185 s (385). Split now sets the pace.

Revision 2026-11-18 (dt), built: [PERFORMANCE.md](PERFORMANCE.md) §10, from AWS run 43, where split, at 8 items a batch, did 70 items a second and an item took 3.47 s. **A split pod may have several of its groups waiting for the shared commit at once.** `GroupAppender` committed through one thread, so a pod's next group waited behind its last: each group took 0.84 s from its turn to its commit, a pod's thread was busy ~83% of the time, its items waited 0.65 s for it, and the queue's turns, serial across the pods, took ~2.5 groups each of the 64 they can. Now `GroupAppender.Committer.groupsAtOnce()` (1 by default, and for a pod committing alone, whose commits would conflict) says how many threads the appender starts; each takes the files waiting when it is free, so the pod's groups wait for a turn side by side and a turn commits them together, its fixed cost (~0.36 s: the table read again, the manifest list and metadata written) shared by more files. `QueuedCommits` takes the count; its connection pool is the count plus two. Setting: `sdh.split.commit.groups-at-once` (default 1; over 1 needs `sdh.split.commit.shared`). AWS 4, sandbox 2. An item still has one file outstanding at a time, so its files keep their order. Tested: `GroupAppenderTest` (two groups commit side by side with two at once, one after the other with one; a committer taking none refused), `QueuedCommitsTest` (a pod's two groups at once share one commit), `ConnectorPropertiesTest`. Checked in the sandbox (2026-11-18, one split pod, 2 at once): the samples' `check` and a 300-document scale demo passed; 233 groups went in 220 commits, 13 of them taking two of the pod's groups together, which one at a time couldn't; none refused or failed. Measured on AWS (runs 45-46, PERFORMANCE.md §10) and **not adopted**: commits took ~6.7 groups each, not ~2.6, but the groups were smaller and each took its own turn, so turns doubled and slowed (1.03 s, was 0.58), and split fell from 70 items a second to 61; at 35 a second it fell behind. The AWS and sandbox configs are back at the default, 1.

Revision 2026-11-18 (du), built: [STAGES.md](STAGES.md) §10, from AWS runs 45 and 46, where 52 and 5 items never ended at the transform stage. **A record a stopped pod left claimed is handed in again within minutes, and a batch is never acknowledged with one of its records still claimed by its own pod.** Each stuck item had one record claimed by a transform pod that had stopped (in run 46, on a node the Auto Scaling group took to rebalance its zones), the claim long expired, nothing stored, and the consumer group with no lag: the record's message had been acknowledged. Which path acknowledged it isn't yet known (the logs went with the pod); the reconciler would rebuild such a record, but a pod newly holding the duties waits 15 minutes before its first run, then runs every 15, and the duties changed hands as pods were replaced. `StageWorker` now checks, before a batch's messages are acknowledged, that none of its records is still claimed by itself (`StageRegistry.stillClaimed`); if any is, the batch is tried again, audited `stage.claims_left`. `RecordReconciler.sweepExpiredClaims`, on the pod with the duties, every `sdh.reconcile.claim-sweep` (1 minute), rebuilds from the source the records of claims expired at least `sdh.reconcile.claim-age` (1 minute) ago with nothing stored (`StageRegistry.expiredClaims`, on a partial index of the claims) and hands them to the worker, without the reconciler's waits, audited `stage.claims_recovered`; `StageDuties` runs it beside the reconciler, at its own interval. The claim protocol makes it safe beside a redelivered message. And the AWS load test keeps every stage pod's event lines and notes each left record's owner, attempts and claim expiry. Tested: `StageRegistryTest` (only this worker's records still claimed; claims expired long enough ago, oldest first), `RecordStageTest.sweepsRecordsWhoseHolderStopped`, `SplitLeasesTest.sweepsAtItsOwnIntervalBesideTheReconciler`. Not yet measured on AWS.

Revision 2026-11-18 (dv), built: [STAGES.md](STAGES.md) §9, §10, [AWS-POC.md](AWS-POC.md) §4, §5, [PERFORMANCE.md](PERFORMANCE.md) §10, after the speed work stopped at about 63 documents a second, for steadiness. **Nodes go only by a drain, pods stop gracefully, and the duties change hands without a 15-minute wait.** The AWS burst nodes were one managed node group over three zones, so Auto Scaling ended busy nodes to even the zones out (AZRebalance), without the Cluster Autoscaler's drain: part of run 39's churn of 24 burst nodes, and the node in run 46 whose transform pod left its claims. They are now one group a zone (`burst-a`, `-b`, `-c`), which has nothing to rebalance; each may reach `burst_max`, and the Cluster Autoscaler's `--max-nodes-total=8` keeps the cluster to the two base nodes and six burst ones; `--balance-similar-node-groups` spreads them. The split, convert and transform pods have `terminationGracePeriodSeconds: 90` (was the default 30), within a Spot reclaim's two minutes' notice, to finish the batch in hand and hand back its claims and any duties lease. `RecordReconciler` no longer waits a `backlog-quiet` at startup when it takes the duties over from a holder whose last run went ahead within the grace and two `backlog-quiet`s (the watermark says so): the other pods kept noting any backlog up to the hand-over. And the transform stage's source catalog and the split stage's landing catalog, both read only, have one Postgres connection (`clients: 1`), not Iceberg's two: at the stages' scaled-out maxima, about 36 pods came within 28 of `max_connections` (300); this frees about 24. Tried and not adopted: a one-pod `<stage>-duties` Deployment per stage pinned to the base nodes, so the duties never sit on Spot. The base nodes have about 1 vCPU spare, and the three duties pods would need about 3.1 (transform's resting pod already runs on a Spot node for want of room); it would need a third on-demand base node. With the drain and the hand-over skip, a duties move costs seconds, not a 15-minute wait. Tested: `ConvertStageTest.skipsTheWaitAtStartupAfterAQuickHandOver`. Not yet measured on AWS.

Revision 2026-11-19 (dw), built: [STAGES.md](STAGES.md) §10, after run 47 (PERFORMANCE.md §10). **The reconciler recovers many items at once, not an item at a time.** In run 47 the transform stage's claim sweep took about 20 s an item, so after the stages scaled down the last 85 items reached gold over 30 minutes. For each item a sweep, or a reconcile run, made two scans of the source table (`CommittedRecords.all`, then `.corrections`), and each scan reads every manifest and every data file whose `item_id` range takes the item in: by the end of run 47 that table had about 2,800 commits behind it. Then it handed the item to the worker as a batch of its own, which waits its turn to commit: 4 s on average under load, 18 s at the 95th percentile. Now `CommittedRecords.withCorrections` reads every item a sweep or a run needs in one scan (`item_id IN`, at most 500 items a scan), and the rebuilt records go to the worker several items a batch, up to 100 records, each item audited once its batch is in. In the sandbox, on a source table of 198 files, 20 items swept took about 10 s, against 13 s before: there the time is the transform's own CPU, not the scans or a commit's wait, so the AWS gain is not yet measured. Tested: `ConvertStageTest.convertsAnOperatorsCorrection` (the one scan returns the same rows as the two, for many items), `RecordStageTest.sweepsSeveralItemsInOneBatch` (two items, one commit; it fails with an item a batch).

Revision 2026-11-19 (dx), built: [STAGES.md](STAGES.md) §10, after run 49 (PERFORMANCE.md §10). **A worker renews only the claims of records it is working on, and a failed batch releases its claims at once.** In run 49 the last 10 items reached gold about 4.5 minutes after the rest: their transform pod had two batches fail on Iceberg's `CommitFailedException`, then sat idle holding the 10 claims, renewing them, until it stopped. `StageRegistry.renew` renewed every `CLAIMED` row of its owner, so a claim a failed batch left, whose message came back to another worker or not at all, was never seen by the sweep of expired claims while its pod lived; run 47's 30-minute tail fits the same. Now `StageWorker` counts the records of the batches and corrections it is running (a record two batches have is counted twice) and renews only those (`renew(ttl, keys)`); a batch or correction that fails, or is to be tried again for a record still claimed, releases those of its claims no other of its batches has (`release(keys)`), so the worker its messages come back to takes them over at once, as the next attempt, and the sweep hands in any whose message is gone. A release that fails is logged (`stage.batch_claims_not_released`); its claims expire anyway, no longer renewed. The shutdown release of all its claims is unchanged. Who acknowledged run 49's 10 messages without storing them is still not traced. Tested: `StageRegistryTest.takesOverAnExpiredClaim` (only the claims given, and only the owner's, are renewed), `releasesTheClaimsOfAFailedBatch`, `StageWorkerTest.releasesAFailedBatchsClaimsAtOnce` (another worker takes a failed batch over at once while the first runs on; without the release it waits out the claim's 30 s, and with the old renewal for ever).

Revision 2026-11-19 (dy), built: [STAGES.md](STAGES.md) §10, after run 49 (PERFORMANCE.md §10). **A batch tried again is no longer passed by the rest of its poll, and a pod that stops while committing refuses only its own commit.** Two causes of run 49's stranded claims. (1) Who acknowledged messages without storing their records: Camel's Kafka consumer (4.22.2, `KafkaRecordBatchingProcessor`) gathers records across polls and hands them on when a batch is full or its interval ends. When a batch failed and `CamelReceiveRoute` sought its partitions back, Camel went on adding the rest of that poll, the offsets after the failed ones, and handed them on alone after the interval; they were handled and committed, which moved the group's offset past the records sought back, and a rebalance or a pod stopping in between lost those. `KafkaOffsets.current` now leaves a polled record whose offset is past where its partition was sought back (`broker.kafka_stale_left`), until the poll that reads it again; a rebalance (a new group generation) ends the wait for the partitions this consumer no longer has or has already passed. (2) Why the gold commit failed, though the commits go through one queue (revision (ds)): every one of run 49's `append.failed` lines was a `RejectedExecutionException` from a pod that was stopping, a Spot node's pods drained as Capacity Rebalance replaced it (EKS's managed Spot node groups do this, and it can't be turned off for them), while it held the queue's lock; `QueuedCommits` then refused every pod's waiting groups, and each of their batches failed with `CommitFailedException` and ran again. Now a failure from the holder's own stopping (rejected work, an interrupt, in its cause chain) refuses only the holder's own group, and leaves the others waiting for their own pods' next turn, which commits them; any that did reach the table is found named in a snapshot, so none is committed twice. Any other failure refuses all as before. Tested: `KafkaOffsetsTest` (three new: records past a rewind left, the earliest one sought back waited for, a rebalance ending the wait), `KafkaRewindIT.aBatchFailedMidPollIsNotPassedByTheRestOfThePoll` (one partition, a batch failed while the rest of its poll waits: before, the group's offset was at 14, past the 4 sought back, when they came again; now 0, and 14 at the end), `QueuedCommitsTest.aStoppingPodRefusesOnlyItsOwnGroup` (fails before the change with run 49's message, "The commit that took this group failed").

Revision 2026-11-19 (dz), built: [STAGES.md](STAGES.md) §8, §10, [AWS-POC.md](AWS-POC.md) §4, §5. **Each scaled stage's duties are a pod's of their own, on an on-demand node, and the stage's other pods take them up only as a fallback.** On AWS the duties (reconciler, claim sweep, table maintenance) were held by any stage pod, often on a Spot node, so they moved with each reclaim: in run 49 a sweep was cut off part way and the next holder swept two minutes later. Now `sdh.stage.duties.only` makes a pod that does the duties alone: it takes no input (and, at the split stage, no corrections), and its worker renews the claims of what the duties hand in again. `sdh.stage.duties.fallback-after` makes a pod a fallback: it takes the duties lease only once the lease has been free, neither held nor renewed, for that long (`StageDuties.takeAsFallback`, reading the lease through `LeaseStore.inspect`), and as a fallback holder it gives the lease up after `sdh.stage.duties.hand-back-after` (30 minutes), for the duties pod to take back if it has come back, taking it again after the wait if not. On AWS each scaled stage has a `<stage>-duties` Deployment of one pod (`k8s/pipeline/duties-patch.yaml`, its README Deployment again, the stage's own service account, so nothing new in IAM), required onto a third on-demand node, `aws_eks_node_group.duties` (t4g.large, tainted `sdh-poc/duties`, in the second zone), and the stage pods wait 3 minutes before taking over: longer than the duties pod takes to restart, shorter than the node group takes to replace a lost node. The defaults (any pod, at once) are unchanged, so the sandbox and the tests behave as before. Cost: the node, about $0.07 an hour, a few cents a million documents at the pipeline's pace. Tested: `SplitLeasesTest.aFallbackWaitsForTheDutiesPod` (a duties pod's restart within the wait keeps the duties; gone longer, the fallback takes them after the wait), `aFallbackHandsTheDutiesBack`, `refusesDutiesSettingsThatDontFit`; the deployment offline (the rendered Deployments, `check-config.sh`, `terraform validate`). Not yet run on AWS.

Revision 2026-11-19 (ea), built: [AWS-POC.md](AWS-POC.md) §5. **On AWS every client reaches Postgres through PgBouncer, pooling transactions.** Each stage pod has its own pools (split 8 connections, convert 4, transform 8), so Postgres's backends grew with the pods, not with the work: 241 of `max_connections` 300 at 6/12/18 pods in run 49, most of them idle. More memory would only have raised the ceiling a buyer scaling further would meet again; a pool in front decouples the pods from the backends. PgBouncer 1.26.1 (`edoburu/pgbouncer`, arm64) runs beside Postgres on the state node, on port 5432, in transaction mode: the stages hold no session state (no advisory locks, LISTEN, temporary tables or SET), and a role's `SET role` default applies when its server connection logs in, a server connection being one role's. pgjdbc's prepared statements are kept by `max_prepared_statements`; `extra_float_digits` is ignored as a startup parameter. 40 server connections a role and 10 in reserve: a transform pod's commit turn holds one while it waits for the table's lock (`QueuedCommits`), two a pod at the most; `max_db_connections` 220 keeps all of them under `max_connections`, with room for psql and `poc.sh`. The gold check, an operator's one-off reader whose role `gold-check.sh` makes, connects to Postgres directly, as psql does (run 50: through PgBouncer its login failed). `poc.sh` writes the stage roles' passwords for PgBouncer (`pgbouncer-users`) and a NetworkPolicy lets in the same clients as Postgres's, on the same port. A buyer would use their platform's pooler the same way (RDS Proxy, Cloud SQL's or Azure's built-in PgBouncer). Tested: the database tests of connector-core and connector-stage run through PgBouncer 1.26.1 with these settings in front of Postgres 18.4 (`-Dsdh.test.pooled-url`, which `TestPostgres` and `StageTestSupport` take in place of the embedded database): 110 tests, the commit queue's lock waits, the registry's claims over `unnest` arrays and the Iceberg JDBC catalog among them, all passing, Postgres seeing only PgBouncer's connections. Not yet run on AWS.

Revision 2026-11-19 (eb), built: §12, [STAGES.md](STAGES.md) §10, after run 50 (PERFORMANCE.md §10). **A failed batch now says where it failed, still without any message.** Run 50 had three `stage.batch_failed` with `sdh.reason` `IllegalStateException` that couldn't be traced: the class alone doesn't say which check threw. `Fields.failure(Throwable)` adds, beside `sdh.reason`, `sdh.causes` (the classes of the cause chain, outermost first) and `sdh.thrown_at` (the innermost cause's top three frames, each class, method and line). Both name only code; no message of the failure or of any cause is read, since a message can quote a document. Both `stage.batch_failed` sites use it. Tested by `FieldsTest` (a message holding values reaches no attribute; a circular chain ends) and `StageWorkerTest`.

Revision 2026-11-19 (ec), built: §5.3.2, §12, after run 51 (PERFORMANCE.md §10). **A landed item says which source, and which version of it, it came from, as hashes; and the gold check ends when it can't run.** Run 51 landed one object twice, 70 s apart; landing found the content the same (`item.duplicate_content`) and nothing was supplanted, but nothing said whether it was one version seen twice or the object written twice, since landing logs no reference (it can hold a patient's name) and deletes what it lands. `item.landed` and `item.duplicate_content` now carry `sdh.source_ref`, the reference's keyed hash (`SourceRef.hash`, which `landed_items` already holds), and `sdh.sighting`, the ledger's key for the reference hash, size and version (`SourceRef.key`) in hex: the same source with another sighting is another version. A version already in the ledger is never landed again (`IntakeService.handle` only finishes its source side), so a repeat should show as a new sighting, most likely a copy written twice by a retry inside the feed's S3 client. Tested by `SourceRefTest` and `PushServiceTest`. In the transformer's `GoldCheck`, a failure that stops `read` or `validate` is printed as its causes' classes and frames, never a message, and halts the JVM with status 2: in run 51 a Kafka `TimeoutException` left the read's JVM held up by the AWS SDK's and Kafka's threads until the Job's 90-minute deadline (`GoldCheckTest`).

Revision 2026-11-20 (ed), built: [STAGES.md](STAGES.md) §6, §10, after runs 53 and 54 (PERFORMANCE.md §10). **A claim a stopping worker hands back counts no attempt; and the load test fails over, and feeds each object once, at any size.** (1) In run 54, 36 valid records were stored unconverted, `CONVERT_SKIPPED`, by the third-claim rule: KEDA scaled convert in, each pod that stopped mid-batch failed its batch (`RejectedExecutionException`) and released its claims, and the next pod's claim counted one more attempt, as after an expiry; two such pods under one batch made the third claim. A poison record crashes its pod, and a crash releases nothing: the JVMs run with `ExitOnOutOfMemoryError`, which runs no shutdown, and a worker whose threads don't stop within the claim's time to live releases nothing either. So a claim a worker releases while it stops (`StageWorker.close`, and the claims of a batch that failed once closing had begun, `StageRegistry.release(keys, true)`) now takes its attempt back (`attempts = GREATEST(attempts - 1, 0)`), and the next claim adds it again. A batch that fails while the worker runs on still counts, so a record that makes its batch fail each time is still stored unprocessed at its third claim. (2) `load-test.sh` found the landing lease holder by `lease.acquired` in `kubectl logs`, which a 90,000-document run's landing pod has rotated away by 30% landed, so run 54's failover never ran, and nothing said so. It now reads the holder from the lease tables (`sdh_lease`, the owner's pod), and the report says when a failover asked for didn't run. (3) Run 54 settled run 51's double landing with (ec)'s hashes: the same `sdh.source_ref` and size, a new `sdh.sighting` 60 s later, no failed copy noted. The AWS CLI had sent a copy again after its 60-second read timeout though the first was written. The feed's CLI now tries once (`AWS_MAX_ATTEMPTS=1`), a copy it reports failed is sent again only if `head-object` doesn't find it in the intake (counted apart, `written-anyway`), and a slice that failed naming no object is synced by size rather than copied again. Tested: `StageRegistryTest.aStoppingWorkersFailedBatchTakesItsAttemptBack`, `releasesItsClaimsForAnotherWorker` (now a first attempt), `StageWorkerTest.aBatchFailedByStoppingCountsNoAttempt` (a worker closed mid-batch; fails before the change, a second attempt), `ConvertStageTest.reconcilesARecordLeftClaimed` (now left to expire, as a crash); the holder query on Postgres 18 with two schemas' lease tables; the feed's retry with a stub CLI. Not yet run on AWS.

Revision 2026-11-20 (ee), decided with the user, not built: §5.3.2a, PERFORMANCE.md §1, §12. **A sizing basis for retention, and revised targets.** C-CDA kept at least 5 years, possibly a lifetime, for populations up to a smaller nation's (or a US state's); measured at about 24 KB a document for bronze and gold together, so 19 TB in 5 years for 40 million people, which S3 holds without slowing the daily flow. What grows with retention and must change before such a term: the stage registries in Postgres (a duplicates window, older rows archived), the in-memory landing ledger index (sharded intakes), and hot tables holding years (archive tables). The targets are revised to what C-CDA needs: 60 documents a second sustained and p99 landed → gold under 200 s, over a 15-million-document initial load.

Revision 2026-11-20 (ef), built: §12, [STAGES.md](STAGES.md) §6, §10, PERFORMANCE.md §3.6, after runs 53 to 56 (PERFORMANCE.md §10). **A failed batch names our own frame and its SQLSTATE; claim renewal never waits on a row being stored; a batch failed by its own pod stopping counts no attempt; Kafka keeps 30 days; and the load test's junk count and the gold check's read are fixed.** (1) `Fields.failure` adds `sdh.thrown_from`, the first frame in this product's code when the innermost cause's top frames are a library's (run 53's four `PSQLException`s showed only the driver's), and `sdh.sql_state`, a `SQLException`'s SQLSTATE; both name code or a standard code, never a message. (2) With them, run 55's 11 failed batches were all `40P01`, deadlocks, thrown from `StageRegistry.holds`, the batch store's row-by-row lock of its claims in key order: the worker's claim renewal, on another connection, updated the same rows in one statement in no order. Renewal (`StageRegistry.renew`) now locks with `FOR UPDATE SKIP LOCKED`: a row a store holds is ending its claim, and if the store fails the claim is renewed next time. Run 55 also logged 129 failed renewals; `stage.claims_not_renewed` now says why (`sdh.reason`). (3) In run 55, 32 transform batches and 7 convert batches failed with `RejectedExecutionException` about 80 s after graceful kills: at SIGTERM the pod's commit pool stops before Spring closes the worker, so (ed)'s take-back, keyed on `close()`, didn't apply, and with the deadlocks 8 records reached a third claim (`TRANSFORM_SKIPPED`). A batch whose failure shows its own pod stopping (`QueuedCommits.stopping`: a `RejectedExecutionException`, an interrupt, or an interrupted thread) now takes its attempts back however far the worker's close has got, and a stopping pod's own refused commit group carries that cause (refused with reason `stopping`). (4) Kafka keeps 30 days (`KAFKA_LOG_RETENTION_HOURS` 720; PERFORMANCE.md §3.6, measured at about 21 KB of messages a document). (5) The load test's junk count is read from the pods' saved logs, not from pods that may have gone (run 53 read 0 of 3). (6) The gold check reads bundles on 16 threads (`READ_THREADS`, 1.5 GiB heap). Tested: `FieldsTest`, `QueuedCommitsTest.aStoppingPodRefusesOnlyItsOwnGroup` (its failure now reads as stopping), `StageRegistryTest.aRenewalSkipsARowBeingStored` (blocks until cancelled without `SKIP LOCKED`), `StageWorkerTest.aBatchFailedByItsPodStoppingCountsNoAttempt` (a second attempt without the change). (1), (4), (5) and (6) ran on AWS in runs 55 and 56; (2) and (3) have not yet. **Open:** both runs lost objects at landing (26 and 15 of 90,000; PERFORMANCE.md §10), and the gold check still didn't read 90,000 documents within its 90 minutes. (7) To find where those objects went, the next run counts both ends: landing audits each item it finishes at its source, `item.finished_at_source` with the reference's hashes and how it knew the item landed (`landed`, or `in_ledger` when listed again), and an object store's source audits `item.left_at_source` when it leaves one changed or gone; and the load test's feed keeps the AWS CLI's acknowledgement of each copy. The report names any object staged but never acknowledged (the feed's loss; test names, no PHI), and counts sightings landing took from the intake but never landed (landing's), from the landing pods' kept logs (`landing-takes.py`). Tested: `IntakeServiceTest.auditsEachItemFinishedAtTheSource` (fails without the `in_ledger` audit), `BucketSourceTest.movesLandedItemsAndTheirMarkers`; the report's comparison on stub acknowledgements, and `landing-takes.py` on run 56's logs.

Revision 2026-11-20 (eg), built: [HIPAA.md](HIPAA.md) §8.1 items 1, 2, 4 and 14, decided 2026-11-20 with the user ("Build P1"), with the customer's procedures in [HIPAA-OPERATIONS.md](HIPAA-OPERATIONS.md). **A durable, tamper-evident audit journal; reads audited; a patient lookup; restore sealed.** (1) Every audit event is also appended to a journal in the stage's own Postgres schema (§12.3): `JdbcAuditJournal` (connector-core) writes each process's events as a hash chain on a one-connection pool of its own (`sdh-audit`), seals the chain's head with the stage's signing key at intervals and at close (`AuditSeal`, a JWS of type `sdh-audit-seal+jws`), and never drops an event: a full queue makes the emitting thread wait. `Telemetry` hands each event to the installed `AuditJournal` and holds up to 1,000 emitted before one is installed. Every stage and every admin run opens one (`AuditJournals`); the compliance check `audit-journal` refuses `sdh.telemetry.journal.enabled: false`. New commands on every stage: `audit-verify`, `audit-export`, `audit-prune` (§11.4). Read-only commands still run, with a warning, when the journal can't be opened; the others refuse. (2) `connector-queue-reader` audits every record it opens, before decrypting it (`reader.record_read`: reader, purpose, item, seq, record ID, table), to the `sdh.audit` log or a `ReadAudit` such as connector-core's `TelemetryReadAudit`; builder options `auditAs`, `purpose`, `audit`, `withinStage` (§10.2). (3) `patients` on the record stages finds the patients each FHIR record names, by item or span, sealed to the operator's key (§11.4). (4) `restore` seals its output to the operator's key by default; plaintext needs `--plaintext --ticket <ref>` (§11.4). New attributes on the allow-list: `sdh.record_id`, `sdh.reader`, `sdh.purpose`, `sdh.ticket`, `sdh.chain_id`. Tested: `JdbcAuditJournalTest` (a chain written and sealed; a changed entry, deleted entries, a truncated chain, a rewritten chain, the wrong key, an unsealed and an open chain, pruning), `QueueReaderTest.auditsEachRecordOpened`, `PatientsCommandTest`, `StageAdminTest.journalsEachRunAndChecksTheJournal`, `AdminCommandsTest.restoresSealedToTheOperatorsKeyByDefault`, `ComplianceRulesTest.theAuditJournalMustBeOn`. Not changed: the AWS collector's logs pipeline still exports to `nop` (HIPAA.md §8.5); a separate store there needs an IAM change.

Revision 2026-11-20 (eh), built: [HIPAA.md](HIPAA.md) §8.1 items 7, 9 and 13, decided 2026-11-20 with the user. **Secure transports tested, pipelines tested apart, reference settings with the profile on.** (1) Kafka: connector-broker's `KafkaSecurityIT` runs a broker (`SecureKafka`, apache/kafka 4.2.2, KRaft) that takes clients only over `SASL_SSL` (a test CA's certificate, SCRAM-SHA-512) with the standard authorizer and nothing allowed without an ACL, and gives each stage's identity only the rights of DEPLOYMENT.md, "Broker rights". Through `Publishers`, `CamelReceiveRoute` and `KafkaCheck`, a landing node sends, and a split stage receives in its group and sends onward. The split stage is refused a topic it only sends to and another pipeline's topics and group (`TopicAuthorizationException`, `GroupAuthorizationException`, `PERMISSION`). An untrusted CA and a wrong password are each `AUTH`. The login is a `RAW({{...}})` placeholder on each URI. (2) Postgres: file-connector's `PostgresTlsIT` runs Postgres with TLS only (`hostssl`, a test CA's certificate). `LeaseDatabase`'s pool and the Iceberg JDBC catalog (`jdbc.sslmode`, `jdbc.sslrootcert`) connect with `verify-full`; another CA, and no TLS, are refused. (3) Isolation: file-connector's `PipelineIsolationIT` lays out two pipelines on one Postgres (a database each, `CONNECT` for its stages only), one SeaweedFS (buckets each, actions per bucket) and one Vault (KEKs and signing keys each, the sandbox's policies). Each split stage reaches its own and is refused the other's, through `LeaseDatabase`, the S3 SDK and `VaultTransitKeyProvider`. A data key wrapped under the other's KEK can't be unwrapped under its own. Found: a JDBC catalog keeps every namespace in the same tables, so pipelines need a database each; the sandbox and AWS PoC share one (HIPAA.md §8.1 item 9). (4) `deploy/reference/`: each stage's settings under `hipaa` with nothing waived, plus `postgres.sql` and `kafka-acls.sh`. `ReferenceConfigurationTest` (connector-runtime) applies the profile to each as `ComplianceConfiguration` does at startup, with the image's JVM options, and finds nothing; the AWS PoC's settings with the profile on are refused. Customer procedure: [HIPAA-OPERATIONS.md](HIPAA-OPERATIONS.md) §2.6, §2.8. Not done: no deployment from the reference settings has been run; mTLS and MSK IAM logins to Kafka and TLS through PgBouncer are untested; output, reprocess and dead-letter URIs don't refuse a written secret as input URIs do. New test dependency: Bouncy Castle PKIX in connector-broker.

Revision 2026-11-20 (ei), built: §11.4, [CONTROL-API-DESIGN.md](CONTROL-API-DESIGN.md) §15.1, step C1 of the control API, asked for by the user ("Build C1"). **Every operator command is an operation, with the CLI as its binding.** Each command now has a request and a result as records, and names the permission, kind and approval it needs. Rows go to a sink, and so do sealed parts. The CLI binds its options to the request and prints the result as before, so `AdminCli` and the commands' text are unchanged. Two things a caller sees differently: a malformed option is refused before anything is read, and a command that fails part way prints nothing of what it had read. Nothing checks permissions yet: that is step C2.

Revision 2026-11-21 (ej), built: §7.6, §11.4, [CONTROL-API-DESIGN.md](CONTROL-API-DESIGN.md) §15.2, step C2 of the control API, asked for by the user ("Build C2"). **Each stage serves its query commands as an authenticated, authorized, audited HTTPS API.** `java -jar <stage>.jar control` starts the stage's control mode (`connector-stage`, `stage.control`): Tomcat with TLS on 8443 and a plain probe port serving only `/livez` and `/readyz`; Spring Security taking an OIDC bearer token (issuer, audience, expiry, a lifetime of at most `max-lifetime`, a principal claim) or a listed client certificate; `sdh.control.permissions` mapping roles to the eight permissions. Each request is bound through the command's own `bind`, from the parameters its route names, checked against `permissions(request)`, run, answered with the operation's hand-written answer, and audited as `sdh.audit.control.<operation>` with the principal, how it was proved, the permission, the decision and a request ID; a refusal without a valid credential as `control.unauthenticated`. The API's events go to a chain of its own in the stage's journal, sealed with the stage's keys; it doesn't start without one, nor without the settings to authenticate. Routes: status, an item's status, stuck, drain, version, failures, a reprocess run's status, audit verify and audit events (JSON lines), and the OpenAPI 3.1 description (`control/openapi-v1.yaml`). Workers now carry Spring MVC and Security but run no web server unless their settings ask (`ControlWebSwitch`). New compliance checks: `control-tls`, `control-token-lifetime`. Not done: the control Deployments and their network policy, actions, sealed results and four eyes (C3–C5), the harness, the customer documentation.

Revision 2026-11-21 (ek), built: [CONTROL-API-DESIGN.md](CONTROL-API-DESIGN.md) §15.3, step C3 of the control API, asked for by the user ("Build C3"). **The stages' actions are served over the control API, once per idempotency key, with long operations followed through a record.** Routes: start and cancel a reprocess run; retry, decline, reopen and correct a failure; accept the version; release an item (file connector); resubmit an item (landing node). Each action's JSON body gives its options, a `reason` (checked as an operator's name is, audited as `sdh.action_reason`) and, for a correction, the record in base64; what the CLI reads from standard input is read from the body (`AdminArgs.withInput`). An `Idempotency-Key` is required: `ControlStore` keeps each principal's key with the request's hash and its first answer for 24 hours, so a retry is answered as the first was, audited as a replay, and not carried out again; the key with another request is `409`. A reprocess run and a resubmission are answered `202` with a record in `sdh_control_operations` (`Followed`), brought up to date from the stage whenever it is read (`GET /api/v1/operations`, `/operations/{id}`). Leases on a record (`take`, `renew`, `release`) are built for the operations control pods will run themselves, and unused yet. Tested by `ControlActionsTest` and `ControlStoreTest`. Not done: four eyes (C5), sealed results (C4), a runner for control-pod operations, removing old operation records, the control Deployments.

Revision 2026-11-21 (em), built: [CONTROL-API-DESIGN.md](CONTROL-API-DESIGN.md) §15.5, step C5 of the control API, asked for by the user ("Let's start with C5"). **Audit prune and plaintext break-glass need a second person.**
- Asked through the API (`POST /audit/prune`, `POST /items/{itemId}/restore/plaintext` with a ticket), either is recorded as `awaiting-approval` and answered `202`.
- Another principal holding the same permissions approves or rejects it (`/operations/{id}/approve`, `/reject`); never the requester, who may `/cancel` it. One undecided past 24 h (1 h for break-glass) expires.
- A control pod's `ControlRunner` takes an approved operation's lease, runs it as the requester, audited with the approver, and finishes its record with the result.
- A break-glass restore's plaintext is held encrypted (`ControlResults`: a data key per result, wrapped with the stage's own KEK, KEYS.md §1; AES-GCM parts). The requester fetches it once within an hour from `/operations/{id}/result`, and it is then deleted.
- Under the `hipaa` profile, the CLI refuses both unless the new check `cli-four-eyes` is waived; the waiver is shown and audited at startup.

Revision 2026-11-22 (es), built: [CONTROL-API-DESIGN.md](CONTROL-API-DESIGN.md) §15.11, step H2 of the control API, asked for by the user ("Build H2"). **The control API's scenarios run against the customer images in the sandbox, and pass.**
- Each stage README (landing node, split and convert stages) now has a "Control API" section: the control Deployment, its Service and network policy, and its settings, as customers deploy them.
- `scripts/sandbox.sh harness-up` stops the demo pipeline and deploys a throwaway pipeline, `harness`, from the READMEs: one pod a stage, each with its control API, and a pod serving the harness issuer's key set. `harness-down` removes it and everything it stored, and starts the demo pipeline again. `scripts/harness.sh sandbox [scenario,…]` does both around the run.
- `SandboxTarget` reaches the control APIs and the store through port-forwards, pushes from the producer pod, cuts a service off by pausing its containers on their node, and restarts or kills a stage by deleting its pods.
- New on both levels: the `failover` scenario (each stage's workers killed with items on their way; every item completes, once), and erasure first checks there is something to erase.

Revision 2026-11-22 (et), built: [CONTROL-API-DESIGN.md](CONTROL-API-DESIGN.md) §15.12, step H3 of the control API, asked for by the user ("Build H3"). **The control API's scenarios run on the AWS PoC stack, and pass.**
- `deploy/aws/poc.sh harness-up` holds the ccda-push pipeline and deploys a throwaway pipeline, `harness`, in `sdh-harness`: one pod a stage, each with its control API from its README, on keys of its own (seven KMS keys, about $7 a month while kept) and the stage roles through Pod Identity. `harness-down` removes it and everything it stored, and gives ccda-push back. `scripts/harness.sh aws [scenario,…]` does both around the run.
- `AwsTarget` reaches the control APIs through port-forwards, pushes over mTLS, cuts the database and broker off by scaling PgBouncer and Kafka to nothing and S3 and KMS by a network policy, and restarts or kills a stage by deleting its pods. What it shares with `SandboxTarget` is now in the harness's `kube` package.
- All ten scenarios pass, in 15 minutes; no product change was needed.

Revision 2026-11-22 (eu), built: the split reconciler leaves an item split since it listed it, asked for by the user ("Yes, fix it") after the HIPAA performance runs ([PERFORMANCE.md](PERFORMANCE.md) §10, runs 60 and 62). Once split was more than the grace behind landing, `SplitReconciler` listed every landed item without a checkpoint and split them one at a time, about four a second; long after the backlog had cleared it was still going through its list, announcing items already split, so convert's queue never emptied. Now `recover` looks each item up again just before splitting it, and leaves one started meanwhile; `split.reconciled` counts them (`split_meanwhile`). Its taking on of items left part way (`CHECKPOINT_STALLED`) works from a list too, so it does the same: `ItemCheckpoints.stillStalled` asks, just before, whether the item is still in progress and unwritten since the cutoff, and one finished or taken on meanwhile is left (`resumed_meanwhile`). Nothing was lost or supplanted before: convert took the announcements as copies. Tested by `FileConnectorApplicationTest.leavesAListedItemSplitMeanwhile` and `leavesAStalledItemFinishedMeanwhile`, and `ItemCheckpointsTest.tellsWhetherAnItemIsStillStalled`.

Revision 2026-12-12 (ik), built, after the user's "Yes, build 1–4" on chain of custody for distributing the pipeline software: `scripts/release-evidence.py` writes the release's SLSA v1 provenance (Build level 1, the workstation's builder ID: the repositories' commits, clean trees, pinned bases, tools and parameters) and OpenVEX from `docker/vuln-accepted.yaml`; `sign-release.sh` refuses a release from uncommitted source, attests the provenance to every image and signed file and each image's VEX to it, signs `vex.json`, and verifies them all. HARDENING.md §2.4's admission policy requires the provenance too; each kit README's "Verify what you received" shows how; [CHAIN-OF-CUSTODY.md](security/CHAIN-OF-CUSTODY.md) (D22) maps each link to SSDF, NIST SP 800-53 and the rules buyers answer to. Level 3, source protections and a store of releases wait on the production pipeline (KNOWN-GAPS §3).

Revision 2026-12-12 (il), after the user's "Fix both" on the chain of custody's WSTL sets: `sign-release.sh` builds each standards set from the mapping repository whose commit the provenance names, and refuses a release unless it is the same bytes as the set installed in the local Maven repository, which the transformer was tested with (the mapping build is reproducible). [CHAIN-OF-CUSTODY.md](security/CHAIN-OF-CUSTODY.md) §8 says what the chain covers: the vendor's code, standards sets and kit templates, not a set the buyer makes with the kit, whose custody and signing key are the buyer's. §9, and VENDOR-COMMITMENTS.md §1.5, state that protecting how the software is made (source, dependencies, build, keys, response to compromise) against supply-chain attack is the vendor's responsibility; what isn't yet in place is a KNOWN-GAPS §3 row.

Revision 2026-12-13 (im), step 1 of the week's plan, after the user's "Yes, start step 1": rule IDs. The Whistle runtime's `check::ruleError` and `check::ruleWarning` take a rule ID first (capitals, digits, hyphens, such as `DATE-1`, at most 40 characters, checked so it can't carry a value); `Issue` carries it, `check::guard`'s failures have `WSTL-GUARD`, quickrun's issues JSON and the replay's answer give it. `RuleCatalogue` (runtime) reads a set's `rules.json` (each ID's severities, summary, spec, retired) and checks it against the set's WSTL. Every check of the US Core set is named (167 rules, an area and a number; helpers take their caller's ID), its 870 baseline issues unchanged but for the ID, no Bundle changed; the kit's helpers are `KIT-1` to `KIT-5`, the template ships `rules.json`, and the kit's `check` packs it and fails `rules.disagree`. Step 2 (the stage keeping warnings by rule ID) builds on it.

Revision 2026-12-13 (in), step 2 of the week's plan, after the user's "Start step 2": the stage keeps each record's issues. Every stage's `records` table gains `issues` and `issue_count` (added to an existing table as the others were): each issue its severity, the rule ID of the check and its line and column in the item, as text of capitals, digits, hyphens and numbers only (`w DATE-1 955:41;e PATIENT-5 14:9`, `RecordIssue`), never the check's message, at most 256 kept, all counted. `RecordTransform.Result.Made` and `Failed` carry the step's issues placed in the record; the record stage moves them to the item by the record's origin, as it does an error's place, and writes them on the row; `CommittedRecords.Row` reads them back. The transform stage gives a mapped record's warnings, and a failed one's with the error that stopped it (in the order raised, as report mode lists them up to the first error: `MappingTransformTest` checks all 25 test documents against the set's baseline). `record.failed` audit events carry the failing check's `sdh.rule`; the new counter `sdh.records.issues` counts issues by stage, rule and severity. Read coverage counts them by rule, and `set-coverage --against` compares them, so a copy must raise what the item raised to match: this closes the weakness §13.17 of DEBUG-ACCESS.md found, a copy without a value-form fault matching one with it. Not yet: the producer's result and failure report (step 4), CSV field positions (step 3).

Revision 2026-12-13 (io), step 3 of the week's plan, after the user's "Start Step 3": a CSV check's failure at its field's line and column. The plan was for the stage to find the field in the record's bytes, but the transform stage has only the converted JSON, so a field's place is kept where `ccda/2` keeps an element's: the convert stage makes `csv-row/2`, `{"fields":[…],"#line":[…],"#col":[…]}`, each field's start counted as `LineCounter` counts (the header line counted when it is in front), and no longer makes `csv-row/1` (§6.4; no production CSV set existed). The runtime gains `check::place(where, line, column)`, and the kit `kit::Field(row, i)` and `kit::At(row, i, name)`, which the CSV template uses for every column, so an issue is stored at the field's place in the file through the stage's existing translation (DESIGN.md (in)). `tables::coding`'s error for a code not in its table names the built-in rule `WSTL-TABLE`, which a catalogue lists when its set uses tables, as `WSTL-GUARD` for guards. Read coverage and the kit's coverage set the positions aside as they do `ccda/2`'s; `kit.json`'s `unmapped` still names a headerless column `[6]`. Tests: `FlatConvertersTest.csvRowBecomesItsFieldsByPositionWithWhereEachStarts`, `TemplatesTest.csvIssuesAreAtTheirFields`, `RuleCatalogueTest`, `TablesPluginTest`. Not yet: the producer report's "row starting at line N" fallback (step 4).

Revision 2026-12-13 (ip), part 4a of the producer failure report (STAGES.md §15.9), after the user's "Write the plan and start step 4a": `decline` names whose a failure is to fix, `--category` `producer`, `set`, `pipeline` or `other` (`DeclineCategory`), required, kept in the clear on the failure (`reason_category`) and its event and audited as `sdh.category`; a reopen clears it. The fail store keeps the rule ID of the check that failed a record (`error_rule`, from the stage's output, `StageOutput.errorRule`, and a failed correction's or retry's, `CorrectionStore.Outcome.rule`), audited on `failure.failed`. `failures` shows both and lists by `--state` and `--category`, as `GET /failures?state=&category=` does. Failures from before have no rule and no category. Tests: `FailureCommandsTest.declinesOnlyWithACategory`, `declinesAndReopensAFailureWithItsReason`, `listsTheOpenFailures`, `ControlActionsTest.carriesOutAnActionOncePerKey`.

Revision 2026-12-13 (iq), part 4b of the producer failure report (STAGES.md §15.9), after the user's "Committed. Start 4b.": a producer names the earlier document a resent document corrects by the pipeline's own name for it, `<itemId>:<seq>`, at every intake (§5.3.8: the push `Replaces` header, the marker file, now also a line per document, the table property, the queue `sdh_replaces` property). Landing keeps the documents' links in `record_replaces`; split gives each record its link and every stage carries it. A stage supersedes the earlier document's failure, by `RESEND`, when the resend passes it, and links a resend that fails (`resend_of`); a whole item resent supersedes the earlier item's failures at a stage once it completes there with none of its own. `RESEND` and `AGREEMENT` count as resolving. Built and unit-tested; not yet run on the sandbox or AWS.

Revision 2026-12-14 (jc), after the user's "Yes" to archiving the audit journal in WORM storage, store chosen by Added the same day, from the NIST and ONC review of the design: **AU-5** (a failure of audit storage is alerted on): `AuditArchiver.lagSeconds` (the oldest uncopied entry's age, or the time since the last pass that succeeded) as the gauge `sdh.audit.archive_lag`, and the reference rule `SdhAuditArchiveBehind` (page, over 10 minutes for 5; its `promtool` case written, not yet run); and **an audit report for one individual** (ONC 45 CFR 170.315(d)(3), ASTM E2147): `audit-find`, given a sealing key and the item and record IDs `patients` found, gives every journal event naming them (`AuditTrail.find`, a JSON match on `sdh.item_id` and `sdh.record_id` over a span), and with `--archive` those only the archive keeps (`AuditArchive.scan`, 31 days a run), sealed to the key, permission `phi.export`, CLI only for now. Events still name no patient; the report joins them through the lookup. Tests: `AuditArchiveTest.findsTheEventsAboutAnItemInTheJournalAndTheArchive` and `measuresHowFarTheArchiveIsBehind`, `OperationsTest.auditFindReadsAKeyThenItemAndRecordIds`. Tested the same day with a new harness scenario, `audit` (`AuditArchiveScenario`, after `failover`): every stage's journal archived and checked by `/audit/verify?archive=true`; `audit-find` (control API `POST /audit/find`, sealed) gave the item's events (27–39), each the journal's entry by hash, from the journal and again with the archive, no more and no fewer; the archive caught up after the store was cut off for 40 s; and, on Testcontainers only (`Target.hideAuditChain`), a chain deleted whole from the database (an abandoned one, its pod gone, wholly archived) was reported `CHAIN_DELETED` as a change, then put back. Testcontainers: pass, SeaweedFS taking a bucket with Object Lock; sandbox (archive on SeaweedFS with each stage's own key, unlocked; the harness's audit bucket removed with it at `harness-down`): pass, `sdh.audit.archive_lag` in its Prometheus from all three stages, at most 14 s (sent each minute, so the 40-s cut fell between readings); `promtool` (3.15.0) passes all ten rules and the new rule's test. Found: a new or reset database beside an archive that can't be emptied reports every older chain as deleted, which the PoC's `reset` and each AWS harness run will do, and a buyer's restore to T does for chains after T (HIPAA-OPERATIONS §7 now says to expect and record them); the PoC's and AWS harness's archive prefix per database is owed.
the buyer: **the audit archive** (§12.3; HIPAA-OPERATIONS.md §3.4). The journal in Postgres stays the first,
transactional record; every entry is now also copied, with its hash and seal, to an object store the buyer chooses
from those the stages support (S3 and S3-compatible such as SeaweedFS, GCS, ADLS), through the same Iceberg file IO
(`AuditArchive`), and locked by the store. Writing straight to the store instead was rejected: a PUT an event is too
slow for the stages' rate, can't commit with the work it records, and verification and the refusal of operator
commands without a journal rest on the database. **The archiver** (`AuditArchiver`) runs in every stage and control
process (not operator commands): each minute it claims chains with uncopied entries by a row of their own in
`sdh_audit_archived` (`FOR UPDATE SKIP LOCKED`, so the journal's writer is never held), writes each new run as one
object (at most 20,000 entries, `<day>/<chain>/<from>-<to>.jsonl.gz`), and notes it only once written; a failure
writes the run again, longer, which reading prefers. Failures are logged (`audit.archive_failed`), not audited, so the
archive never archives itself. **Verify** gains `--archive` (`AuditTrail.verify(..., archive)`): each copied entry
must match the journal's (`ARCHIVE_MISMATCH`), the copies must reach what the journal notes as copied
(`ARCHIVE_MISSING`) and not past its end (`ARCHIVE_AHEAD`), a chain in the archive and not in the journal, unless a
prune removed it, is `CHAIN_DELETED`, and uncopied entries older than `--stale` are a warning (`UNARCHIVED_TAIL`).
Chains and their copies are streamed, never held whole. **Prune** refuses chains not wholly copied and notes itself
in the archive (`prunes/`) first. **The hipaa profile** refuses a stage without an archive (`audit-archive`), and, as
the archive opens, one whose store doesn't say it locks what is written (`audit-archive-lock`, `ArchiveLock`: S3
Object Lock with a default retention, a locked GCS retention policy; Azure can't be asked, so it is waived with a
reason). The reference Terraform gains an `audit` bucket, Object Lock COMPLIANCE for `audit_archive_retention_days`
(six years), the stages' roles write and read it, never delete; the PoC's persistent layer gains one in GOVERNANCE
mode for a day (not applied yet). Tests: `AuditArchiveTest` (copies all and verifies, an entry rewritten after
copying, a chain deleted whole, copies deleted from the archive, uncopied entries, a prune waiting for the copies),
`ArchiveLockGuardTest`, `ComplianceRulesTest.theAuditJournalMustBeArchived`. Not yet run on the sandbox or AWS.

Revision 2026-12-26 (kw), built: **the gold check knows what the stage adds, checks the labels and tries an unrestricted
reader,** from a review of the AWS session's plan (AWS-SESSION-PLAN.md §2.1). `GoldCheck` compared each bundle's
resources with mapping's baseline, which has none of the Provenance, Organization and Device the transform stage has
added since 2026-12-06, so it would have failed every bundle; no load had run it since. They are set aside first
(`GoldBundles.ofTheSet`, told by the Provenance's output-place extension), and left out of the bundles given to the HL7
validator, which knows none of their extensions and loads a later US Core for PDex's; their own test,
`ProvenanceConformanceTest`, validates them. Its `lockbox` step also holds each bundle given whole to the Part 2
facility's labels (`LABEL_FACILITY`: on its documents, on no other's, and a failure if none is seen) and tries one
`unrestricted()` reader, which must be refused ((kv)). The `read` step can take a share of the keys (`SDH_GOLD_SHARE`),
as it can't read a large load in its Job's 90 minutes, and both say how far they are. `lockbox.sh audit` holds each
stage's audit journal to its archive, and `lockbox.sh feed` waits for a file to be `taken` or `refused`: seen while
`taking`, it was reported as failed (found on the sandbox, 2026-12-27). Tests: `GoldBundlesTest` (6), on what the
stage's own code makes of mapping's documents. On the sandbox the labels step first failed 16 of 18 documents, all
landed before 2026-12-24 with the handling code set until (ku), `NORDSCLCDS`: gold keeps the labels it was made with,
and a corrected setting doesn't reach it without a reprocess. `LABEL_SINCE` leaves such documents out, counted; AWS
doesn't set it, as its loads start from a reset.

Revision 2026-12-30 (ma), after the user's "Start OB5": **the soak's tools** (OB5 of
[OBSERVABILITY-REVIEW.md](OBSERVABILITY-REVIEW.md) §5.5; how to use them, SOAK-TESTS.md §3). No stage's code changes.
`scripts/soak.py` feeds at a steady rate, samples everything every 5 minutes by asking Postgres, Kafka, the store and the
pods themselves, kills a stage's pod now and then, and judges the run. It says "not judged" where a run was too short
to tell. `scripts/soak.sh` shortens the clocks and puts them back. Tried for 90 minutes: nothing lost.

`scripts/sandbox.sh` is now one group that bash reads whole before it runs any of it: an edit during an `up` had run its
`delete` and lost the sandbox. The shared services are bound to the control-plane node, where a new cluster hadn't put
their volumes, and the gold check gives its reader the grants it needs.

Revision 2026-12-30 (lz), after the user's "Committed, start OB4": **alerts, traces and telemetry tried on the running
sandbox** (OB4 of [OBSERVABILITY-REVIEW.md](OBSERVABILITY-REVIEW.md) §5.4). `scripts/sandbox.sh observability-check` causes
each fault, runs the real alert programs beside the pipeline, and undoes everything. It found three faults:

- **An archive that had never worked read as up to date.** `AuditArchiver` measured its lag from the last pass that
  succeeded, and showed 0 without one. It now counts from its start, and measures again after a failed pass.
- **A start refused over compliance settings never reached the collector:** the process ended before telemetry began, so
  `SdhStartRefused` could not fire. `RefusedStart` sends those events alone, for 5 seconds at most. It sends nothing if the
  refused setting is the collector's own or one of `sdh.compliance.*`, as the address may be what was refused. The
  journal isn't written: the process may not touch its stores.
- **`SdhTelemetryMissing` fired for the collector's own metrics,** which have no pipeline. It now needs one.

The dashboard's open failures were summed over pods that each report the whole stage: now the highest of a stage's pods.
Left as it is, and in KNOWN-GAPS.md: a signed-in caller refused for a path outside the API isn't audited.

Revision 2026-12-30 (ly), after the user's "Committed, start OB3": **security alerts, and alerts delivered** (OB3 of
[OBSERVABILITY-REVIEW.md](OBSERVABILITY-REVIEW.md), V5 and V6). No stage's code changes.

- **`loki-security-rules.yaml`: 16 rules on the audit events.** They match the line, which is the event's name, not Loki's
  copy of `event_name`, which depends on its version. No alert carries a field's value, an operator's name included.
- **Only what can't wait for the daily review has a rule.** Waivers are audited at every start of every pod, so they have none.
- **`alertmanager.yml`:** `page`, `warn` and `heartbeat` to a receiver each, addresses from files. The default route is
  `warn`, so an alert with another severity isn't lost. Two causes and an expiry hold back what follows from them;
  `AlertDeliveryTest` keeps security alerts out of that.
- **`SdhWatchdog`,** always firing, is the one alert that shows when alerting itself has stopped.
- **`alert-delivery-check.py`** runs the real Loki, Prometheus and Alertmanager on loopback ports. Each rule fired and
  reached its receiver only, and events just short of each raised nothing (Loki 3.7.8, Prometheus 3.15.0, Alertmanager
  0.35.1).

Revision 2026-12-30 (lx), after the user's "Committed, start OB2": **one trace a document, landing to gold** (OB2 of
[OBSERVABILITY-REVIEW.md](OBSERVABILITY-REVIEW.md), V3).

- **The trace ID is the item's ID.** `Telemetry.itemSpan` starts a root span and `ItemTraceIds`, the SDK's ID generator,
  gives it the item's 128 bits. No message carries a trace header, so the signed messages are unchanged and work found
  by the reconciler or tried again joins the trace. Each stage's root has no parent: one would have had to be invented.
- **`ItemTraceSampler` replaces Boot's ratio sampler.** That one reads the ID's last 64 bits as random, but a UUID's
  first two there are fixed: under a share of 0.5 it kept no item. The new one leaves them out, and is parent-based.
- **Record stages** (`ItemTraces`, in `StageWorker`): for each item a batch touches, one root, `<stage>.item`, and at most
  three spans beneath. Never one a record, so a CSV of many rows doesn't make a trace no store can hold. They are made
  when the batch ends, from times noted.
- **Landing:** each item of a group has a `land.item` in its own trace, linked to `land.group`.
- **`AllowListSpanExporter` now drops a status's description too,** which is free text; nothing of ours set one.
- **Measured:** 17 µs of CPU and 1.3 KB an item a stage, four spans, exported one at a time.

Revision 2026-12-30 (lw), after the user's "Agree, start OB1": **alerts that don't go quiet while the fault goes on**
(OB1 of [OBSERVABILITY-REVIEW.md](OBSERVABILITY-REVIEW.md), whose V1 to V8 are decided as recommended).

- **Metrics:** `sdh.duties.runs` by `sdh.result` (`ok`, `failed`, `skipped`, each started at 0);
  `sdh.audit.journal_lag`, from the time the oldest unwritten entry was taken up; `sdh.stage.input_up`, the readiness
  check's answer about the broker; `sdh.expiry.remaining` (`Expiries`), for listeners' certificates and trusted CAs,
  the collector's CAs, revocation lists and the message key's overlap. What is watched is what the process loaded.
- **Rules, 22 to 31:** nine new, and `SdhTelemetryMissing` and `SdhNoProgress` look back 3 days. `SdhPipelineStopped`
  compares what landed with what was stored or failed; it refers to its own firing state, so it doesn't clear when
  documents stop arriving. A new series above 0 counts as progress, since `sdh.records.stored` isn't started at 0.
- **Why `SdhStageDown` reads the duties' counter:** a stage's control pod has the same job name, so `target_info` goes on
  while the workers are gone. Only pods that do the stage's work send the duties' counts.
- **Kept as it was:** no log line is exported. A failure worth an alert gets a metric.

Revision 2026-12-30 (lv), after the user's "Committed, start review": **observability reviewed before the soak,**
in [OBSERVABILITY-REVIEW.md](OBSERVABILITY-REVIEW.md) (D29). No code changed. The metrics are broad; the alerts are weak
where something stops altogether or keeps failing: `SdhTelemetryMissing` clears after an hour with the stage still
down, a pipeline stopped as a whole raises nothing for push and queue intakes, a duty whose every run fails counts as
running, and an audit journal that can't be written says so only in the pod's log. Choices V1 to V8 and build steps OB1
to OB5 were put to the user.

Revision 2026-12-30 (lu), after the user's "Committed, start CP4": **a CSV feed's privacy tried end to end** (CP4 of
CSV-PRIVACY.md, its §9), by the new `scripts/sandbox.sh csv-privacy-check`; the onboarding guide, the buyer's options
and the privacy runbook finished with what a CSV sender must settle and how to try it. The gold check prints what came
of each record named in `CHECK_ROWS`. **It found two faults in the lockbox, both fixed.** (1) `sdh_restricted_record`'s
key was the restriction, its version, the record ID and the generation. A record's ID comes from its content, so a row
or document that comes in two items has one ID, and the second item's row was dropped (`ON CONFLICT DO NOTHING`):
`RestrictedRecords`, which asks by item, let operators see it, and a purge of the first item deleted the only row, after
which `QueueReader`, which asks by record ID, would have given the second. The key now has the item and number too
(`sdh_restricted_record_copy`), changed at the transform stage's start; restrictions are matched again after the upgrade
(UPGRADES.md §3.31). (2) `QueueReader.operatorView()` held back a record its source blocked, which its callers didn't
expect: `lineage` answered `500`, and `patients` and a retry would have failed on one. It now reads them, and
`LockboxAdmin.refuseHeld` asks `sourceBlocked` of the stage's rows first, whatever grant the operator holds;
`find-items` leaves them out, counted. **Not changed:** a CSV row's own block isn't known before transform, so split and
convert show it under a debug grant (P6).

**The checks run beside it on the C-CDA pipeline found two more, both fixed.** (3) **A whole record could be refused as
damaged.** The gold check met `ChunkIntegrityException` on one of 6,090 records, made on 2026-12-28 and made again when
that day's test put the registries back ((le)). A gold record's ID leaves out the Provenance the stage adds, whose
`recorded` is written without its fraction when that is `.000`, so about one pair of copies in 500
should differ in length (worked out from the code; the record read whole once fixed, but its lengths weren't looked at).
`RecordInputStream` took the first row it met for the message's copy, and refused it by its length. That needs a scan,
which a reader falls back to once compaction has replaced the message's file. It now starts at the first row that matches
the message, and refuses a record only if no copy does. Nothing stored was damaged, and nothing was read wrongly: the
reader stopped. (4) **An alert missed what a pod counted in its first minute.** The counters the alerts watch start at 0
((kl)), but the 0 was exported only after the first interval, by when it could be 1, and `increase` doesn't see a
series' first value. `FirstMetricsExport` sends the zeros before a pod takes work; it waits for no collector. Counters
that the duties start later, with their own schedules, aren't covered by it.

Revision 2026-12-30 (lt), after the user's "Committed, start CP3": **a record no restriction could find is no longer
stored with nothing said** (CP3 of CSV-PRIVACY.md, P2 in service). A set's manifest may say `"patients"`: `identified`,
every record it makes is about Patients who each have an identifier with its system, or `none`, it may make no Patient.
The transform stage looks at every Patient of what the set made, at any depth, as the patient index does
(`FindablePatients`). If one can't be found, or there is none, a record of an `identified` set fails with the new
`TRANSFORM_PATIENT_UNIDENTIFIED`. Any other set's record is stored as before with a warning of the stage's own rule,
`SDH-PATIENT`, on its row, unless the set says `none` and made no Patient. No new metric or column:
`sdh.records.issues` counts the warning, and `SdhPatientsUnfindable` alerts on it. The producer's report and a
debugger's replay say the same. The set kit's template says `identified`, and its check refuses a manifest that
disagrees with `kit.json` (`privacy.patients_undeclared`), using the stage's own test. **The US Core C-CDA set says
nothing**, as P2 decided: its own rules already fail a Patient with no usable identifier (`IDENTIFIER-2`), except one
whose id has a nullFlavor (`IDENTIFIER-1`), which is now warned of. **Not covered:** records stored before this release
aren't looked at.

Revision 2026-12-30 (ls), after the user's "Committed, start CP2": **a CSV file with another header is refused whole** (CP2
of CSV-PRIVACY.md, P1). A new split option, `csv.columns`, gives the names a file's header must have, exactly and in
order, always separated by commas. `CsvSplitter` checks it before the first row, so no row is stored; the item fails with
`PARSE_CSV_COLUMNS`, quoting nothing, since the first line of a file without a header is a person's row. Without
`csv.header` the option is refused at start. The HIPAA profile asks for it (`csv-columns`, waivable) where files have a
header. The set kit works it out from its cases' headers, prints it in the report and in `verify`, and refuses cases whose
columns are in different places (`case.columns_differ`), which also corrects coverage naming every case's columns by the
last one's header. The sandbox's CSV pipeline uses it. **Not covered:** the header isn't kept with a record, so rows split
before a change and mapped after it, from the queue or in a reprocess, are read by the new set's places (UPGRADES.md
§3.29).

Revision 2026-12-30 (lr), after the user's "Agree, start the kit": **the set kit checks a CSV set's privacy** (CP1 of
CSV-PRIVACY.md; P1 to P7 decided as recommended). `kit.json` gains a required `privacy` part: the column, or why there
is none, for the patient, each kind of label and the facility, what an empty cell means, and who decided. A new check
step, `7 privacy` (`PrivacyCheck`), tries it on the cases by emptying each named cell and mapping again; validation is
now step 8 and the pack 9. Facilities are told by the stage's own `FacilityRule`. **Beyond P5,** an empty facility cell
must be decided too, since such a row silently gets the feed's labels only. The CSV template gains `kit::Handling`
(`KIT-9`), its codes compared with `LabelCodes.handlings()` (new). The guide has a privacy chapter (section 9, so 9 to
14 became 10 to 15). The sandbox's `csv-labels` set is made with a decision and a case that fills its label columns. A
column the sender moves later is still not caught (CP2), nor is a record in service whose patient can't be found (CP3).

Revision 2026-12-29 (lq), after the user's "Committed, start review": **the CSV privacy review**, promised in (ke):
[CSV-PRIVACY.md](CSV-PRIVACY.md) (D28). No code changed. After mapping, a CSV record is protected as a C-CDA record is;
before it, four mistakes reach gold with nothing said. Three were shown with the real set kit on made-up rows: a
column added by the sender lost a row's `42CFRPart2` label with no error; sets making a Patient with no identifier, or
one with no `system`, passed the check (without the HL7 validator); a `blocked` column named as unmapped passed. The
fourth, an empty label cell read as no label, is by design. Choices P1 to P7 and steps CP1 to CP4 await the user.
Meanwhile PRIVACY-OPTIONS.md §7 lists what to check by hand, and KNOWN-GAPS.md's two rows are brought up to date.

Revision 2026-12-29 (lp), after the user's "Committed, start step 5": **the buyer's documents for the data boundary** (DB5
of security/DATA-BOUNDARY.md §6.3), which completes its build.
- **The guide:** [security/DATA-BOUNDARY-GUIDE.md](security/DATA-BOUNDARY-GUIDE.md) (D27): who does what (buyer, product,
  vendor), deciding the boundary, every place the data goes and which the product can't see, setting it, checking it,
  crossings, people, producers and readers, and keeping it. DATA-BOUNDARY.md stays the draft for counsel.
- **Steps added:** ENVIRONMENT-SETUP.md (phase 0, 1, 5, 9 and 10, gate 5), INSTALL-AWS.md (§0.2, §5.1, §5.4),
  INTAKE-ONBOARDING.md (a sender outside), NETWORK.md, DATA-FLOWS.md, and the recurring duties (HIPAA-OPERATIONS.md §1.1).
- **Open, for the product's owner and counsel:** the countries the vendor's people work from (VENDOR-COMMITMENTS.md V15).
  The two draft agreements have a place for it.
- **Test:** `DataBoundaryGuideTest` puts the guide's settings in the reference's, stage and control API together: they
  pass in Canada, are refused in Ohio, and the example crossing lets a collector outside pass. No code changed.
- **Not tried:** a buyer following the guide; the AWS steps (AWS-SESSION-PLAN.md §11.4).

Revision 2026-12-29 (lo), after the user's "Committed, start step 4": **where control API calls come from is recorded and
can be limited, and grants and exports state where the person is** (DB4 of security/DATA-BOUNDARY.md §6.3).
- **Origin:** a filter ahead of the sign-in keeps each call's `CallOrigin`: the connection's address, or, when that is in
  `sdh.control.trusted-proxies`, the last address of `X-Forwarded-For` that isn't a named proxy's. A proxy that names
  itself was called from inside itself (a port-forward), and nothing before that is believed. What isn't an address
  is `unknown`, and in no network. It is in every `control.` event of a call, and in `control.unauthenticated`.
- **The fault found on the way:** on Kubernetes Spring Boot believes that header from any private address by itself.
  `ControlWebSwitch` now holds `server.forward-headers-strategy` at `none`, ahead of every other setting.
- **Networks:** `sdh.control.allowed-networks`, off unless set: `403 network-not-allowed` and
  `control.network_refused`. The probe port is left out.
- **Stated locations:** `StatedLocation`, checked as a command's arguments are bound, so the API and the CLI refuse
  alike: `granteeLocation` for a debug grant and `recipientLocation` for a tier 0x export, required once a boundary is
  set, with `locationBasis` outside it. Audited; a grant keeps its own in four columns (`postgres-relayout.sql`,
  UPGRADES.md §3.27).
- **The console's line** cut four characters from every attribute's name, for `sdh.`; it now leaves a name without
  that prefix whole. The journal and OTLP always had it whole.
- **Tests:** `CallOriginTest` 5, `FieldsTest` +1, `StatedLocationTest` 3, `ControlServerTest` +2 (the header with
  Spring's Kubernetes behaviour on: believed without the fix, ignored with it), and the debug case, sealed export and
  web switch tests.
- **Tried on the sandbox** (2026-12-29), the transform stage's control API behind Envoy Gateway, each call with a forged
  `X-Forwarded-For`. No proxy named: the gateway's address was audited. The gateway named: the laptop's own, the
  gateway's beside it. By a port-forward into the gateway: the forged address was believed at first, which is why a
  proxy that names itself now ends the search; then the gateway's. From outside the allowed networks: `403`. With a
  boundary of `CA`: a grant or export with no location, and a grant outside with no basis, were `400`; one in `US` with
  its basis was kept, seen by its approver, and audited.
- **Not tried:** AWS, and a load balancer in front of the gateway.

Revision 2026-12-29 (ln), after the user's "Committed, start step 3": **any stage reports where the pipeline's data is,
and stages with different boundaries are found** (DB3 of security/DATA-BOUNDARY.md §6.3).
- **Kept:** `LocationRecorder`, on a platform thread in every stage and control API, writes the process's boundary and
  destinations, as the guard or the daily check last found them, to `sdh_data_location` in the shared control schema
  (`LocationLedger`): at its start and every 5 minutes. A database that fails, or a table not laid out, is logged and
  stops nothing.
- **Compared:** the boundaries of the processes seen within the hour, in any order of their values, none counting as
  one: `compliance.boundaries_differ`, and the gauge `sdh.compliance.boundaries` for `SdhDataBoundariesDiffer` (an hour).
- **Reported:** `locations`, `GET /locations` (`pipeline.view`), and in the support bundle, with the stages not running
  and what the product can't see. Without the shared schema, one process's settings only, said so.
- **Layout:** the table is in `postgres-layout.sql`; a database laid out before needs `postgres-relayout.sql`
  (UPGRADES.md §3.26).
- **Tried on the sandbox** (2026-12-29): `locations` at split listed all four stages. With a boundary set at split alone,
  split audited the difference as it started, and the other stages' gauges rose within their 5 minutes; taken away, they
  agreed again. The harness's `support` scenario read `GET /locations` at every stage's control API. The alert rules'
  tests passed. `StageRolesIT`: each stage's own login writes and reads the table `postgres-relayout.sql` adds, and
  can't delete from it or make it. Its database is now kept in memory.
- **Not tried:** AWS, where the report would show what a provider told; the sandbox's store can't be asked.

Revision 2026-12-29 (lm), after the user's "Committed, start step 2": **a stage asks its cloud provider where its
buckets, keys and their copies are** (DB2 of security/DATA-BOUNDARY.md §6.3).
- **Asked:** `ProviderLocations` asks S3 (`HeadBucket`, `GetBucketReplication`), S3 Control for an access point's
  buckets, AWS KMS (`DescribeKey`) and Google Cloud Storage. What it says replaces what the settings tell, and each
  copy is a destination of its own. Only with a boundary set, and only once the settings alone pass.
- **Not answered is refused** under `data-location`, unless declared or waived. Each call has 15 seconds.
- **Daily:** `LocationWatch`, on a platform thread, asks again (`sdh.compliance.location-interval`), audits
  `compliance.location_changed`, and sends the gauge `sdh.compliance.locations` for two alerts. It never stops the stage.
- **Several crossings may name one destination,** one for each place its copies are in.
- **Rights:** `s3:GetReplicationConfiguration` and `kms:DescribeKey`, in the reference Terraform and the PoC's. The
  reference key policies named no `DescribeKey`: with a boundary, every stage deployed from them would have been refused.
- **`compliance` still answers from the settings alone:** showing what the provider said is DB3.
- **Tried against AWS** (2026-12-29, read-only, no cluster): the split stage's own distribution on a laptop, with the
  PoC's settings, buckets and keys. A boundary of `CA` refused them, `US` let them through, a region set wrongly beside
  the buckets was found out, and without credentials each bucket and key was refused as not told of.
- **On the sandbox,** where nothing can be asked (its store isn't AWS): the split stage ran with a boundary and a watch
  each minute, both gauges read 0, 12 documents went through, and the alert rules' tests passed.
- **Not tried:** a real replica, a multi-Region key, an access point or Google Cloud (tests with stand-ins only), a
  stage in the cluster with its own role, and a change found by the daily check on a running stage.

Revision 2026-12-29 (ll), after the user's "Build step 1": **a pipeline can be told where its data may be** (DB1 of
security/DATA-BOUNDARY.md §6.3).
- **Settings:** `sdh.compliance.boundary` (cloud regions and countries), `.locations` (what the settings can't tell) and
  `.crossings` (what may be outside, with its basis). `DataBoundary` finds every destination by its setting's value, as
  the profile's endpoints are found, so a setting added later is checked too.
- **Checks:** `data-boundary` (outside; never waived, only named as a crossing) and `data-location` (not known;
  waivable). Both apply under every profile where a boundary is set. Unset, nothing is refused.
- **Where a region is:** `cloud-regions.txt`, from the AWS SDK's own list and Google's and Azure's published ones.
  `CloudRegionsTest` fails when an SDK update brings an AWS region that isn't in it; Google's and Azure's are kept by
  hand. A newer region can be declared.
- **Audit:** `compliance.boundary` and `compliance.crossing` at each start; `compliance` answers the boundary.
- **The recovery guidance** (HIPAA-OPERATIONS.md §7, §7.3) now says to choose the recovery region inside the boundary.
- **On the sandbox** (2026-12-29), the split stage running with a boundary: one of the US with the cluster in Canada, and
  one with nothing declared, each kept its pod from starting, naming the 12 settings. With Canada declared and the
  collector named as a crossing to the US it started, audited both events, answered `compliance` with the boundary, and
  the 12 sample documents went through every stage. Not yet on AWS.

Revision 2026-12-29 (lk), after the user's "Fix both": **a stage can no longer freeze on virtual threads**, and a signed
accounting report is checked without reading the archive.
- **The fault** (AWS-SESSION-PLAN.md §11.2): transform's duties pod did nothing for 23 minutes after a start, with no
  error. A virtual thread holds its carrier while a class is initialized, whether it initializes it or waits for it,
  and a pod has as many carriers as CPUs. Both of a two-CPU pod's were held, one waiting for the application jar's
  lock, whose holder waited for a virtual thread with no carrier to run on. (dk) had met the same in Parquet's codecs,
  and loaded those classes beforehand.
- **The fix:** the six places that worked on virtual threads (the reconciler's scan, gold's files, split's batches,
  landing's reads, its messages' sealing and its finishing at the source) use platform threads (`WorkThreads`), as many
  at once as before. Loading more classes beforehand would hold only until a library changed, and more carriers
  (`jdk.virtualThreadScheduler.parallelism`) only make it rarer. No setting is needed. `WorkThreadsTest` runs the scan
  in a JVM whose only carrier is held for good: it never ended before, and ends now; and it fails if a stage's code
  starts a virtual thread again. (dk)'s loading stays, for a reader of the library that uses virtual threads itself.
- **An alert, `SdhDutiesStopped`** (warn): `sdh.duties.runs`, new, counts each run of `claim_sweep`, `reconcile` and
  `maintenance` that ends, a failed one too, and the alert fires when none of a duty has for over an hour. Every pod
  that may do the first two sends them from 0, so a pod stuck before its first run ends, or that can't send its
  metrics, as this one couldn't, is noticed. It says nothing of a run that fails each time, which is logged.
- **`accounting-verify`**, at the landing node: a closed period's signed report, amendments and acknowledgement are
  read from the audit archive with the node's role, and checked with a public key the caller gives.
  `close-drill.sh close` had downloaded the report as the deployer, whose policy denies decryption on purpose, so on
  AWS the signature went unchecked. It runs this command now.
- **On the sandbox:** `close-drill-check` passed, the report's signature checked by the landing node; the alert rules'
  tests passed (promtool), and all four stages sent the new counter. Not yet on AWS.

Revision 2026-12-29 (lj), after the user's "Fix them first": two faults left from the AWS sessions of 2026-12-27, and one
the tests found.
- **A restriction's second pass no longer waits an hour** (LOCKBOX.md §6.3). It waited one `sdh.maintenance.interval`
  after the first, as a time longer than any batch; not, as first thought, for transform's maintenance to end (the
  AWS logs: 3 min 1 s apart at an interval of 3 minutes). It now runs once every record claimed by a minute after the
  first pass started is stored or taken over by another worker (`stage_record.claimed_at`, new;
  `StageRegistry.claimedBy`), so with nothing slow, a minute or two after the first. The interval stays as the
  longest wait. A claim without the time, from the release before, counts as an old one.
- **An operator command that could stop its stage is refused** (`MemoryRoom`). `accounting` only reads the counts, but
  it is a second JVM in the stage's container: 190 MiB at its peak, measured, beside a landing node that has been
  seen at 828 MiB of its 1 GiB, and Kubernetes ends the whole container when its limit is passed. With less than 192
  MiB free once its JVM is up, a command now says so, does nothing, and names the control API or a pod of its own.
  That is a floor: a command that scans records can need more. The PoC's load test and drills run theirs in a pod of
  their own (`lockbox.sh admin`).
- **An access log could leave out a corrected record, and a person.** Records found were told apart by item, number
  and generation; a correction keeps all three. So where one was about another patient, a log gave only one of the
  two, whichever file was read first, and after a reprocess an event listed one generation's record. They are now
  told apart by record ID too. Found by a test that failed one run in many, as its check couldn't tell the two apart.
- **On the sandbox:** with an interval of 10 minutes, two restrictions from the feed were `active` within 61 s of its
  file being taken. `accounting` was refused in a pod of 230 MiB, and answered in one of 512 MiB and beside an idle
  landing node. `close-drill-check`, `lockbox-check` and `access-log-check` (26 of 26) passed. Not yet on AWS, nor a
  restriction added while a load runs.

Revision 2026-12-28 (li), after the user's "Build it": **a span's log reads the registers only from the day its oldest
item landed** (AS4 of ACCESS-LOG-SPEED.md), not whole.

- **Not as proposed.** Reading newest first and stopping once each item is found would have left rows out: an item
  reprocessed later has rows on both days, and an item no register holds would still have had every day read. An item's
  ID is a UUIDv7, made as it landed, so none of its rows is older. `AccessLogView.Named` takes the oldest ID named, less a
  day for clocks that differ, and `AccessSubjects.named` reads every day from there on, in one scan.
- **IDs that aren't UUIDv7.** A run of the log (`access_log.produced`) has a random ID, and its rows are written just
  before its event, so the event's time stands for it. Any other such ID has the registers read whole, as before.
- **An event naming a record and its item covers that item's record.** Record IDs come from content, so an item sent
  again has the same ones, and the event was shown with the other items' records too: the same person, but records it
  wasn't about. They stand in now only if no register holds the item's own, and only then are the earlier days read,
  for those records. This holds for a patient's log too.

Tests: `AccessLogViewTest` (3 new, failing before): older files deleted and the log still whole, with a reprocess's rows;
a record sent twice, and one held only by an older item; a run of the log.

**A held result could be cut off as it was sent,** found by `access-log-check` on a span's log of 221 MB: `ControlResults.sweep`
deleted every result already claimed, and each control pod sweeps every 10 seconds, so the parts still to be sent went
missing. As a result is fetched once, it took a new request and approval. The same had been put down to memory in (lh).
Each part sent now renews `fetched_at`, and a claimed result is swept 10 minutes after the last (its pod stopped), so a
broken-off one stays, encrypted, up to 10 minutes. It held for any large held result, a break-glass restore's too. Test:
`ControlResultsTest.aSweepLeavesAResultBeingSent` (failing before).

Revision 2026-12-28 (lh), after the user's "Build the index": **the audit journal is indexed by item and by record**
(AS3 of ACCESS-LOG-SPEED.md), so that the access log and `audit-find` read only the events they are about.

- **`sdh_audit_event_item` and `sdh_audit_event_record`** (`AuditTables.lookups`), on the attributes' `sdh.item_id` and
  `sdh.record_id`. `AuditTrail.lookup` writes its query with the same expression (`AuditTables.value`), without which
  the database wouldn't use them.
- **They cover every event, not only those with the attribute.** Built first as partial indexes, they went unused for a
  real patient: Postgres keeps no usable statistics of a partial index's expression, so it took a few hundred IDs to match
  most of the journal and read it all. The first test asked for one ID and passed; it now asks for 400 of each.
- **An empty journal** gets them with its tables. **One with events** gets them after the pod has started (`AuditIndexes`,
  thread `sdh-audit-indexes`, a connection of its own let go at the end), `CONCURRENTLY`, so writes go on; then the
  table is analysed. One process builds at a time; the rest look again each minute. What a stopped build left invalid
  is dropped, under the lock a build holds, and built again. A failure is logged and tried again in 10 minutes.

**Measured 2026-12-28.** Locally, among a million events: 400 items and 400 records, 5,200 events, found in 19 ms, 1.7 s
without; built in 2.6 s; about 64 MB a million events. An event takes 28 us to write, 19 without. **On the sandbox** the
upgrade built them on journals with up to 190,000 events, in under a second each. Four loads of 300
documents, with, without, without, with: 2.91 documents a second with, 2.85 without (six of 400 with the partial
indexes: 3.75 and 3.71). Postgres's CPU an event came out a quarter higher in the four and 8% in the six, the loads
of one kind differing by as much. The 9 us an event measured locally would be under 1% of the 1.5 ms it took there. `access-log-check` passed (26 checks). A patient with 680 documents took 3.3 s and 1.1 s. The planner
still reads the time index where the span's events are few, as transform's were. Not run on AWS.

Tests: `AuditIndexesTest` (5): the lookup's plan with many IDs, an upgraded journal, an invalid index replaced, a build
under way left alone while events are written, and the background run.

Revision 2026-12-28 (lg), after the user's "Build and time it": **the access log's lookup reads its files at once, and small
files have no Bloom filter** (AS1 and AS2 of ACCESS-LOG-SPEED.md).

- **Filters only from 10,000 rows** (`IngestTables.filterOverrides`, `BLOOM_FILTER_MIN_ROWS`): in the writers of the
  access subject register and the patient index, and wherever maintenance, a purge or a re-key writes a table's files.
- **`IndexScan`** reads an index's files 32 at once (`StoreReads`, now in `core.storage`), at most 16 of them of 2 MiB or
  more, so that the row groups held come to 128 MiB. `AccessSubjects.find` and `named`, and `PatientIndex.find` (the
  `patients` command, the lockbox's passes) use it. Files' rows keep their order; a file that can't be read fails the
  lookup. A table with delete files, which the pipeline never writes, goes through Iceberg's own reader.
- **`AccessSubjects.openAll`** unwraps each data key once, 32 at once. `AccessLogView` opens what it found with it.
- **A sorted copy reads small files at once too** (`TableMaintenance.copySorted`, for every table): those whose rows take
  at most 2 MiB, so that files written before with a 1 MiB filter are among them. The rows held come to no more than the
  bin's, as before.
- Files are opened with their size from the table's metadata, which saves a request for it.

**On the sandbox, 2026-12-28,** one patient with 167 documents, after 2,000 were loaded: 23.3 s and 19.3 s as it was, among
about 2,400 files of 1 MB; 6.6 s and 4.4 s with this among the same files, the same 1,503 events; and 0.5 s twice once
split's maintenance had merged 2,425 files into 39, in 12 s. A new file is about 7.9 KB. `access-log-check` passed (26
checks). The sandbox's store answers in far less than S3's time, so AWS's gain isn't known until it is timed there.

Tests: `AccessSubjectsTest.onlyALargeFileHasABloomFilter`, `.findsAPatientAmongManyFiles`,
`TableMaintenanceTest.mergesAccessSubjectFilesWithAndWithoutFilters`.

Revision 2026-12-28 (lf), proposed, nothing built then, after the user's "Write the proposal": **a faster access log lookup**
([ACCESS-LOG-SPEED.md](ACCESS-LOG-SPEED.md)), for the lookup that gave no answer in 42 minutes on AWS. Measured locally: a
register file of one document is 1,055,545 bytes, 1 MiB of it a bloom filter, and 6,943 without. Proposed: filters only on
large files, files read 32 at once in the lookup and in compaction, keys unwrapped at once, an index on the journal's item
and record IDs, and a span's register read by day.

Revision 2026-12-28 (le), after the user's "Fix the slow finish": **after a restore, a lost item end is asked for as soon
as the item's records are made again.** On the AWS drill of 2026-12-27 the last items took 68 minutes. Convert's first
reconcile pass, 28 minutes after the restart, made their records again; the next was put off, since the records just made
again counted as a backlog; the third, 35 minutes after the first, asked for their ends, and all ended within 80 seconds.
Two changes, on every record stage:

- **The end is asked for with the records.** The pod that takes a `record.recovered` naming an item without records (one a
  pass found short) marks the item once they are taken, if its end hasn't come (`StageRegistry.wantTotals`), and the stage
  before sends it within a minute or so ((jk)). A stage without its own input does so at the end of the pass. An expired
  claim's record, named, asks for nothing: its item's end is most likely on its way. An end that was only queued is sent
  twice, and the repeat changes nothing.
- **A pass put off goes ahead when the wait ends,** not at the next interval: the duties look every minute, beside the
  claim sweep (`RecordReconciler.reconcileIfWaited`), without auditing another wait. After one that went ahead so, the
  scheduled pass waits one `backlog-quiet`, so what was just sent isn't sent again while still queued.

The first pass still waits for the queue to be quiet for `sdh.reconcile.backlog-quiet` (15 minutes), so the tail should be
about half an hour, not over an hour: an estimate from that drill's times, not measured. Tests:
`StageReprocessTest.asksForTheEndOfAnItemRecoveredWithoutIt`,
`ConvertStageTest.asksForTheEndInTheRunThatMakesTheRecordsAgain` and `.goesAheadBetweenRunsOnceTheWaitIsOver`.

**Timed on the sandbox, 2026-12-28:** 300 documents, a third each through convert, through split and not yet landed when the
registries of split, convert and transform were dumped; then all ended, the stages stopped, and those registries put back.
The tables were left at their latest, as a restore's repair leaves them (so the restore of the database itself, and the
repair, weren't part of this). With the default settings every item had ended everywhere 16 min 8 s after the stages were
running: about 14 and a half minutes waiting, then under two for all three groups, each stage by its first pass. The ends of
200 items were asked for and sent again. Every item had the counts it had before, each record once in the registries. There
was no backlog at the restart, as there is on AWS, which adds to the wait. The drill on AWS is still owed.

Revision 2026-12-28 (ld), found running (lc) on the sandbox: **landing starts again after its last item is purged.** The
landing checkpoint names the last item landed, and outlives its rows. Once that item was purged, every start failed
(`Checkpoint is done but the item has no summary`) and the intake took nothing until its database was changed by hand;
retention removing the last item of a quiet intake would have done the same. An item whose rows were removed is now left
out of recovery, with `landing.last_item_removed` (AUDIT-EVENTS.md). For a group commit, recovery read the summaries from
the data file its record names, which a purge replaces, compaction too, and which is deleted later; if the table no
longer has that file, they are looked up in the table. A file the table still has but storage doesn't still stops the
start. A group tried again after its commit is refused if one of its items is gone, rather than landing a purged item
anew. A message intake still loads the keys of the messages before the last batch. Tests:
`ItemLanderTest.recoversAfterTheLastItemIsPurged` and `.recoversAGroupWhoseFileWasReplaced`,
`BatchServiceTest.restartsAfterTheLastBatchIsPurged`. On the sandbox,
2026-12-28, landing started with its last item purged. Not yet run on AWS.

Revision 2026-12-28 (lc), after the user's "Fix the rewriting": **compaction no longer rewrites the same files at every
run.** On the sandbox every run of landing's maintenance compacted `landed_items` from 8 files into 8. Two causes, each
with a test that fails without its fix:

- **Row groups over 16 MiB from the current writers.** `IngestTables.WRITE_OVERRIDES` had the row group's size checked
  after the first row, but Iceberg then puts off the next check by half as many rows of the average size so far as would
  fill the group, up to 10,000. After one small row, such as an item's summary, which sorts before its chunks, thousands
  more rows went unchecked, 8 MiB chunks among them. The file compaction wrote had a row group too large again, and was
  rewritten, one for one, at every run; reading it held the whole group. The size is now checked after every row, by
  every writer (about 2% more time writing 200,000 small rows, measured). The last row group's size no longer counts the
  Bloom filters after it. A small record in a file of small and large ones may take one more read, its file no longer
  being one row group; reading a 22 KB document takes the same requests as before.
- **Packed by size on disk, split by size in memory.** Files whose rows compress well were merged by their size on disk
  up to 64 MiB and written as files of 64 MiB of rows in memory, so as many again, at every run (in the test, 8 files
  into 2, then 2 into 2 for ever). They are now packed by the most memory their rows may take
  (`TableMaintenance.weight`), so a bin becomes one file. Not seen on a live table; the index and access log tables have
  such rows.
- **Should either still happen,** the files written are left alone until the pod restarts, and
  `maintenance.compaction_no_gain` is logged.

Files already so written are rewritten once more. Tests: `TableMaintenanceTest`
`.aSmallRowBeforeLargeOnesLeavesNoOversizedRowGroup` and `.smallRowsAreNotMergedIntoAsManyFilesAtEveryRun`.
On the sandbox, 2026-12-28: landing's 8 files were rewritten once more and then left alone in the next four runs, with no
`compaction_no_gain`. Not yet run on AWS.

Revision 2026-12-28 (lb), after the user's "Fix the purge count": **an item purged by request before its period
closes is counted as purged, not lost.** Two faults. Gold's count (`OutputAccounting`) never looked at the purge
requests, so a purged record was one the registry held as stored and gold lacked: lost, and the period unexplained.
Landing's count did look, but for the state `DONE`, where `PurgeRequests` stores `done`, so it never found one either;
its test wrote the state in the wrong case and passed.

- **`Purges`** (`connector-core`) reads the requests for both counts, after the tables, so the two can't differ again.
- **Done:** what the purge took out is passed on, stays in the digests, so the links hold, and is counted apart in a new
  field, `purged`, in the count, the report and its reasons ("N purged by request"). It isn't an exception.
- **Under way:** in progress, so the period waits for the purge to end. **Given up** (`failed`): still unexplained, until
  the purge is asked for again and done.
- **A record stored after the purge was done** (`stage_record.stored_at`), as by a reprocess, and missing is lost.
- **Point F:** a receipt for a record purged since can't be matched, as gold's record ID went with it, so as many
  receipts with no match as there are records purged aren't `mismatched`. One mistyped receipt could hide behind each.
- **Split, convert and transform's own points** need nothing: they count from the registry and fail store, whose rows a
  purge keeps.
- **`sdh_accounting_count` gains `purged`** (UPGRADES.md §3.20). postgres-layout.sql now also adds it, `undeclared` and
  `mismatched` to a table made before them, which UPGRADES.md §3.10 step 7 said it did and it didn't.

A period already closed keeps its signed report. Tests: `OutputAccountingTest.countsAPurgedItemAsPurgedNotLost`, with
the requests written by `PurgeRequests` itself, and `LandingAccountingTest`, both failing without the fix;
`AccountingLayoutTest` (the layout makes and upgrades the table as the code does);
`StageRolesIT.relayoutAddsTheAccountingColumnsOfLaterReleases` (each stage as its own role). **On the sandbox (2026-12-28),**
with rebuilt images: two documents, one purged at landing and at transform before its five-minute period closed. The
period closed `CLOSED` and balanced 1 min 48 s after its end, nothing unexplained, with one document at landing and one
record at gold purged by request; the report's signature and digest were verified. A purge under way at a count, one
given up, and a purged record's receipt are covered by tests only. Not yet run on AWS.

Revision 2026-12-27 (la), after the user's "Fix the close": **a period with an open failure at split or convert
couldn't close** (found on AWS the same day). (ji) had fixed it for failures at transform only. The stages after kept
the item's total as still to come, though `stage_item.upstream_open` already told them the stage before had a failure
of it open. `StageAccounting` now counts such an item as held (`PointTally.Item.held`): its records so far are counted,
so a failure of its own among them is no longer left out of the report, and its total isn't awaited.
`OutputAccounting` does the same at gold for an item transform holds only for a failure before it. An item with more
records than its total so far says is still awaited. **What stays open:** once the failure is settled, the item's end
takes a moment to reach the next stage, and closing then would sign a loss that isn't one; so where a stage holds items
and has taken in fewer than were passed on, `AccountingBalance` keeps the period `OPEN`, and `AccountingCloser.settled`
now refuses any period so judged. The cost is that a real loss there holds the period open, `LATE` and alerted, until
the held items are settled. **Found on the way:** an item every record of which was declined before transform ended with
none passed on, which gold didn't count, so it showed as unexplained; gold now counts it as none. No table changed.
Tests: `StageAccountingTest.doesNotAwaitAnItemHeldByAFailureAtSplit` and
`OutputAccountingTest.doesNotAwaitAnItemHeldByAFailureBeforeTransform`, both failing without the fix;
`StageAccountingTest.awaitsAHeldItemsEndOnceSplitPassesItOn`, `OutputAccountingTest.balancesAnItemEndedWithNoRecord`
and `AccountingCloserTest.closesWithFailuresOpenAtEveryStage` (its signed report verified). **On the sandbox (2026-12-28),** with rebuilt images and five-minute periods: nine
documents, two failed and open at split (a third declined before the close, so ended with no record), one at convert and
four at transform. The period closed 1 min 43 s after its end, `CLOSED WITH EXCEPTIONS`, balanced at every hop, seven
failures open, never late; its report's and its acknowledgement's signatures and digests were verified against the
accounting key. Declining convert's failure made a signed amendment (open 7 to 6), and declining the rest took the period
to `CLOSED`. Back on daily periods, 27 December, with 1,146 open failures, closed too. **Found** (KNOWN-GAPS.md §5): an
item purged from gold before its period closes shows there as lost. Not yet run on AWS.

Revision 2026-12-27 (kz), built: **a restore's check no longer reads a table's files one at a time.** After run 3 on AWS
(24,500 documents) `restore-check` took 17 min 35 s on transform and hadn't ended after an hour on split, which has a file
a document in each of two tables: every manifest list, manifest and data file was a round trip of about 75 ms to S3, one
after another. The data files were opened only to learn which KEK wraps their rows.

- **`StoreReads`** reads 32 files at once and hands over what was read in order: `TableRestore.walk`'s manifest lists and
  manifests, and `Rekey`'s counts by KEK. What is missing is still looked for, and brought back, one at a time.
- **The KEK's whole name is kept in each data file's statistics** (`write.metadata.metrics.column.kek_ref=full`, set for
  new tables with that column), and every writer now follows the table's statistics settings, which none did. A file
  whose least and greatest KEK are the same isn't opened. Iceberg keeps 16 characters of a string by default, too few to
  tell one KEK from another. Tables made before have their files opened, 32 at once.
- **A check no longer fails on a register whose metadata file is gone.** With the access log on, the restore drill's
  `restore-check` on split and transform ended with `NotFoundException`: the KEKs were read a second time outside the
  guard. It now says the KEKs can't be read and names the table; the repair wasn't affected. Found and fixed after the
  drill's images were built, so not yet run on AWS.

Measured on AWS: PERFORMANCE.md §17. Tests: `StoreReadsTest`, `TableRestoreTest.aTableOfManyCommitsIsWalkedWhole`,
`RekeyTest.countsByKekWithoutOpeningAFile`, `RestoreCommandsTest.reportsARegisterWhoseMetadataIsGone`.

Revision 2026-12-27 (ky), built: **a commit that went in is never taken for a failed one, and the commit queue deletes
no file.** On AWS (run 3, AWS-SESSION-PLAN.md §8) split deleted three manifests `split_records` lists, and no scan of the
table worked after. A pod's threads share one `Table`, and Iceberg 1.12's `BaseMetastoreTableOperations` keeps what it
last read without a lock: a refresh that read version 1's location before another thread committed version 2 could end
after it and put version 1 back. The committer then didn't find its snapshot, refused the group, and its sender deleted
the manifest. A check of what is stored could read the older version in the same way, and miss rows.

- **`SharedTables`** wraps the operations of every table `IngestTables` opens, and split's view of `landed_items`: a
  refresh and a commit wait for each other, and reading the version already loaded waits for nothing. A thread
  refreshing during a commit of its pod now waits for that commit; what that costs under load isn't measured.
- **`QueuedCommits`**: once Iceberg's commit returns, the group is in. If its snapshot can't be found or read, the group
  stays waiting for the next turn to find it named. An error that doesn't say whether the commit went in (a lost
  catalog connection, a pod stopping) is settled by reading the table. No manifest is deleted, not even a refused
  group's: orphan cleanup removes those nothing lists.
- **A table already damaged:** `restore-check` names the missing manifest and `restore-repair` brings it back from the
  store's versions (§18.3), with the stage's pods stopped. The repair marks the table to keep its orphans until
  `restore-release`.

Tests: `QueuedCommitsTest.aSlowRefreshDoesNotUndoACommit` forces the overlap, and failed before the fix with AWS's own log
line (`append.failed groups=1 error=IllegalStateException`), with the table shared as the stages do and loaded straight
from the catalog; also `aCommitThatWentInDespiteAnErrorIsFound`, `aRefusedGroupsManifestIsKept`, `SharedTablesTest` and
`TableRestoreTest.aRepairBringsBackADeletedManifest`. On the sandbox (2026-12-27), with the images rebuilt: split's pods
killed part way through an item of 1,000 documents, then a worker node destroyed part way through 300; every item ended
once, all 401 groups queued were committed and none refused, and `restore-check` found no file missing on any stage. The
sandbox never showed the fault, so this shows no harm done, not the cure at AWS's rate. Run 3 again on AWS (2026-12-27):
all 24,500 documents exactly once, no commit failed or unclear, no file missing from any table (PERFORMANCE.md §17).

Revision 2026-12-27 (kx), built: **split commits its access subject register in groups.** With privacy on, each item sent
its own register file to the shared commit queue, holding one of the pod's few commit connections while it waited, so
the records' commits waited for one: 14.5 documents a second on AWS against 56.1 with privacy off.
`GroupAppender.beside` gives the register an appender of its own that shares the records' committer, and the commit pool
has room for both. On AWS: 58.4 a second (AWS-SESSION-PLAN.md §8). Test:
`IngestPipelineTest.commitsTheRegisterOfItemsSplitAtOnceTogether`. `gold-check.sh` also makes the restrictions reader's
role, as `postgres-layout.sql` does. The next load found a fault in `QueuedCommits` that could delete a manifest in use:
fixed in (ky). The code it was in predates this revision; whether committing in groups makes it likelier isn't known.

Revision 2026-12-23 (kv), built: **a reader can't say no register applies where one is kept,** from a second review
of the product briefs. `unrestricted()` was the application's word alone: one wrong line skipped every person's
restriction. The transform stage now marks its sink as it starts with a register (the table property
`sdh.restrictions-register`; `RecordStageRuntime.requireRegister`), and an unrestricted `QueueReader` is refused at
its first read of a marked table, before anything is decrypted or audited. The mark stays if the stage later starts
without the register's key. A reader already running sees it once it reads a record newer than its copy of the
table's metadata. The product's own operator tools, which ask the lockbox themselves or show no record, say
`operatorView()` instead, as does `GoldCheck`, which reads everything to show none was lost. **The reference setup:**
the gold bucket's policy refuses object reads to all but the transform stage and `gold_reader_role_arns` (validated,
not applied). **What neither stops:** an approved application that reads without the library, which runs in its own
process with its own right to the FHIR KEK. Only a read service holding that right would (KNOWN-GAPS.md §5).
Documents: information blocking (HIPAA.md §4.6), care while the register is down (PRIVACY-RUNBOOK.md §9), Ontario's
network providers (LOCKBOX.md §4), PIPEDA (DATA-BOUNDARY.md). Tests: `QueueReaderLockboxTest`
(`refusesAnUnrestrictedReaderWhereARegisterIsKept`), `StageTablesTest` (`marksTheSinkAsKeptUnderARegister`).

Revision 2026-12-23 (ku), built: **two corrections from a review of the product briefs against the law.** **Paid in
full:** a self-pay Consent with no purpose, or with treatment among them, was taken, held the record back from every
reader it reached, treatment included, and could be overridden on no ground, an emergency included. 45 CFR
164.522(a)(1)(vi) covers only disclosure to a health plan for payment or health care operations. The profile now
takes one only if its purposes are `HPAYMT`, `HOPERAT` or both (`self-pay-purpose`); a withdrawal is taken whatever
it lists. One already in a register isn't changed: send it again, or withdraw it. **The refrain on redisclosure:** v3
ActCode has two active codes, `NORDSCLCD` and `NORDSCLCDS` (the subject's own directive). The product used the second
alone, and `labels-part2` refused a declaration with the first, the one HL7's draft Part 2 labels use. Either now
meets the check, and the product itself adds `NORDSCLCD`; a record already labelled keeps its code. **Found and left
open** (KNOWN-GAPS.md): SUD counseling notes (§ 2.31(b)) and the § 2.32 statement's text and scope. Tests:
`ConsentProfileTest` (`limitsPaidInFullToPaymentAndOperations`), `LabelSettingsTest`
(`part2TakesEitherRedisclosureCode`), `LockboxTest`.

Revision 2026-12-23 (kt), built: **the catalog's row security ((jl)) tried in SQL with each stage's own login**, for
the next AWS session (AWS-SESSION-PLAN.md, P6). `deploy/aws/k8s/harness/row-security.sh check` logs in as each of the
harness's four stage roles, over TLS with its password, and runs `row-security.sql`: the login has nothing that
passes the policies by (superuser, `BYPASSRLS`, the catalog role); it adds, changes and removes its own tables' rows,
split's `split_access_subjects` included; it reads every other row and can't change, remove or add one, make its own
another's, or turn row security off; and it may write none of the other stages' tables. Which rows are whose is
written in the check, not read from the policies. All of it is one transaction, rolled back, so it runs beside live
stages. The sandbox's own databases share one catalog role, so `scripts/sandbox.sh row-security-check` makes a
database from `deploy/reference/postgres.sql`, checks that, then breaks row security two ways (split's policy widened
to convert's table; row security off) and needs the check to fail each time. Passed on the sandbox; not run on AWS.

Revision 2026-12-23 (ks), built: **revocation over the cluster's network**, for the next AWS session
(AWS-SESSION-PLAN.md, P5). `deploy/aws/k8s/harness/revocation.sh` puts a certificate authority's list server and OCSP
responder in the harness's namespace (busybox and OpenSSL's test responder, from images the session has anyway), lets
the landing node alone reach them, and sets the node to fetch lists and ask OCSP. Two CAs are made for each run: the
node uses a CA's list, once it has one, for all of that CA's certificates, and asks OCSP only where no list says, so
one CA could never show both. Every client has the harness producer's name, so only its status can refuse it. The
order matters too: `SdhCrlFetchFailing` stays quiet for an hour after any list was fetched, so the case with nothing
to be reached comes first. The node's settings are changed by its environment and put back at the end.
Tried on the sandbox (`scripts/sandbox.sh revocation-check`): all eight checks passed, each refusal audited with its
source. The sandbox's Prometheus holds no rules here, so there the alerts' expressions are asked, not their 15-minute
hold. The first run failed at OCSP: OpenSSL's responder answers one caller at a time and hangs for good on a
connection closed without a question, as a TCP probe's is, so its probes ask it one. Not run on AWS.

Revision 2026-12-23 (kr), built: **the alert rules in the PoC's Prometheus** for the next AWS session
(AWS-SESSION-PLAN.md, P4). `poc.sh` puts `deploy/reference/prometheus-rules.yaml` in a ConfigMap the session's
Prometheus mounts, and `deploy/aws/k8s/infra/alerts.sh` says whether every rule is loaded and evaluates, and which
alerts are pending, firing or have fired; there is no Alertmanager, so nothing is sent. The PoC's Prometheus didn't
keep `service.namespace` as a label, which the rules group by; it does now. `lockbox.sh drill` causes what each
lockbox alert is for: a feed file signed by a stranger; the stage's role without its rights on the register; and
passes that are never noted, by a trigger that drops only that update, so a restriction stays resolving. `drill-end`
undoes the last two.
**Fixed:** the load test's per-pod CPU figures (cores and share waiting, in stepped loads) had been empty since the
stages began sending the pipeline's name on 2026-11-28: Prometheus then names the job `<pipeline>/transform-stage`,
and the queries asked for `transform-stage`. No figure in PERFORMANCE.md from before then is affected.
**Changed:** `SdhFailuresOpen` fired once per pod for one condition (14 alerts on the sandbox); each pod of a stage
reports the same count, so it now fires once per stage.
`scripts/sandbox.sh session-alerts-check` passed on 2026-12-23: all 17 rules loaded and evaluated under the PoC's
settings, and the three lockbox alerts, each caused, fired (the last after its 15 minutes' hold). `promtool test
rules` passes. Both ran Prometheus 3.15.0, the sandbox's; the PoC pins 3.15.1. Not yet run on AWS.

Revision 2026-12-23 (kq), built: **the lockbox and restore tool** for the next AWS session (AWS-SESSION-PLAN.md, P3),
and a fix it found. `deploy/aws/k8s/pipeline/lockbox.sh` works the PoC pipeline's register as its operators would,
without a control API: a signed feed file, `restriction-add` and `restriction-withdraw` through the stage's CLI, the
passes' times, and, once a restore has left every stage stopped, `restore-check` and `restore-repair` in a one-off pod
of each stage's own. `stage-pod.py` makes that pod from the stage's live Deployment, so it has the stage's image,
account and Secrets and no more. An override is a control API operation only, so the tool can also give the transform
stage one pod in control mode, by client certificate, reached by a port-forward and removed afterwards. Under the
`hipaa` profile the CLI refuses a repair, which needs a second person: the one-off pod waives `cli-four-eyes` for its
one command, with a reason, which is for a drill on synthetic data only.
**Fixed:** `restriction-add` never worked from the CLI. The CLI binds a command once to check its rules and again to
run it, and this command read its Consent when bound, so the second time standard input was empty and it was refused.
It reads it when it runs now, as every other command that takes input does
(`OperatorViewsTest.aConsentIsReadOnlyWhenItRuns`). The control API was never affected, and nothing was lost: the
command failed and said so.
`scripts/sandbox.sh lockbox-session-check` tries all of it on the sandbox and passed on 2026-12-23: two versions
changed after the restore's point were replayed, the overrides given after it weren't given again, all four stages
were whole after their repairs, and the register moved to a second key and back. Not yet run on AWS, where the feed's
folder is in S3 and the keys are KMS's.

Revision 2026-12-23 (kp), built: **the PoC's settings switches** for the next AWS session (AWS-SESSION-PLAN.md, P2).
The switches and what writes the stages' `application.yml` moved from `apply.sh` to `settings.sh`, which needs no
cluster, so they can be tested; with the old switches it writes the same files. New: the accounting periods' length,
deadline, grace and interval, at all four stages, since they must agree; the transform stage's maintenance interval,
which paces the lockbox's passes and the re-key; and which of the two restrictions KEKs seals the register. Values a
stage would refuse at startup are refused before anything is deployed. `check-config.sh` checks that each switch
reaches its stages and no other, and `PocSettingsTest` binds what they write with the product's own settings. The load
test's accounting reads the length from the landing node's deployed settings and balances each such period of the run,
where it had assumed days.

Revision 2026-12-23 (ko), built: **a load of distinct documents** for the next AWS session (AWS-SESSION-PLAN.md, P1).
A gold record's ID is a keyed hash of its bundle, and the mapping ignores the load test's marker, so every copy of a
test document had the same one: point F's receipts, the patient index and the lockbox's passes met about 20 records
and a few dozen patients, whatever the load. With `SDH_LOAD_DISTINCT=1`, `load-inputs.py` gives each copy's own ID and
`setId`, and its patient's IDs, a suffix (an extension, for an ID with a root alone), everywhere the document repeats
them: changing the header alone made a document that names itself as its own parent lose that warning. A tenth of each
document's copies go to one patient, the rest five to a patient, and the manifest lists the patients with many
documents. `GoldCheck` takes the suffixes off to name a copy's document (`original`) and holds the bundle to the copy
itself. `LoadInputsTest` (transformer, opt-in: `-Dsdh.load.inputs=<folder>`) converts and maps such a load: each copy
the same rules on the same lines, the same resources, and a bundle no other copy has. The default load is unchanged,
byte for byte.

Revision 2026-12-23 (kn), built: the copy of a restriction a restore takes, found while writing the sandbox's check of
(km). A register moved to another KEK **and back** had its newest entries in the control log under the KEK it had
left: the entry under the one it returned to was there already, and the log never writes one again. A restore took the
newest, so with the KEK left behind gone it put back Consents nobody could open. `LockboxJournal.replay` now takes, of
a version's entries, the one under the KEK the register seals under now (`RestrictionRegister.currentKek`, learnt from
one wrap, as the re-key learns it), and the newest only where there is none. Test:
`LockboxJournalTest.rebuildsUnderTheKekSetAfterAMoveThereAndBack`. **`scripts/sandbox.sh lockbox-keys-check`**, run by
`lockbox-check` and `recent-check` too: two restricted people's documents; the register moved to a second Vault key;
the first withdrawn from the stage's policy, the register emptied and rebuilt by `restore-repair`, and a restriction
withdrawn, which opens its Consent; an item's purge; the register moved back (docs/SANDBOX.md). **The sandbox's CA**
had no key usage extension, which Python 3.13 and later refuse: `deploy` makes its certificate again from the same
key.

Revision 2026-12-22 (km), built: the lockbox's register at a purge, a re-key and an erasure, the gap found writing
[PRIVACY-RUNBOOK.md](PRIVACY-RUNBOOK.md) (KNOWN-GAPS §5), closed at the user's "we may as well complete this now".
**Purge:** `PurgePass.deleting(table)` names database tables whose rows of a purged item, by `item_id`, are deleted
once its files are rewritten and none is left; the transform stage names `sdh_restricted_record` where it keeps the
register (`RecordStageRuntime.lockboxRows`), and `data.purged` counts the rows in `sdh.rows`. **Erasure:**
`DataAdmin.erasableRows()` lists tables whose every row `erase` deletes besides the wrapped rows; the transform stage
lists the register's six (records covered, grants, feed chunks, feed files, restrictions, policy), each counted in the
certificate's `rows`. The certificate already named `restrictions-kek` (`otherKeks`, (kk)); `RestrictionRegister.keks`
now names the feed files' KEKs too. **Re-key:** the register isn't under the stage's scope KEK, so `rekey` doesn't
move it; instead the restriction duty, each `sdh.maintenance.interval`, moves every Consent and kept feed file sealed
under a KEK other than `restrictions-kek` to it (`RestrictionRegister.rekey`, through `WrappedRows.rekey`: each data
key unwrapped, wrapped again, checked by a round trip; what it seals untouched), audited `restriction.rekeyed`. The
reference a provider gives the set key is learnt from one wrap, so a provider that names a key version (Azure) moves
nothing twice. Each version moved is marked unjournaled first, and the control log's entry name now carries a digest
of the KEK (`RestrictionJournal.id(id, version, kekRef)`), so the version is kept again under its new wrapping beside
the old entry, which the log never replaces; a restore's replay takes the newest entry of each version, so the
register can be rebuilt once the old KEK is gone. Entries kept before keep their old names and aren't written again
(their versions are already marked kept); replay reads either name, matching by the version's own fields. Tests:
`RestrictionRegisterTest.movesItsSealedRowsToTheKekSetNow`,
`LockboxJournalTest.rebuildsFromTheNewestEntriesAfterAReKey`,
`DataLifecycleTest.aDeletingTableLosesThePurgedItemsRows` and the erase test's register rows. Purge and re-key run on
the sandbox 2026-12-23 (kn); erasure and AWS not yet.

Revision 2026-12-22 (kl), built: the local test before the next AWS session ([SOAK-TESTS.md](SOAK-TESTS.md) §5),
step LB8 of [LOCKBOX.md](LOCKBOX.md) §9, after the user's "we should ensure that we have a comprehensive local test
on all the features built recently, and also that they recover from failure modes in the pipeline", with the reader's
side a sandbox gold check (the user's choice). **The sandbox's lockbox:** the demo pipelines' transform stage keeps
the register (`restrictions-kek`, a Vault key of its own), reads a signed consent feed from `consents/<pipeline>/` in
the intake bucket, and runs its maintenance every 10 minutes, so a second pass comes soon; split and convert ask the
register (`restrictions-schema`); gold has a reader of its own (`gold_reader_<prefix>` with
`restrictions_reader_<prefix>`, store key and Vault token for gold only). **The gold check's lockbox mode:**
`GoldCheck lockbox` (`LockboxCheck`, transformer tests) reads the whole `.fhir` topic as a buyer's reader with the
register applied, compares each record's verdict (`RestrictedRecords`) with what the reader gave, and fails on a held
record read whole or an unreadable register; on the sandbox a Job (`deploy/sandbox/fhir/gold-check.yaml`), on AWS a
second init container of the gold check, on with `SDH_GOLD_LOCKBOX=1`, its failures kept for `validate`.
**`scripts/sandbox.sh lockbox-check`** (`scripts/lockbox-check.py`): people A–E from a synthetic document; the feed's
signed file taken, an unsigned one and one signed by a key not trusted refused; a restricted person's document
matched at transform with every transform pod killed with no grace as it came; both passes; an operator's
restriction, refused without `consent.manage`; the operator views refused at split, convert and transform (409,
audited `lockboxed`) and shown for a person nothing restricts; a withdrawal; an override on a PHIPA ground, shown to
its grantee, revoked, refused again, reviewed by another; rematch; the audit events; the gold check, then again with
the reader's register role revoked (nothing read: fails closed); the alert rules' promtool tests and expressions; and
the register's tables put back to a point T with the whole pipeline stopped, `restore-check` finding the changes
after T, a four-eyes `restore-repair` replaying them. **Found and fixed on the way** (the check's own): the API names
only a refusal's class, so a view's refusal is told by 409 and the audit's `lockboxed`; audit events come one a line;
rematch matches active restrictions only; a repair's report is the operation record's `result`; Prometheus's port is
the `lgtm` pod's, not its Service's; the gold check's Job is waited for to end either way; `restore-check` refuses
while any lease in the stage's lease table is live, and the sandbox's stages share one, so the whole pipeline is
stopped first, as a restore stops it (HIPAA-OPERATIONS.md §7); landing is started again only after convert is
placed, which would otherwise find no room (landing keeps off split's node). **Found in the product:** the counters
two lockbox alerts watch (`sdh.consent_feed.files`, `sdh.restrictions.unavailable`) began each pod's series at its
first count, so `increase()` saw nothing and a pod's refused feed file never fired `SdhConsentFeedRefused`; the
transform stage now starts both at 0 for every outcome (`Telemetry.lockboxCountersAtZero`, `ConsentFeed.OUTCOMES`),
and the check asks Prometheus that the alert's expression fires. Three older alerts had the same flaw and are fixed
the same way: `SdhClientRevocationUnavailable` and `SdhCrlFetchFailing` (a `RevocationChecker` starts its listener's
unavailable results and both fetch results at 0, `revocationCountersAtZero`), and `SdhFailuresRising` (a
`FailureStore` starts its stage's `sdh.stage.failures` at 0, `failuresRecordedAtZero`; the split `ItemProcessor`
every code at split, and the one each at landing and intake, `itemsFailedAtZero`). `AlertCountersTest`.
**sandbox.sh:** a port-forward is stopped with its
kubectl child (`killtree`, `unforward`): killing `minikube kubectl`'s PID left kubectl forwarding to a pod gone,
answering a probe of the port while refusing every call, in every check that forwarded. **AWS, applied 2026-12-23:**
the persistent stack's `access-subjects` and `restrictions` KEKs per pipeline (about $1 a month each, pre-tax) and
their grants (split: access-subjects; transform: both, and the intake bucket read for the feed). Written, not run:
`SDH_POC_PRIVACY=1` in `apply.sh` adds `privacy-<stage>.yml` and the C-CDA labels as second YAML documents and the
consent key's public half; `check-config.sh` passes. Not covered locally: a register outage seen by the stages
themselves, four-eyes override grounds (PHIPA's are single-person), and a whole-database restore (the harness's
`restore` scenario; AWS drill A3).

Revision 2026-12-22 (kk), built: the lockbox's recovery ([LOCKBOX.md](LOCKBOX.md) §6.11, LB7a), after the user's
"We should probably fix the functionality gap in lockboxes, to allow recovery from various pipeline failures before we
do LB8", closing the KNOWN-GAPS.md row found after LB6. **The journal:** `ControlLog.Kind` gains `RESTRICTION` and
`OVERRIDE`; `LockboxJournal` (record stage) writes each register version (`RestrictionRegister.Kept`: the row as
received, its Consent sealed) and each grant state to the transform stage's control log, encoded by
`RestrictionJournal` (core; a restriction named by a digest of its name), and marks it kept (`journaled` on
`sdh_restriction`, the state on `sdh_restriction_override`); written after each operator change
(`RecordStageAdmin.journalLockbox`, which fails no operation) and by the restriction duty (`RestrictionPasses
.journalingTo`), which also back-fills at the first start. Ordering doesn't rely on the log's write times: versions
are put back by name and version, and of a grant's states the furthest (`RestrictionJournal.rank`). **The restore:**
`RestoreCommands.changes` hands lockbox entries to `DataAdmin.lockboxChanges` (default: `to-redo`, for a stage that
holds no register); the transform stage's `LockboxJournal.replay` puts back versions the database lacks
(`RestrictionRegister.restore`: same version, Consent, times and sender; earlier versions superseded; one behind a
later version written superseded), reports `diverged` (open, so not `whole`) for one held with another Consent, and
for grants applies only ending and review (`RestrictionOverrides.restore`), never a grant made or approved since
(`not-regranted`, not open). First passes of the versions put back are run at the repair, or left to the duty.
`restore-check` also tries the register's KEKs (`otherKeks`: the setting and `RestrictionRegister.keks`). **The
rematch:** `restriction-rematch` (`consent.manage`, `POST /restrictions/rematch`, `restriction.rematched`) sets a
restriction's active version, or all, back to resolving with no passes (`RestrictionRegister.rematch`). Judgment
calls: grants since T not re-granted (fail closed; they are short and asked for again); readers stopped by the
procedure across the restore, as nothing in a database at T can tell them; the feed's ledger isn't journaled, as each
Consent it took is. Tests: `LockboxJournalTest` 2, `RestrictionRegisterTest` +2, `RestrictionOverridesTest` +1,
`OperatorViewsTest` updated. Docs: LOCKBOX.md (status, §6.11, §9), HIPAA-OPERATIONS.md (the restore's lockbox steps),
KNOWN-GAPS.md (closed), AUDIT-EVENTS.md, IDENTITY.md §4.1, UPGRADES.md §3.18 (LB7's, owed) and §3.19, SOAK-TESTS.md,
OpenAPI. Not yet: the harness's `restore` scenario with the lockbox (LB8).

Revision 2026-12-22 (kj), built: step LB7 of [LOCKBOX.md](LOCKBOX.md) §9, after the user's "Record gap, do LB7" (the
gap: a restore doesn't recover the register's changes since its point, KNOWN-GAPS.md, with manual steps in
HIPAA-OPERATIONS.md). **Jurisdictions:** `sdh.compliance.jurisdictions` gains `hipaa` and `eu-gdpr`
(`AccessLogSettings.KNOWN`); only `ontario-phipa` and `eu-ehds` turn the access log on (`ACCESS_LOG`), so the access
log's checks and register follow those two alone. **The pipeline's lockbox policy** is one row beside the register
(`sdh_restriction_policy`, `RestrictionRegister.Policy`), set by the transform stage at each start: its jurisdictions,
what its `sdh.labels` declare Part 2 (`LabelLedger.part2Sources`), and counsel's answer (`sdh.stage.part2-counsel`,
new, L9). The register takes only the bases of the jurisdictions named (`Policy.bases`, `basisRefused`), all if none;
a Consent on another basis is refused `basis-jurisdiction` by the operation and the feed, a withdrawal never.
**Checks:** `restrictions-register` (`ComplianceCheck`, new): a transform stage under any jurisdiction without
`restrictions-kek`; reachability is the start itself. The reader checks are the reader's own, as readers are buyers'
applications: `QueueReader` reads the policy as it builds (`Lockbox.checkPolicy`, the table name copied and checked
against core's) and refuses `restrictions-notice` (both `ontario-phipa` and `eu-ehds`, no `notice(...)`) and
`restrictions-part2` (`part2(true)` before counsel's answer, or `part2Sources` other than the policy's); a register
out of reach now refuses at build, not at the first read. Judgment calls: the reader's declaration is compared, not
its `sdh.labels` digest; no default notice per jurisdiction (`PHIPA` stays the default). **`restriction.accessed`:**
`Lockbox.Decision.accessed` names denies in force over a record that don't apply to the reader; the reader reports
them first (`ReadAudit.RecordRead.ACCESSED`, new), and `TelemetryReadAudit` turns that, and each `overridden` read,
into `restriction.accessed` (W, no patient). **Telemetry:** `sdh.restrictions.reads`, `.received`, `.overridden`,
`.unavailable` (matching and the passes), `sdh.consent_feed.files`, gauges `sdh.restrictions.resolving_age` and
`.overdue` (from the duty, `RestrictionRegister.waiting`); alerts `SdhRestrictionsUnavailable`,
`SdhRestrictionResolvingTooLong`, `SdhConsentFeedRefused` with rule tests, not yet run (promtool is in the sandbox's
`lgtm` pod; LB8). Reads withheld are counted by outcome, not by basis. **The FHIR package 0.2.0**
(healthcare-data-transformer): CodeSystem and ValueSet `restriction-basis`. Tests: `ComplianceRulesTest` +1 (and the
access-log test given the register's key), `QueueReaderLockboxTest` +2 (the policy checks; accessed) and its Part 2
and register-down cases updated, `LockboxTest` +1, `RestrictionRegisterTest` +1, `ConsentFeedTest` +1,
`FhirPackageCompatibilityTest` counts. Docs: LOCKBOX.md (status, §6.8 and §6.10 as built, §9), CONFIGURATION.md,
HIPAA-OPERATIONS.md §2.5, OBSERVABILITY.md (O7, §6.1), AUDIT-EVENTS.md, TRANSFORM-PROVENANCE.md, KNOWN-GAPS.md,
SOAK-TESTS.md, HIPAA.md §8.1. Not yet: the runs (LB8).

Revision 2026-12-22 (ki), built: step LB6 of [LOCKBOX.md](LOCKBOX.md) §9, after the user's "Start LB6".
**Restrictions reach the register** two ways (LOCKBOX.md §6.2 as built). **The custodian's signed feed is read by the
transform stage itself**, not sent through a consent intake: the user first chose the pipeline route, then, told that
a pipeline serves one intake and keeps its register in its own database (so a consent intake would be a pipeline of
its own, and a second intake would undo the one-intake rule split, labels and accounting rest on), chose "Transform
reads it, keeps a copy". `ConsentFeed` (record stage) runs in the restriction duty, before the passes, on one pod
under the lease. It reads `sdh.stage.consent-feed.location` through Iceberg `FileIO` (as the audit archive does;
landing's intake sources are bound to its lease, readiness and landed-items table), listing `<name>.json` files and
their **detached signatures** `<name>.json.sig` (`DetachedSignature`, connector-core, ported from the WSTL sets'
`SetSignature`: ECDSA P-256, RSA, Ed25519; base64 or DER; a PEM file of trusted keys, several while one is
replaced), the user's choice. A file is read whole, at most 64 MiB, and known by its SHA-256: taken once, **kept
sealed** under `restrictions-kek` (`ConsentFeedLedger`: `sdh_consent_feed` and its 8 MiB chunks in
`sdh_consent_feed_chunk`, beside the register) **before** any Consent is taken, so the register can always be traced
to a file and a stage stopped part way finishes from the copy (`taking`), what was taken already left unchanged. Each
entry is parsed one at a time, checked by `ConsentProfile`, and taken with source `feed` and the feed's `name`; a
refused entry is counted by its reason, never quoted, and the rest taken. A file unsigned after `settle` (5 min),
signed by no trusted key, too large or not a Bundle is refused, noted without its bytes and left in place; a refusal
for the signature is keyed by it too, so a signature sent later is tried. **A full set** is a Bundle of type
`searchset` (judgment call: FHIR has no "full set" type, and a search result is the nearest), and the user chose
**report, never withdraw**: the feed's restrictions in force that it leaves out (`RestrictionRegister.fromFeed`) are
counted on the file and named, the first 100, in `consent_feed.absent`; only an `inactive` Consent or an operator
withdraws. **By an operator** (`ConsentCommands`; permission `consent.manage`, new; the CLI allowed, as L10 has it,
since adding a restriction only holds more back): `restrictions`, `restriction-add` (standard input, or `consent` in
the body of `POST /restrictions`, `ControlRoute.Input.CONSENT`), `restriction-withdraw` (`POST
/restrictions/withdraw`, the name in the body as it holds slashes; takes the latest sealed Consent as `inactive`) and
`consent-feed` (the ledger, never a Consent). **The first pass runs as each new version is received**
(`RestrictionPasses.firstPass`), so the gap before the second is one interval, not two; the duty and the receipt are
kept from both counting it by a guarded `passed(id, version, passes, at)` that counts only from the count it read.
**Audit:** `restriction.received` (now also from the feed), `consent_feed.taken` (W when entries were refused or a
full set left some out), `consent_feed.refused`, `consent_feed.absent`; attributes `sdh.feed_id`, `sdh.signer`,
`sdh.changed_count`, `sdh.absent_count`. Tests: `ConsentFeedTest` 4 (a signed file taken once and kept, an entry
refused; unsigned waits then refused, a late signature taken, a key not trusted and a non-Bundle refused; a full set's
absence reported and nothing withdrawn; a withdrawal), `ConsentFeedLedgerTest` 2, `DetachedSignatureTest` 3,
`RestrictionPassesTest` +1, `OperatorViewsTest` +1. Docs: LOCKBOX.md (status, §6.2 as built, §9), CONFIGURATION.md,
IDENTITY.md §4.1, AUDIT-EVENTS.md, UPGRADES.md §3.17, PRIVACY-OPTIONS.md §8 (signing the feed), KNOWN-GAPS.md,
SOAK-TESTS.md, the OpenAPI description, the reference transform config. **Limits:** a full set must be one file; the
feed is read from an object store only (no push or SFTP). Not yet: checks at start and alerts (LB7), the sandbox
(LB8).

Revision 2026-12-22 (kh), built: step LB5 of [LOCKBOX.md](LOCKBOX.md) §9, after the user's "Start LB5". **Override
grants** (LOCKBOX.md §6.6 as built) are kept beside the register, in the transform stage's schema
(`sdh_restriction_override`, `RestrictionOverrides`, connector-core), not in the control API's debug-case tables:
readers of gold must find a grant naming them, and they reach only the register's tables, through
`restrictions_reader_<p>` (now also given the grants' plain columns). The machinery follows DA5's (DEBUG-ACCESS.md §7:
states, a 1-day wait for approval, a reason, approval and review by neither who asked nor the grantee) but is its own:
a debug grant is still no override. A grant is for one **operator** (a control API principal) or one **reader** (one
of its identifiers, `system|value`), over one **restriction** (a deny; a permit holds nothing back) or, for a reader
only, up to 100 **records** closed by their labels (an operator's view of those stays a debug grant's). **Grounds**
(`OverrideGround`) are as §6.6 has them per basis, with two judgment calls: `gdpr-21` takes `legal-claims` and
`compelling-legitimate-grounds` (Art. 21(1)), and the grounds that open a record its source blocked (`OPEN_BLOCKED`)
are consent and the emergencies, since no basis names a source's block; a Part 2 record opens only on
`medical-emergency` (§ 2.51). A paid-in-full restriction is never overridden. **One person** puts a grant on consent
or an emergency in force at once, but only having **signed in again** (L7): an OIDC token whose `auth_time` is within
five minutes (`Caller.signedInAgain`, `ControlService` keeps the claim), or a client certificate, taken as a fresh
proof each call; never the CLI, whose operator is only asserted, so all six operations refuse it. Lengths: 15 minutes
at least; consent grounds up to `sdh.stage.consent-override-max` (new, default 8 h, at most 7 days), emergencies up to
4 h, other grounds up to 24 h. **Operations** (transform stage, control API only; `OverrideCommands`): `overrides`
(`--unreviewed`: the custodian's review list), `override-request` (permission `restriction.override`, new),
`override-approve`, `override-reject`, `override-revoke`, `override-review` (`restriction.review`, new; the privacy
official's). They read no record (`Operation.Lockbox.NO_RECORD_CONTENT`). **Operator views** now ask
`LockboxAdmin.lockbox(itemId, seq, principal)`: a held record opens only if every deny covering it is overridden for
that principal (`RestrictedRecords.decide`), audited with the grants' `override_id`; spans and `find-items` ask for no
one and stay held. **Readers** (`Lockbox`, queue-reader, which copies the table name and the opening grounds, a test
keeping the copies the same) skip a deny the reader's grant overrides and open a closed record on a grant whose ground
opens it; `emergency-treatment` adds the refrain `NORDSCLCDS` (§ 164.522(a)(1)(iv)); the read is audited `outcome`
`overridden` (new, `ReadAudit.RecordRead.OVERRIDDEN`) with the grants as `override/<id>`. **Audit:** each grant in
force emits `restriction.overridden` (W; ground, basis, grantee, minutes, who put it in force, who consented; no
patient named); each end `restriction.override_ended` (`revoked`, or `expired` from the restriction duty, which also
lapses grants never approved). Tests: `RestrictionOverridesTest` 7 (single-person needs signing in again; grounds per
basis, paid in full, lengths; four eyes and review by a third; expiry and lapse; opening closed records to readers
only; an operator's view opened to the grantee only), `LockboxTest` +1 and its copy check, `CallerTest` 2,
`OperatorViewsTest` +1 (record stage). Docs: LOCKBOX.md (status, §6.6 as built, §9), CONFIGURATION.md, IDENTITY.md
§4.1 (the two permissions), AUDIT-EVENTS.md (the events, operations and the `overridden` read), UPGRADES.md §3.16,
DEBUG-ACCESS.md, KNOWN-GAPS.md, SOAK-TESTS.md, the OpenAPI description. Not yet: restrictions into the register (LB6),
the notices to the person or the IPC, which stay the custodian's (the review list is what they are given from), the
sandbox (LB8).

Revision 2026-12-22 (kg), built: step LB4 of [LOCKBOX.md](LOCKBOX.md) §9, after the user's "Start LB4". **Operator
views** ask the register before they show a record: `RestrictedRecords` (connector-core) answers whether a deny that
is resolving, or active and in force, covers a record, found by its item and its number in the item, or any record of
an item; an operator is no reader a restriction names and a view shows the record whole, so the deny's recipients,
purposes and resources don't narrow it, and a permit opens nothing (only LB5's override grants will). Matching now
keeps each covered record's `item_id` and `seq` on `sdh_restricted_record` (added at start, with an index; `Found`
gains them, written at transform and by the passes), which its source file and converted form share, so split and
convert refuse those too. `LockboxAdmin` (connector-stage), extended by `FailureAdmin` and `PatientAdmin`, asks
`lockboxed(itemId, seq)`: no register by default; the record stages answer from their own register on a transform
stage with `restrictions-kek`, or from `sdh.stage.restrictions-schema` (new, `StageProperties`) on convert; split from
that setting, through `restrictions_reader_<p>`, which `postgres-layout.sql` now gives the split and convert logins. A
register that can't be read refuses (L8). `LockboxAdmin.refuseHeld` refuses before anything is read, audited `outcome`
`lockboxed` without naming the restriction: failure `export`, `shape`, `coverage` (one record), `lineage` and `replay`
(even under a debug grant), split's `restore` (the whole file). Over a span, `shape` and `coverage` leave held records
out unread, counted with the refused; `find-items` leaves them out unread and unlisted (`refused_count`). **The
person's own request** (`patients`, `access-log`) is let through. **Every path:** `Operation.lockbox()` (new, default
`UNDECLARED`) says how an operation stands: `ASKS`, `OWN_REQUEST`, `NO_RECORD_CONTENT` (`audit-export`, `audit-find`);
`LockboxAdmin.undeclared` lists the commands that read PHI (permission `data.shape` or `phi.*`, or kind `SEALED`) and
say nothing, and `OperatorViewsTest` asks it of all the shared commands and of each stage's command list (record
stages, split, landing), so a new view, CLI or control API route, fails until it declares. The stages' own
`.unrestricted()` readers say which command asks. Not asked, being no view: `retry` and `retry-run` (the record goes
back through the pipeline) and `producer-report` (never quotes a value). **Limits:** a record that failed at transform
has no gold record, so no register row, and its earlier forms aren't held back by a restriction; set
`restrictions-schema` before the register's tables exist and every split or convert view is refused. Tests:
`OperatorViewsTest` (connector-stage 4: shared commands declare, a silent one is found, a held record is refused and
audited, no register holds nothing; 1 in each of connector-record-stage, file-connector, landing-connector),
`RestrictionRegisterTest` +1 (held by record and by item while resolving and active, not once withdrawn, refused when
unreadable). Docs: LOCKBOX.md (status, §6.4 as built, §9), CONFIGURATION.md (`restrictions-schema`), UPGRADES.md
§3.15, AUDIT-EVENTS.md (`lockboxed`), DEBUG-ACCESS.md (a debug grant is no override), KNOWN-GAPS.md, SOAK-TESTS.md,
the reference split and convert configs (commented). Not yet: override grants (LB5), restrictions into the register
(LB6), the sandbox (LB8).

Revision 2026-12-22 (kf), built: step LB2 of [LOCKBOX.md](LOCKBOX.md) §9, after the user's "Carry on with LB2".
**Matching** runs on a transform stage given `sdh.crypto.keys.restrictions-kek` (`RecordStageRuntime.restrictions`):
the stage makes or lets in the register at each start, and `RecordCoverage` (connector-core) resolves a scope against
a gold Bundle as LOCKBOX.md §6.3 "As built in LB2" says (document-level `codes`, `documents`, `sources`; entry-level
`classes`, `labels`, data time; a doubt covers for a deny, not a permit; exceptions naming no reader taken out). **New
records:** `RestrictionMatching`, called from `RecordStageProcessor.write` in the pass that keys the patient index,
asks the register (`covering`, a GIN lookup on the batch record's keys) for resolving and active versions, and the
rows go in before the access subject register's, the patient index's and the records; a register that can't be read
fails the batch, which is tried again. **Stored records:** `RestrictionPasses`, a duty in the claim-sweep slot (every
minute, one pod), runs a first pass when a restriction is seen and a second one maintenance interval after (the
design's "one maintenance interval", `sdh.maintenance.interval`, 1 hour, longer than any batch), each through
`PatientIndex.find` and `CommittedRecords.eachFound`, reading records with a `withinStage()` reader of gold; `record`
writes with `ON CONFLICT DO NOTHING`, so a record found by both passes, or by a pass and at transform, is written
once. **Test:** `RestrictionCheck` (connector-queue-reader, public, over the package's `Lockbox` with one resolving
version decided as active, a constructor argument kept off `QueueReader`'s builder so no reader can ask for it)
samples three covered records and one the register doesn't list; passed, `activate`; failed, the version stays
resolving, `restriction.tested` is a warning, and it is tested again each run; a version whose period is over is
activated untested. Register: columns `passes`, `matched_at`, `tested_at` (added at start, UPGRADES.md §3.14);
`Covering`, `Found`, `Resolving`; `covering`, `record`, `resolving`, `passed`, `activate`, `sample`. Audit:
`restriction.matched` (`outcome` first or second, `count`), `restriction.tested` (`passed`, `ended`, `failed`).
**Found and fixed on the way:** LB3's `Lockbox` compared a reader's purpose (a code, such as `TREAT`) with the
register's (`system|code`), so a deny listing purposes applied to no reader and a permit opened nothing: it now takes
both forms (`listsPurpose`), and four of `LockboxTest`'s scopes use the stored form; LB3's tests had hand-written bare
codes. **Meanwhile and limits** (LOCKBOX.md §6.3): a record not yet found before the first pass (a minute at most)
isn't held back, so LB6 is to run the first pass at receipt; a document named by its C-CDA `setId` is found only in
records stored after the restriction. Tests: `RecordCoverageTest` (6), `RestrictionPassesTest` (3: matched as stored;
two passes then active, the record stored between them found by the second; a self-contradicting restriction left
resolving), `RestrictionCheckTest` (3), `RestrictionRegisterTest` (+1); connector-record-stage now takes
connector-core's test jar for `TestPostgres`. Docs: LOCKBOX.md (status, §6.1 columns, §6.3 as built, §9),
CONFIGURATION.md (`restrictions-kek`), UPGRADES.md §3.14, AUDIT-EVENTS.md, KNOWN-GAPS.md, SOAK-TESTS.md. Not yet:
putting restrictions in the register (LB6), operator views (LB4), the start checks and alerts on a version resolving
too long (LB7), the sandbox (LB8).

Revision 2026-12-22 (ke), built: step LB3 of [LOCKBOX.md](LOCKBOX.md) §9, after the user's "Use option 2 ...
Build LB3". **Source blocks, option 2:** of the options discussed (buyer-named policy codes, as (kd)'s alignment had
written but never built; HL7's no-disclosure refrains; confidentiality `V`; a source declared blocked; deferring), the
user chose the refrains: a record carrying `NOAUTH`, `NODSCLCD` or `NODSCLCDS` is closed as a Part 2 record is. They
are handling codes, which DS4P-TAGGING.md T1 kept sealed, so T1 is amended: these three, and only these, go in plain
in the gold row's `policy` column (`LabelCodes.block`, `plain`; `RowLabels.blocked`; `SecurityLabels`, `RowLabels.of`
for an intake's or facility's `handling`, and the transformer's `MappingTransform.policy`), so a reader holds the
record back before decrypting it. A C-CDA sender's DS4P refrains therefore block today; a CSV row can't yet (no
handling helper in the kit). The permit that opens one is a consent directive, a basis of the product's own
(`RestrictionBasis.CONSENT_DIRECTIVE`, `consent-directive`), or a Part 2 consent. `V` was rejected because the floor
raises a Bundle to its resources' highest, and a declared source because OLIS blocks records, not sources.
**`QueueReader`** (connector-queue-reader, which now declares Jackson): every reader outside the stages says
`restrictions(dataSource, schema)` (a login holding `restrictions_reader_<p>`, with a purpose) or `unrestricted()`,
else it doesn't build; `identifier(system, value)` names it as Consents do; `notice(PHIPA|NONE)`; `part2(boolean)`
(off until counsel answers, L9); `part2Sources(intake, facilities)`, from the reader's `sdh.labels`
(`LabelSettings.part2Sources`, new). `RecordInputStream` reads the first row's `policy` and `facility` before any
key is unwrapped; `Lockbox` reads the register's rows for the record (resolving and active, the columns LB1 granted)
and decides as LOCKBOX.md §6.4 "As built in LB3" says: a deny by recipient and purpose, lifted only by an exception
naming the reader with no data scope (a mixed one isn't applied: more held back, never less); a resolving version
holds back all; a closed record opens only by a permit listing the reader's purpose. Deviation recorded there: a
deny listing several purposes applies to a reader declaring any (R4 reads "all at once", which would fail open for a
one-purpose reader). `BundleFilter` leaves entries out with their references, the narrative of what referred to
them, empty sections, orphaned Provenance and the signature; it holds back whole a record that isn't a Bundle, ends
empty, carries a document, or exceeds 256 MiB. `open()` returns `Opened(content, partial, part2)`; withheld whole is
`RecordRestrictedException` (`PHIPA`) or `RecordNotFoundException` (`NONE`); the register down is
`RestrictionsUnavailableException`. `ReadAudit.RecordRead` gains `outcome` and `restrictions` (an 8-argument
constructor kept), sent by `TelemetryReadAudit` as `sdh.outcome` and `sdh.restrictions` (new `Attr`). The
`resources` column's format is set here for LB2: `all`, or a JSON array of entries by `fullUrl` or `Type/id`.
**Operator views** (convert, transform, split admin) are built `unrestricted()` until LB4 gives them the register,
so for now they refuse only blocked and (once on) Part 2 records. **Buyers' guide** (D25,
[security/PRIVACY-OPTIONS.md](security/PRIVACY-OPTIONS.md)): what labels and restrictions each do, blocks, the options
by source format, CSV's five approaches (a pipeline per sender, intake labels, folder facilities, an organization
facility, row label columns) and what a restriction needs of a CSV set, the reader's settings, limits; and, as the
user asked, **a review of privacy for CSV buyers once the privacy handling is complete** (KNOWN-GAPS.md row,
SOAK-TESTS.md item 6). **Not yet:** nothing writes `sdh_restricted_record` (LB2), so a person's restriction holds
nothing back; the start checks (`restrictions-*`, LB7); `restriction.accessed` (LB7). Tests: `LockboxTest` (13,
through a login holding only the reader role), `BundleFilterTest` (6), `QueueReaderLockboxTest` (5, on gold rows),
and in core `SecurityLabelsTest`, `LabelSettingsTest`, `ConsentProfileTest` (a consent directive is a permit only),
in the transformer `MappingTransformTest` (blocks taken, other handling codes not). Docs: LOCKBOX.md (status, §6.1
`resources`, §6.2, §6.3, §6.4 as built, §9), DS4P-TAGGING.md T1, HIPAA-OPERATIONS.md §2.5, AUDIT-EVENTS.md,
UPGRADES.md §3.13, KNOWN-GAPS.md, SOAK-TESTS.md, security/README.md (D25). The transformer repo changes too
(`MappingTransform.policy`, its tests, and `GoldCheck`'s readers marked `unrestricted()`).

Revision 2026-12-22 (kd), built: step LB1 of [LOCKBOX.md](LOCKBOX.md) §9, after the user's "Align, then LB1", the
first of the lockbox. **Aligned first:** LOCKBOX.md was written before the DS4P tagging, so it now says (§6.4a) how
a reader tells a Part 2 record before decrypting: the gold row's `policy` names `42CFRPart2`, or the pipeline's
intake, or the row's prefix facility, is declared `part2` in the reader's copy of `sdh.labels`. The last two cover
records in gold from before a declaration, which DS4P-TAGGING.md §5.8 had left to "a restriction scoped to the
source", something a register restriction can't be, since it always names a person (R4 ppc-2); an organization
facility isn't on the row, so its older records still need a reprocess. Labels by themselves stop no reader except
Part 2 (L9) and a source block, now a policy code the buyer names in `sdh.restrictions.block-policies` (none by
default; decided in the alignment, for the user to check). Also corrected: the payment purpose is `HPAYMT`, and
`GDPRCONSENT` names no basis. **`ConsentProfile`** (connector-core, `core.restrictions`) reads a FHIR R4 Consent as
§6.2 says and gives a `Restriction`, or one of 27 `ConsentRefusal` reasons and where, never a value: `active` or
`inactive` (a withdrawal), `patient-privacy`, an identifier with system and value (the restriction's name), a
category, a contained Patient whose every identifier has a system (matching is exact), a `policyRule` that names one
`RestrictionBasis` for the provision's type (`42CFRPart2` on a deny is § 2.26, on a permit a § 2.31 consent; HL7's
`hipaa-self-pay` and `HIPAASelfPay` are paid in full; PHIPA, GDPR 18 and 21 and EHDS 8 and 10 take the product's
own `https://www.smiledigitalhealth.com/fhir/sdh/CodeSystem/restriction-basis`, to be published in the FHIR package
in LB7), one level of nested provisions of the other type, actions `access`, `use`, `disclose`, actors by v3
ParticipationType (`IRCP`, `PRCP` recipients; `AUT`, `CST` sources) as an Organization or Device by identifier,
purposes from v3 ActReason, classes as resource types, codes as LOINC document types, labels from the pinned lists,
data as instances by identifier, and periods read in UTC (an end up to the start of the next day, month or year); a
modifier extension is refused; 64 KiB, 32 identifiers, 64 entries a list. **`RestrictionRegister`** keeps
`sdh_restriction` and `sdh_restricted_record` in the transform stage's schema, owned by it: the patient only as the
patient index's keys of each identifier (`PatientIndex.keyOf`, a GIN index, `forPatient`), the scope in plain JSON
with a specific document as the identity digests C-CDA and FHIR would give it (`DocumentIdentity.digestOf`, new),
and the Consent sealed under `sdh.crypto.keys.restrictions-kek` (new in `CommonSettings.Keys`, probed at start
like the access-subjects KEK) with a data key of its own. Versions are the register's: a Consent unlike the latest
(a keyed digest, label `restriction-consent`) is the next version, `resolving` until LB2's matching, the ones before
`superseded`; the same one again changes nothing; an `inactive` one is a `withdrawn` version, once, and nothing for
an unknown restriction; one made active again is a new version. Each receive holds an advisory lock on its name.
**Who reads it:** `postgres-layout.sql` makes `restrictions_reader_<p>`, marked `sdh:restrictions-reader`, with the
transform schema; the register grants it `sdh_restricted_record` and `sdh_restriction`'s plain columns at each
start, never `subject_key`, the Consent or who sent it, and the buyer gives it to readers' logins (UPGRADES.md
§3.12). **Found on the way:** `SchemaReaders` would have granted that role transform's `stage_item` and four
`stage_record` columns, since it let in every unmarked role with the schema; it now skips both marks.
**Not wired yet:** no stage creates or writes the register (LB2's matching at transform, LB6's intake and
operation), so nothing is withheld until LB3. Tests: `ConsentProfileTest` (9, every reason), `RestrictionRegisterTest`
(7, embedded Postgres: versions, withdrawal, the sealed Consent, the patient's keys, documents as digests, the
reader's columns), `SchemaReadersTest` (new), `KeyManagementGuideTest` (KEYS.md names the key); the core, runtime,
stage, record-stage and file-connector suites pass. Docs: LOCKBOX.md (status, §6.1, §6.2 as built, §6.4a, §9),
DS4P-TAGGING.md §5.8, KEYS.md, CONFIGURATION.md, IDENTITY.md, UPGRADES.md §3.12, KNOWN-GAPS.md, SOAK-TESTS.md.

Revision 2026-12-21 (kc), built: step DS6 of [DS4P-TAGGING.md](DS4P-TAGGING.md) §8, after the user's "Start DS6":
the buyer docs and a sandbox run. **The sandbox** gains a second kind of demo pipeline: one whose name starts
`csv-` (`csv-files`, `pipeline_kind`) lands CSV files from its folder of a shared intake bucket on SeaweedFS
(`sdh-intake`; `landing-source-bucket.yml`, recursive, read-write, delete after landing), splits and converts them
as CSV with a header row, and maps them with `csv-labels`, a set made by the kit as a delivery team would (`wstl-set
new` from the CSV template, `scripts/csv-labels-set.py` adding the row's label columns through the DS5 helpers,
`wstl-set check --no-validation`), built by `images`, signed and deployed as the US Core set is. The landing
template's intake is now a fragment (`landing-source-push.yml`, `landing-source-bucket.yml`); split and convert
take format options; each kind's labels (`labels-ccda.yml`: a Part 2 facility told by the DS4P test document's
custodian, and a prefix facility a push never matches; `labels-csv.yml`: a Part 2 facility told by the folder
`part2-clinic/`) are appended to split's, convert's and transform's settings as a second YAML document. One demo
pipeline runs at a time (the memory budget, SANDBOX.md): `deploy` holds every deployed demo pipeline not named in
`SDH_PIPELINES` at none (`hold_others`, the namespace marked `sdh/held`) and starts one named again
(`release_held`). **`labels-check`** (`scripts/labels-check.py`) runs on the first pipeline: `labels.configured` at
the three stages; for C-CDA, the DS4P document and an ordinary one pushed, `labels.prefix_not_applied` at split; for
CSV, a file in each folder (rows labelled by their own column or not, and one of the wrong length), then convert
started with the facility removed (`labels.changed`) and given a later file (`labels.mismatch`), and put back; then,
through the gateway and split's and convert's control APIs, a debug case and a tier 1 grant read each item's rows
(confidentiality, policy and the facility's digest, which lineage's form description now carries: `facility` in
`LineageAdmin.about`) and gold's `meta.security`, and convert's tier 0 `shape` of each failed row (refused for the
Part 2 folder's). **Found:** split has no tier 0 view (`shape` and `coverage` are convert's and transform's), so
split's `failedRestricted` from (jz) had no caller, and was removed (the user's "Remove it"; the interface's
default, false, and the record stages' own stay); DS4P-TAGGING.md's "refused in `shape` at split" was a slip.
Under the sandbox's profile, none, a lowering is let through and audited; its refusal and waiver stay with
`LabelLedgerTest`. **Buyer docs:** CONFIGURATION.md ("Setting security labels"), INTAKE-ONBOARDING.md (§1 step 6,
§4 checks), CLEARINGHOUSE-PART2.md (§2.2 the operator's declaration, way B, P3), HIPAA.md §8.1 item 10 (built),
DEBUG-ACCESS.md (lineage's `facility`, refusals by row labels), WSTL-SET-KIT.md §6 (trying the columns).
**Run 2026-12-21, passed** on `ccda-push`, then `csv-files` deployed alone, then `ccda-push` again (SANDBOX.md,
"Checked"): the Part 2 document's 9 patient resources and the Part 2 folder's 4 carried `42CFRPart2`, `NORDSCLCDS`
and `R` or more (a row's own `N` raised, another's own `R` kept elsewhere), the Bundle its high-water, the gold row's
`policy` the Part 2 code, the folder's digest on its rows at all three stages and nowhere else; `shape` refused
(409) and given (200); the lowering and mismatch audited. **Fixed on the way:** a recursive source with the default
`include` (`"*"`) skips its subfolders' files without a word (the sandbox's bucket intake says `"**/*"`; the
landing example, CONFIGURATION.md and INTAKE-ONBOARDING.md now say so), the landing patch's push probe kept a
bucket intake unready (dropped for one), `gateway-up` used the US Core set for every pipeline (now the pipeline's
own, `pipeline_set`), and `hold_others` selected by a label the Deployments lack (now by name). The stage's own
Provenance agents (the operator's Organization, the transformer's Device) carry no labels, by design (DS4P-TAGGING.md
§5.3 now says so).

Revision 2026-12-21 (kb), built: a correction to (jz), after the user's "Fix it first". (jz) matched landing
prefixes against an item's original name whatever its kind, but only a file's path and an object's key are paths
whose folders a store can give to one writer each: a push's original name is its correlation ID, which its
producer chooses, so a producer could put its records under a facility's labels or keep them out, and a message
batch or table file has none. `LandedRefs` gains the item's `kind`, read from the summary row (`namedByPath()`:
`FILE` or `OBJECT`); split (`IngestPipeline.facilityOf`) matches a prefix only for those, and for any other kind in
an intake with prefix facilities gives the intake's labels alone and warns once a kind
(`labels.prefix_not_applied`, `sdh.kind`). `StageLabels.tellsByPrefix()` says whether there is anything to match.
Buyer docs say a prefix tells a facility only as well as the store keeps other writers out of its folder.
Tests: `ItemProcessorTest` (the labelling test gains two pushed items whose names start with the prefix: unlabelled,
one warning naming `push`).

Revision 2026-12-21 (ka), built: step DS5 of [DS4P-TAGGING.md](DS4P-TAGGING.md) §8, after the user's "Start DS5".
A CSV kit set keeps a row's own security labels (T8). The kit's helper library (mapping, `wstl-set-templates`,
`csv-row/lib/kit.wstl`) gains `kit::Confidentiality`, `kit::Sensitivity` and `kit::Policy`: each turns one column's
code into a `meta.security` entry (v3 Confidentiality, or v3 ActCode), an empty column none, and fails a code
outside the pinned lists with a rule of its own, `KIT-6`, `KIT-7` or `KIT-8` (a rule ID is given at one place only),
at the column, quoting no value; the template's `rules.json` lists them. The helpers hold copies of the sensitivity
and policy lists as patterns, so the transform stage's `KitLabelCodesTest` reads the bundled library and checks
they equal `LabelCodes`, through two new read-only accessors (`LabelCodes.sensitivities()`, `policies()`). The stage
is otherwise unchanged: its floor already keeps a sender's codes and raises a lower confidentiality (§5.3), so a
column can only add to the buyer's labels. Checking at the kit rather than at the stage was chosen so that a set's
`check` refuses a wrong code in its cases, and so that sender codes in C-CDA documents outside the list are not
newly failed. The template maps no label column, its sample having none; WSTL-SET-KIT.md §6 shows how. Tests:
`SecurityLabelsTest` (+1: a CSV row's collection Bundle, `R` and a policy code kept under an `N` floor, `N` raised
to a Part 2 floor), mapping's `TemplatesTest` (+1), `KitLabelCodesTest` (new), `WstlSetToolTest` (9 rules listed);
connector-core 497, transform-stage 172 and wstl-set-templates pass.

Revision 2026-12-21 (jz), built: step DS4 of [DS4P-TAGGING.md](DS4P-TAGGING.md) §8, with the landing prefixes (jy)
left, after the user's "Build landing-prefix facilities as part of DS4 now". **Landing prefixes:** split matches the
intake's prefixes against the item's original name, which it already decrypts for the item's end (`LandedRefs
.producerRef()`); landing is unchanged. The match travels as a digest, never the prefix: `Facility.digest()` is
`prefix-` and 16 hex digits of the SHA-256 of the facility's key (`prefix <prefix>`), since a plain prefix on every
row would say what the sealed content is about. `RecordSplit`, `RecordStored` and `RecordTransformed` gain two
optional components, `facility` and `labelsDigest` (the sending stage's `sdh.labels` digest), carried through every
copy (`withLabelling`) and left out of the JSON when null; old messages decode with neither. The records table gains
`facility` (field 39), so a reprocessed record keeps it (`SourceInputs` reads it from the row). Prefixes of one
intake one of which starts another are malformed (`labels-codes`, on the intake's `facilities`). `StageLabels`
(connector-core) is what a stage knows before content: the intake's labels and its prefix facilities', by digest;
`LabelLedger.stageLabels()` gives it from the settings read at start. **Every stage labels its rows:** split
(`IngestPipeline.labels`, item-level labels through `RecordBatchWriter.itemLabels`) and the record-stage library
(`RecordStageProcessor.setLabels`) write each row's `confidentiality` and `policy` at least the intake's and its
facility's, made or failed, and transform's floor adds the facility's on the content (`SecurityLabels.apply(output,
facility)`, `rowFloor(facility)`); a prefix facility needs no set rule. **Mismatch:** every record message carries
the sender's digest; a stage given another warns once per digest (`labels.mismatch`, `sdh.labels_digest` and the new
`sdh.labels_digest_received`), and once per facility digest it lacks (`labels.facility_unknown`, which then labels
by the intake alone). `StageLabels.of` now always gives a digest, the empty setting's included, so a stage without
labels is told apart. **Tier 0:** `CommittedRecords.Row.restricted()` (confidentiality `R` or `V`, or any policy
code); `FailureAdmin.failedRestricted`, implemented by the split and record-stage contexts from the failure's rows
(split's removed in (kc): it has no tier 0 view);
`shape` refuses such a record unread (outcome `restricted`) and leaves it out of a sum (`refused_count`);
`coverage` marks an item restricted by its input rows (`CoverageReport.restrict`). `sdh.labels.restricted{stage}`
counts both. Tests: `StageLabelsTest` (new, 3), `ItemProcessorTest` (+1: an item under a prefix labelled at split,
by digest, one elsewhere not), `RecordStageProcessorTest` (+1: rows by intake and facility, digests carried, a
mismatch and an unknown facility warned once), `FailureCommandsTest` (+1: a CSV record its row restricts refused
unread, left out of a sum), `SecurityLabelsTest` (+1, and the digest test now that prefix facilities apply),
`ContractRoundTripTest` (+1), `MappingTransformTest` (+1: a prefix facility labels every resource and the row; a
record naming none byte for byte unchanged), `TransformConfigurationTest` (a prefix-only intake now applies);
connector-contract 65, connector-core 496, connector-stage 333, connector-record-stage 38, landing-connector 135,
convert-stage 26, file-connector 50 and transform-stage 171 pass. Owed: the split and convert contexts' row lookup
on a running pipeline, in the DS6 sandbox run.

Revision 2026-12-21 (jy), built in part: step DS3 of [DS4P-TAGGING.md](DS4P-TAGGING.md) §8, after the user's "Start
DS3". Facilities told from the content: a set's manifest may name where its output says a record's facility is
(`facility`: `custodian`, the Composition's custodian, else its authors' organizations; or `managing-organization`,
the Patient's), read by `FacilityRule` in connector-core, which resolves references within the output by full URL,
`<type>/<id>` or `#<id>`. `SecurityLabels.of` now holds the intake's facilities told by organization; `withRule` gives
it the set's rule; `apply` adds each matching facility's labels to the intake's by T2's rule before the floor is
applied, and counts them (`Labelled.facilities`). A facility's key and codes join the floor's digest, so its outputs
carry a version of their own; an intake without facilities keeps (jx)'s digest. The transform stage
(`TransformConfiguration.labels(settings, manifest)`, and the admin commands' step, which now closes its set if
refused) refuses start when an intake has facilities told by organization and the set names no rule, naming the
setting and no identifier. `WstlSet.Manifest` gains `facility` (checked against the rules, as the kit's `check` reads
it too); mapping's US Core set and ccda-quickrun name `custodian` (`mapping.set.facility`, `SetManifestTest`). A CSV
kit set maps its facility column to the Patient's managing organization (WSTL-SET-KIT.md §6); the template maps none,
its sample having no such column. Landing prefixes are not built: an item's object key isn't known past landing (only
its keyed hash and its encrypted name are kept, and the producer's reference reaches a record stage only with the
item's end), so a prefix must be matched at landing and carried on every record message and the records table, a
change awaiting the user's decision (DS4P-TAGGING.md §5.2). Tests: `SecurityLabelsTest` (+3: a regional feed with two
facilities and an unknown one, both matched, the author when the custodian has none; the managing organization; the
rule and the digest), `MappingTransformTest` (+1: of mapping's 20 test documents, only the facility's is labelled, the
rest byte for byte as without it), `WstlSetTest` (+1, and two malformed fields), `TransformConfigurationTest` (+1, the
refusal); connector-core 491, transform-stage 170, mapping's US Core and quickrun suites pass.

Revision 2026-12-21 (jx), built: step DS2 of [DS4P-TAGGING.md](DS4P-TAGGING.md) §8, after the user's "Start DS2".
**The floor:** connector-core's `SecurityLabels` applies an intake's configured labels to a record's FHIR output after
the mapping and outside it (§5.3): on every resource (each entry's of a Bundle, or a lone resource) the
confidentiality in `meta.security` is raised to the floor's or added, and the floor's sensitivity, policy and handling
codes not already there are added, with their system and no display; a sender's label is never removed or lowered, so
the mapping's labelling down (ff) stops at the floor; the Bundle and the Composition then take the high-water
confidentiality, and the Bundle gets no sensitivity or handling code. JSON is read and written with Jackson (now a
direct dependency of connector-core), decimals exact, and an output the floor didn't change is kept byte for byte.
**The extension point:** `LabelSource`, a step before the floor for a later security labelling service, empty by
default: it is given a copy of the output, its labels are added by T2's rule and checked against the pinned list, and
a source that throws, or gives a code outside the list, fails the record. **The transform stage**
(healthcare-data-transformer, `MappingTransform.withLabels`, wired by `TransformConfiguration.labels`) applies the
floor of its own intake: a pipeline is one intake, named by `sdh.landing.intake`, else `sdh.telemetry.pipeline`
(`LabelSettings.stageIntake`); a transform stage with labels configured that can name neither refuses start under
every profile (`labels-codes`, on `sdh.telemetry.pipeline`). An output the floor can't label (not a FHIR resource or
Bundle, or `meta` or `meta.security` of the wrong kind) fails with the new `TRANSFORM_LABELS_FAILED`, logged
`transform.labels_failed` naming no value. A floor with labels joins the stage's settings digest, so the version (and
the Provenance plan's settings digest) changes with it; with none, versions and outputs are unchanged.
`sdh.labels.applied{intake}` counts records the floor changed. The Provenance resource the stage adds afterwards
carries the record's confidentiality only, as before. The admin commands' and control API's step
(`TransformAdmin.step`) applies the same floor, read from the command's settings, so its version stays the workers' (a
control API whose version differs is held for good, as found 2026-12-19). **The row:** the records table gains
`policy` (field 38, optional, added to existing tables at start), the privacy-law and policy codes (v3 ActCode, such
as `42CFRPart2`) of every resource after the floor, sorted, by commas (`RowLabels`); without a floor, those the set
labelled. `RecordTransform.Result.Made` carries `policy`; `RecordTransform.rowLabels` gives the intake's least labels,
which the record-stage library adds to every row by T2's rule, so a failed record, or one stored as it came, is as
restricted as a made one (`RecordBatchWriter.policy`, `CommittedRecords.Row.policy`, shown by the lineage view).
Tests: `SecurityLabelsTest` (9: a document labelled lower raised; a section labelling down stopped at the floor, a
higher one kept; nothing added twice and the same bytes at the floor; decimals kept; a stub source's labels kept,
raised, never lowered, on a copy; a failing or wrong source failing the record, naming no value; outputs it can't
label; digests and row labels), `LabelSettingsTest` (+1, the stage's intake), `RecordStageProcessorTest` (+2: every
row holds the intake's labels, made or failed; without a floor, the output's own policy codes), `MappingTransformTest`
(+2: the floor on mapping's 20 test documents, the Bundle only the high-water confidentiality, the version;
`TRANSFORM_LABELS_FAILED`), `ComplianceRulesTest` (+1, the intake named), `TransformAdminTest` (+1, a command's step
has the workers' version). Docs: DS4P-TAGGING.md (status, §5.3 as built, §8), STAGES.md §17.10.3,
DATA-FAULT-RUNBOOK.md, the transform README's failure codes, CONFIGURATION.md, SOAK-TESTS.md item 9, KNOWN-GAPS.md.
Not yet: facilities (DS3), split's and convert's rows and tier-0 views (DS4), CSV label columns (DS5), a sandbox run
(DS6).

Revision 2026-12-21 (jw), built: step DS1 of [DS4P-TAGGING.md](DS4P-TAGGING.md) §8, after the user's "Start DS1".
**The setting:** `sdh.labels.intakes.<intake>` with `declared` (`part2`, `specialty`, `none`), `confidentiality`,
`sensitivity`, `policy`, `handling`, `reason` and `facilities` (each by `organization.system`/`.value` or `prefix`),
read from the settings as the compliance profile reads them, in connector-core's `core.labels` (`LabelSettings`,
`Labels`, `Facility`, `IntakeLabels`, `Declaration`) so DS2's floor can use it without Spring. **The pinned list**
(`LabelCodes`): `hl7.terminology.r4#5.0.0`, US Core 6.1.0's terminology package; confidentiality `U` to `V`;
sensitivity, every selectable code under v3 ActCode's `_InformationSensitivityPolicy` (45); policy, under
`_ActPrivacyLaw` (10, `42CFRPart2` among them); handling, under `ObligationPolicy` and `RefrainPolicy` (49). The
design's T6 example `NOREDISCLOSE` isn't a v3 code; corrected to `NORDSCLCD`. **The checks:** `labels-codes` under
every profile, at every stage, and the one check that can't be waived (`ComplianceCheck.waivable`): an unknown
code, an unknown setting name under `sdh.labels.`, a reason over one line of 200 characters, or a facility told
neither or both ways; `labels-part2`, `labels-specialty`, `labels-reason` at transform (with a WSTL set), a facility's
labels counted with its intake's. Label settings are no longer looked at as endpoints: an identifier system may be an
`http` URI. **The label ledger** (`LabelLedger`, beside `SettingsLedger`, called by split, convert and transform at
start): each labelled intake's and facility's codes, reasons left out, in `sdh_labels_seen` by scope, with a mark row
holding the digest so a first start without labels is still recorded; `labels.configured` (the digest and count,
then each labelled entry's declaration and codes), `labels.changed` (`added`, `raised`, `lowered`, `removed`; a
lowering a warning with the intake's reason). T5's refusal, which the design gave no check ID, is
`labels-lowering`: under the profile an intake declared `part2` at the last start and lowered or removed refuses
start (`labels.lowering_refused`), the labels last seen kept; a mistaken declaration is corrected by waiving it with
the reason. New attributes `sdh.declared`, `sdh.label_codes`, `sdh.labels_digest`, `sdh.labels_reason`,
`sdh.facility`. **Left to DS4:** `labels-mismatch` (transform comparing split's and convert's digests), which needs
their schemas. Nothing labels a record yet (DS2). Tests: `LabelSettingsTest` (15), `ComplianceRulesTest` (2 new),
`LabelLedgerTest` (5).

Revision 2026-12-21 (jv), decided: [DS4P-TAGGING.md](DS4P-TAGGING.md), enforced feed- and facility-level DS4P
tagging, SOAK-TESTS.md phase 2 item 9, after the user's "Write the design doc". **Choices T1–T8 decided by the
user the same day, as recommended ("Accept all recommendation for this design phase"):**
a per-intake and per-facility setting (`sdh.labels`) declaring `part2`, `specialty` or `none` with the
labels every record must carry; applied at transform after the mapping as a floor (confidentiality raised, other
codes added, never removed); a new plain `policy` column on gold rows (`RecordsTable` field 38) for `42CFRPart2`,
sensitivity and handling codes staying inside the sealed record as (fe) and (ff) decided; the intake's declaration
known at split and convert so the tier-0 views refuse its records at every stage; checks `labels-codes`,
`labels-part2` (LOCKBOX.md's `restrictions-part2`), `labels-specialty`, `labels-reason`; forward-only changes, gold
never rewritten. Enforced in the stage processes, **not a sidecar**: its §5.10 gives the reasons (plaintext would
leave the process; one commit; no less bypassable; cost) and what would reopen it (inferred labels, buyer-owned
labelling code, a mandated policy engine, a stage off the JVM). A security labelling service (SLS), not built,
has its place fixed by the user the same day: right after semantic standardization, which here is the transform
mapping, and before the floor (its §5.3), through an empty `LabelSource` step DS2 leaves for it.
Steps DS1–DS6, one to two weeks; counsel's questions in its §7. Not built.

Revision 2026-12-21 (ju), built: step AL6 of [ACCESS-LOG.md](ACCESS-LOG.md) §10, after the user's "start AL6".
**The jurisdiction setting's checks:** with `sdh.compliance.jurisdictions` set, the profile asks the stages that keep
a subject register (split, by `sdh.split.format`; transform, by its WSTL set) for the register's KEK
(`access-log-register`); transform for `sdh.stage.access-log.accountable` (`access-log-accountable`) and another
stage's journal (`access-log-journals`, new: without one the log shows only transform's own events); a CSV split for
`sdh.stage.subject-columns` (`access-log-subject-columns`, waived with a reason when the rows hold no patient).
**The register's retention against the archive's** (`access-log-retention`) can't be read from settings, since the
journal's six years are the archive's lock, not a setting: `RegisterRetentionGuard` asks the store as the archive
opens (`ArchiveLock.period`: S3's default retention, GCS's locked period), and refuses a set
`sdh.access-log.retention` shorter than the lock, or any set retention when the store won't say; a register kept
until removed passes. `audit-archive` is the profile's own check, already in force. Landing and convert are asked
nothing. **Purge:** an item purge now keeps the item's register rows (`PurgePass.keeping`, `data.purged` names the
table in `kept`), unless `sdh.access-log.purge: remove`, which `ontario-phipa` refuses; before this the register,
having `item_id`, was purged with the rest. **Erasure:** both stages' `erase` drops the register with their tables,
and the certificate's `keks` names the register's KEK (`DataAdmin.otherKeks`), as set and as its rows were sealed.
**Review:** `access-log --review --from --to` (at most 92 days, a quarter; `POST /access-log/review`), no second
person, records no one as shown: `AccessReview` (connector-core) tallies the span's rows, and the events naming no
record (`AccessLogView.span`'s new `unnamed`), into one sealed summary of counts, principals and events
(`stage:chain:seq`, at most 1,000 a finding), never a patient: principals viewing more than `--threshold` (50)
people in a UTC day; views with no purpose, ticket or debug case, and, with `--purposes`, another purpose; views
under a case naming no grant; break-glass and plaintext restores. A log's rows gain `ticket`, `case`, `grant` and
`outcome` where the event has them. Tests: `ComplianceRulesTest.theAccessLogsSettingsAreCheckedWhereItIsKept`,
`RegisterRetentionGuardTest` (3), `AccessLogSettingsTest` (purge), `DataLifecycleTest` (a kept table; the register's
KEK on the certificate), `AccessReviewTest` (4), `AccessLogCommandTest` (a review). The sandbox run with
`ontario-phipa` on is AL6's too (`scripts/sandbox.sh access-log-check`). Its first try found a fault from AL4: a span's
log asked the journal who wrote each chain while its export held the connection, and a stage's admin pool has only
one, so the span (and the review) failed after the pool's ten-second wait. Each journal's writers are now read
between the passes (`AccessLogViewTest.aSpanNeedsOneConnectionAtATime`, on a data source that refuses a second).
It found a second, from AL3: the journal stores an event under `sdh.audit.` and its catalogue name, and the log
told kinds from the catalogue's, so every event was a handling: no views, so no view of a view, nothing for the
review. `AccessLogView.bare` gives the catalogue's name for the kind, the review and the BALP form; a row's `event`
stays the stored name (`AccessLogViewTest.theKindIsReadFromTheStoredName`; `AccessReviewTest` now with stored names).

Revision 2026-12-21 (jt), built: step AL5 of [ACCESS-LOG.md](ACCESS-LOG.md) §10, after the user's "start AL5".
**The access log's BALP form:** `access-log … --form balp` and `"form": "balp"` on both control API routes give FHIR
R4 AuditEvents after IHE BALP 1.1's patterns, one a line (NDJSON, sealed in parts as the JSON lines are; not a
Bundle, which couldn't be cut into parts). `BalpForm` (connector-core) turns each row into one event a person it
names, or one naming no patient if unresolved, with a stable ID (a name-based UUID of chain, number and person);
ACCESS-LOG.md §6.2 has the mapping (DICOM type, ISO 21089 subtype, action, agents and who asked, the stage's
workload as both agent and source observer, the patient, records, origin and journal event as entities, the
product's identifier systems under `…/fhir/sdh/sid/`). **No BALP profile is claimed:** BALP's Patient profiles are
RESTful interactions (`type` `rest`, a REST subtype, client and server agents) and every agent needs a network
address, which the journal never records; claiming them would be untrue. The HL7 validator, offline with BALP 1.1.4
from the package cache (`BalpFormConformanceTest`, opt-in: `-Dsdh.validate.balp=<validator_cli.jar>`), finds no
error in the events as given, and on copies claiming the nearest profile, errors only of those kinds; it fails if a
claimed profile isn't found, which first hid every check (the canonical names carry `IHE.BasicAudit.`). Two things
it caught were fixed: entities describing the records and the journal event are typed Other, not System Object, so
they aren't taken for BALP's one `data` entity; and the source's observer is the stage's workload, the same
reference as its agent, as `val-audit-source` asks. The form is audited (`format` on the command's audit and on
`access_log.produced`). Tests: `BalpFormTest` (4), `BalpFormConformanceTest` (1), `AccessLogViewTest` (a span's
rows as events), `AccessLogCommandTest` (6). Also: the transform application rebuilt on AL4's modules, 164 tests
passing. BALP 1.1.4, the current release, fetched into the cache on the user's "Download and recheck" (checksum
matching the registry's), gives the same result as 1.1.0; it also wants a REST subtype on Read and Update, one of
the same gaps.

Revision 2026-12-21 (js), built: step AL4 of [ACCESS-LOG.md](ACCESS-LOG.md) §10, after the user's "start AL4".
**A span's access log:** `access-log --from T --to T --ticket <ref> [--archive]`, at most 31 days, the caller's
key alone on standard input, and `POST /access-log/span`. It shows many patients, so it needs a ticket and **four
eyes** (`approval` is `FOUR_EYES` for a span, `NONE` for a patient's log; the CLI refuses it unless
`cli-four-eyes` is waived). `AccessLogView.span` gathers the items and records the span's events name (journal and
archive), refusing past 100,000 (`TooWide`), reads each register whole and matches the rows in memory
(`AccessSubjects.named`: the register is sorted by key, so nothing could be skipped by item, and Iceberg's UUID
bounds proved unreliable for an `in` filter on the `uuid` column), then gives each event a row with everyone its
records name, `unresolved` with no records and no origin where none is held. An archive chain still in the journal
is skipped, since prune removes whole chains. Events are covered through an index by record ID and item, which the
patient's log now uses too. **The control API** gains a kind of route, `HELD_SEAL`: an action (idempotency key,
four eyes) whose `sealTo` names one of the requester's keys, recorded with the operation; once approved, the runner
looks the key up again (one revoked or expired since fails the run) and holds the sealed parts, a JSON line each
(`part`, `jwe`), in `ControlResults` as a break-glass result is held, for the requester to fetch once at
`GET /operations/{id}/result` within the break-glass TTL. That fetch now needs the permissions the operation needed
(break-glass for a plaintext restore, as before; `phi.export` for a span's log). **Each run is an access in
itself** (ACCESS-LOG.md §6.3): it has an ID of its own, writes whom it showed to the transform stage's register
under that ID, a row a person, typed `access-log` (`AccessSubjects.recordShown`, the register's own key and KEK;
nothing where no register is kept), and emits `access_log.produced` (`kind` the mode, `item_id` the run, `count`,
`rows` the people shown, `recipient_key`, and the operator, requester, approver, ticket, operation and reason when
given), never naming a patient; a later patient's log covers it through the item and shows it as `viewed`
(`access_log.*`). The rows are written after the parts are sealed, so a run that can't write them fails, audited,
with its parts already given. Tests: `AccessLogViewTest` (6: the span, unresolved events, a view of a view),
`AccessLogCommandTest` (5), `ControlApprovalTest.holdsASpansAccessLogForASecondPerson` (ticket, own key, four
eyes, run sealed to the key; no stage KEK there, so it fails holding nothing, as the break-glass test does).
**Owed:** a span's held result fetched and opened end to end, with a stage KEK, at the sandbox level (the
Testcontainers pipeline has no transform stage); the whole-register read and a data key unwrapped a row, timed and
sized on AWS (KNOWN-GAPS.md §6, next-AWS-session item 7).

Revision 2026-12-21 (jr), built: step AL3 of [ACCESS-LOG.md](ACCESS-LOG.md) §10, after the user's "Start AL3".
**A patient's access log**: `access-log --patient [--from T --to T] [--archive]` (`AccessLogCommand`,
connector-stage) and `POST /access-log/patient`, sealed, `phi.export`, the caller's key and the identifiers on
standard input or in the body as `patients` takes them; `--archive` needs a span of at most 31 days. It runs at the
transform stage alone (`RecordStageAdmin` refuses elsewhere) and answers for the whole pipeline: **`AccessLogView`**
(connector-core) matches the identifiers' keys (jp) in split's register (the source namespace, `split_records`' ID
key) and transform's (gold's namespace and ID key), unseals the matched rows' subjects with the records' KEK
provider, then reads each stage's journal (`AuditTrail.find` over the items and record IDs, and with `--archive`
the archive's copies, deduplicated by chain and number) and gives one JSON line per event that covers one of the
patient's records: an event's `sdh.record_id` covers that record, its `sdh.item_id` the patient's records in the
item (only `sdh.seq`'s if it gives one). A row carries the kind (`disclosed`, `modified`, `viewed`, `handled`, by
the event's name), persons (the chain's stage, the operator, requester, approver, reader and the accountable role),
purpose, the subject (only the people looked for), types, categories, origin (split's row first), the records it
covers, and the event's chain, number and hash for `audit-verify`. Without `--from` the span starts a day before
the patient's earliest record landed; it ends five minutes from now. The command audits counts and the key's
fingerprint only (`outcome` patient, `count` rows); `access_log.produced` and the span mode are AL4's.
**Settings:** `sdh.stage.access-log.accountable` and `sdh.stage.access-log.journals` (stage → schema; each checked
as a schema name), stage settings so the admin context reads them; ACCESS-LOG.md's `sdh.access-log.accountable`
becomes the former. **Grants:** `postgres-layout.sql` makes `access_log_<p>`, marked `sdh:audit-reader` by a role
comment, with `USAGE` on landing's, split's and convert's schemas, and grants it to the transform stage's role
alone; `AuditTables.createIfMissing` grants `SELECT` on `sdh_audit_event` and `sdh_audit_chain` (never the seals) to
each marked role given the schema, at each start, so a database laid out again takes effect at the stages' next
start. The mark keeps the stage before, which has `USAGE` on the next stage's schema for its registry, out of the
journal. **Also fixed:** the layout's row-level security on the Iceberg catalog let split change only
`split_records`' rows, so split couldn't make `split_access_subjects` (an AL2 gap): it now also may change that
table's. **And** `SchemaReaders` grants a marked role nothing, so the reader role doesn't pick up the registry
reads the stage before is given. Tests: `AccessLogViewTest` (4: the join across two stages and keys, by value alone and patients kept apart,
an unknown patient and a span, the grant), `AccessLogCommandTest` (3), `StageRolesIT.theTransformStageAloneReadsEveryJournal`.
**Owed:** the harness's `audit` scenario extended needs a transform stage, which the Testcontainers pipeline lacks,
so it waits for the sandbox and AWS levels; the reference IAM doesn't yet let the transform role read the other
stages' archive prefixes, nor does the Terraform make the access-subjects KEK; the transform application (mapping
repository) was not rebuilt or run here.

Revision 2026-12-21 (jq), built: step AL2 of [ACCESS-LOG.md](ACCESS-LOG.md) §10, after the user's "Start AL2".
**The subject register**, `<stage>_access_subjects` (`AccessSubjectsTable`, connector-contract), written by the
split stage beside `split_records` and by the transform stage beside gold. Each record handled gives a row per key
of each identifier `SubjectReader` (jp) reads from it, or one row with no key if none: its item, seq, record ID,
generation, stage, types and their EHDS categories (`AccessCategories`: the defaults of ACCESS-LOG.md §5.3, with
`sdh.access-log.categories` entries `type=category` over them, `other` for none), intake (the stage's namespace),
format, landing and writing times. The identifiers, name and birth date are only in `subject`, sealed as a chunk is,
with a key derived for the record from a batch data key wrapped by the register's own KEK,
`sdh.crypto.keys.access-subjects-kek`, which `KeyMaterial` probes at start with the stage's own. Rows are
partitioned by `day(written_at)`, sorted by key (unresolved first), with a bloom filter on `subject_key`; a retry
may write a batch's rows twice, which a lookup dedupes. **Split** reads each small record's raw bytes on the worker
that encrypts it (`readAndEncrypt`, so the bytes are read once) and the unsplit record's too; a record over a chunk
is `unresolved`. **Transform** reads only the FHIR outputs it stores, not failures (split's rows cover them).
Both commit the batch's rows **before** its records (split after the checkpoint is prepared, through the shared
cross-pod committer when on; transform before the patient index), so a committed record always has its row; a
batch that fails after leaves rows, which the log keeps. **Turned on** by `sdh.compliance.jurisdictions`
(`ontario-phipa`, `eu-ehds`; an unknown name, or the list without the KEK, stops the stage at start;
`AccessLogSettings`, connector-runtime). Off, nothing is read or written, and no stage needs the new settings.
Split reads `sdh.stage.subject-columns` and `subject-category` for CSV. **Retention:** the stage's maintenance
removes whole days by `written_at` after `sdh.access-log.retention`, unset (kept) by default; it is not tied to the
records' retention, since the log outlives them. Purge and erasure of the rows are AL6's (`sdh.access-log.purge`,
the erasure listing); until then a purge leaves them, the PHIPA default, and destroying the KEK erases their
subjects. Tests: `AccessSubjectsTest` (5), `IngestPipelineTest.writesWhomEachRecordIsAboutBeforeItsRecords`,
`RecordStageProcessorTest.writesWhomEachFhirRecordIsAboutBeforeItsRecords`, `AccessLogSettingsTest` (3). Not yet
run on the sandbox: the cost of split's extra read is measured there with AL6.

Revision 2026-12-21 (jp), built: step AL1 of [ACCESS-LOG.md](ACCESS-LOG.md) §10, the first of phase 2 in the
order the user set the same day (SOAK-TESTS.md §4: access log, DS4P tagging, lockbox, data boundary, FIPS only if
decided; observability last). **`SubjectReader`** (connector-core, beside `DocumentIdentity`) reads whom a record
is about, for the subject register: C-CDA `recordTarget/patientRole/id` (root as `urn:oid:` or `urn:uuid:`, the
extension as value; a root alone is the value), the first `patient/name` and `birthTime`, never a guardian's or
provider's id; FHIR every `Patient` at any depth, its identifiers, first name and `birthDate`; a CSV row's
identifier columns (`sdh.stage.subject-columns`: a place from 0 or, with `csv.header`, a header name, each with an
optional `=system`), typed by `sdh.stage.subject-category` (default `csv`); X12 each `NM1*IL` and `NM1*QC`, its
`NM109` under `urn:x12:nm108:<NM108>`, its name and the `DMG` date after it. A record may name several people.
Types of information: C-CDA document and section codes (LOINC as `http://loinc.org|code`), FHIR resource types
(`fhir:Type`), the X12 transaction set (`x12:837`). Bounded (64 people, 32 identifiers each, 64 types, 1,024
characters a value). Reading never fails a record: anything unreadable is unresolved. `keys` gives two HMACs per
identifier under the ID key, label `access-subject` (system and value; value alone), so a patient named without a
system, or under a system another form writes differently, is still found. Not yet called by any stage: split and
transform write the register in AL2, which also reads the two settings. Tests: `SubjectReaderTest` (8).

Revision 2026-12-20 (jo), **proposed, not built**, after the user's "Write the design doc": **the lockbox**
([LOCKBOX.md](LOCKBOX.md)), item 4 of SOAK-TESTS.md §4 phase 2. PHIPA's lockbox (ss. 19, 20, 37(1)(a), 38(1)(a),
50(1)(e), 17; Part V.1 for the provincial EHR; O. Reg. 329/04 s. 6), HIPAA § 164.522, Part 2 §§ 2.26, 2.31–2.33,
2.51, GDPR Arts. 18, 19, 21 and EHDS Arts. 8–11 and 71, read 2026-12-20, ask for one thing: keep the data, don't
let it out except as allowed, override only on stated grounds, and record it. Proposed: a restrictions register
fed by FHIR `Consent` (from the custodian's consent system, or by an operator), resolved to gold records through
the patient index and at transform, enforced at `QueueReader` and the operator views, gold never rewritten; the
notice to the recipient (HL7 `REDACTED`) set per reader, since PHIPA requires it and EHDS Art. 8 forbids it; overrides on the DA5
grants; fail closed. Choices L1–L10 decided by the user 2026-12-21 as recommended (L7: consent overrides at most
7 days, off by default; L8: an unreadable register is an availability incident; L9: Part 2 handling only once
counsel confirms §8 Q6); counsel's questions in §8; build LB1–LB8, 4 to 5 weeks,
after AL6. Revised the same day after the IPC's lockbox fact sheet, Ontario Health's consent directive policy,
the IPC's 2021 review of it, OLIS's specification, HHS's FAQ and the 2024 Part 2 preamble: overrides time-limited
(8 h consent, 4 h risk of harm) with every legal ground always available, each restriction tested once resolved,
source-set blocks as labels, and Part 2 opened by a single TPO consent. Then after IPC decisions 84, 102, 118 and 144 (in a
law firm's summaries): every path tested, encounter scope, overrides record consent or purpose and re-authenticate,
an access flag to the privacy official, and the IPC's view that PHIPA needs reasonable steps, not a technical barrier. Then
after Decisions 102, 118, 148, 168, 192 and 290 in full: system limits are no defence, so a single named operator
can be blocked; restrictions on any purpose (168: education); bulk loads against one recipient (290).

Revision 2026-12-20 (jn), phase 1 of SOAK-TESTS.md, the user's choice ("In the producer report"): **a mapped
record's warnings reach the producer.** `producer-report --warnings` (and `GET /failures/report?warnings=true`)
adds to the sealed report each record the stage stored in the span with warnings: the pipeline's name for it
(`<item>:<seq>`), when it was stored, and each warning by severity, rule ID, line and column, as the stage keeps
them on the stored row (`issues`, (in)); never a value or a message's text. Opt-in, since warnings may be many; the
first 1,000 records, with `warningsTruncated`, and totals by rule. With `--csv` they come as a second CSV,
`warningsCsv`, a line per warning. `WarnedRecords` reads the stage's sink's plain columns in the span (`ingested_at`,
first chunk, issues kept, no error), the latest row of each document; convert and transform keep warnings, so only
they list any (`FailureAdmin.warned`, empty by default). Audited with `sdh.warned_count`. Tested by
`FailureCommandsTest.makesTheProducersFailureReportSealedToTheirKey` and `WarnedRecordsTest`. Not run on the
sandbox or AWS. Not done: warnings on the producer results queue as records map (the user chose the report only).

Revision 2026-12-20 (jm), phase 1 of SOAK-TESTS.md, the user's choice ("Fetch CRLs, cache OCSP, fail closed"):
**client certificates' revocation, fetched and cached.** Tomcat's own checks read the lists from a mounted file and
asked a certificate's OCSP responder on every handshake, with no cache. Now, with any check on, `ClientRevocation`
sets each TLS host's trust manager to the listener's `RevokingTrustManager` (`Control`, `Push`; Tomcat makes it by
class name, so each finds its trusted CAs and checker in a registry put there before the connector starts), which
validates the client's chain to the host's trusted CAs (PKIX, no revocation, client-auth purpose) and asks a
`RevocationChecker` about each certificate but the anchor. **Lists first:** the issuer's newest list that is
current (before its next update) and verifies with its key, from the file (`crl`, looked at every `crl-reload`),
from the addresses set (`crl-urls`, fetched every `crl-refresh`, 1 h), or with `crl-fetch` from the distribution
points the certificate names (fetched at first need, then on the schedule); a fetch that fails keeps the last list
until it lapses, and is tried again a minute later. **Then OCSP** (`ocsp`): the responder `ocsp-responder` names,
or the certificate's; the answer must be signed by the issuer or by a responder certificate the issuer gave the
OCSP signing purpose, current, and about the certificate; it is cached until its next update, at most
`ocsp-cache-max` (24 h), 5 minutes without a next update. Requests and lists are fetched over HTTP with
`revocation-timeout` (5 s), no redirects. **Fail closed:** a certificate whose status can't be had either way is
refused, unless `soft-fail` is set, which lets it in and audits it; the hipaa profile's new check
`revocation-soft-fail` refuses that unless waived by name (`sdh.compliance.waive.revocation-soft-fail`), and
counts `crl-urls` and `crl-fetch` as revocation checks for `control-revocation` and `push-revocation`. The
lists' and responder's addresses may be plain HTTP (signed by the CA, no PHI; RFC 5280 §4.2.1.13, RFC 6960),
so `transport-plaintext` passes them. **Seen:** `sdh.tls.revocation_checks` (by listener, result `good`,
`revoked`, `unavailable_refused`, `unavailable_allowed`, and source `crl`, `ocsp`, `ocsp_cache`, `none`),
`sdh.tls.crl_fetches` (by result), and the audit events `tls.certificate_revoked` and
`tls.revocation_unavailable`, at most one a minute for each listener and result, with the count since; nothing of a
certificate's subject. BouncyCastle's `bcpkix` becomes a compile dependency of connector-stage; the split stage's and the landing
node's poms declared it at test scope, which overrode that and left it out of their images, so a split control API
in mtls mode failed to start (found by `control-modes-check` on the sandbox, 2026-12-20): both now take it at run
time, and `RuntimeDependenciesTest` fails if an application narrows it to test scope again. The settings are under `sdh.control.auth.mtls.*` and `sdh.landing.http.mtls.*`: `crl-urls`,
`crl-fetch`, `crl-refresh`, `ocsp-responder`, `ocsp-cache-max`, `revocation-timeout`, `soft-fail`. **Changed for
a deployment that had OCSP:** a good answer is now reused until its next update, so a certificate revoked since is
let in until then (as OCSP's validity allows); set `ocsp-cache-max` shorter to see a revocation sooner. Run on the sandbox 2026-12-20: `control-modes-check` 22/22 (a revoked
certificate refused, `tls.certificate_revoked` audited with source `crl`) and both harness levels. Tested by
`RevocationCheckerTest` (a list fetched and fetched again, a distribution point, a lapsed list refused and soft
fail let in, the responder set and its cache), `ControlServerTest` (the cache through Tomcat, and a certificate
with no answer refused once the responder is gone), `PushMtlsApplicationTest`, `ComplianceRulesTest`. Not done:
delta lists, indirect lists, a nonce; not tried against a real CA's responder, nor fetched lists in a cluster; not run on AWS.

Revision 2026-12-20 (jl), phase 1 of SOAK-TESTS.md, the user's choice ("Postgres row security"): **each stage may
change only its own rows of the Iceberg catalog.** A JDBC catalog keeps every namespace's tables in the same rows,
so any stage's login could repoint another stage's table at other metadata (IDENTITY.md §2.3). `postgres-layout.sql`
now turns on row-level security on `iceberg_tables` and `iceberg_namespace_properties`: every role may read every
row, as before; the landing role may add, change or remove rows of its namespace (`<p>_landing`), split only its
`split_records` and convert only its `records` in `<p>`, transform only its gold namespace's (`sdh-gold`,
`<p>_fhir`); split and convert may add `<p>`'s namespace properties, nobody else's, and change none. The names are
the reference settings'; a pipeline that sets others gives them as psql variables. A change that would make a row
another's is refused (`WITH CHECK`); another's rows aren't there for it to change. `postgres.sql`,
`postgres-stage-roles.sql` and `postgres-relayout.sql` all include the layout, so a database laid out before takes
it from `postgres-relayout.sql` (UPGRADES.md §3.11). The catalog role, which owns the tables, isn't held to it. The
sandbox's and PoC's main pipelines still share one catalog role, so it applies to the reference layout: buyers'
databases and the harness's. Tested by `StageRolesIT.eachStageChangesOnlyItsOwnCatalogRows` (7/7 with the upgrade
scripts); the harness passed on Testcontainers and the sandbox on it, 2026-12-20. Not run on AWS. Not done: a REST catalog with grants per principal.

Revision 2026-12-20 (jk), phase 1 of SOAK-TESTS.md, "performance first": **the ends a restore lost are sent again
in minutes, not reconcile cycles.** The drill A3 (jh) showed split's duties sending lost item ends at about 16 a
minute: each read landing's `landed_items` table alone (a refresh and a scan for one item, about 3.7 s), and the
resender ran only after the reconciler, every 15 minutes, so each link of a chain of lost ends waited a pass.
`ItemEndResender.Resend.prepare` now reads what a run needs for all its items first: split's
`ItemSplitter.prepareEnds` reads the items' summaries in a few scans (`LandedItems.summaries`, 200 items a scan) and
`resendEnd` uses them, falling back to its own read for one missed. The resenders run beside the claim sweep, every
minute (`ItemEndResender.INTERVAL`, or the sweep's interval where it is set), not after the reconciler. A run that
finds nothing wanted is one indexed query. Tested by `ItemEndResenderTest.preparesTheRunOnceBeforeSending` and
`ItemLanderTest.readsSeveralItemsSummariesInOneScan`; the stage suites pass. To be timed on the next AWS drill.

Revision 2026-12-20 (jj), phase 1 of SOAK-TESTS.md, "performance first": **transform's count of gold reads only the
files a slice can hold.** Its count read gold with a scan per hourly slice, filtered by `item_id`, which Iceberg
plans against every data file of the table (90 s for a day of 35,000 items, 7.8 s for an empty day on AWS, about
10 hours for a 15M day). `GoldFiles` plans the period once: files of partitions from an hour before the period on
(`ingested_at`), with their column statistics, keeping each file's `item_id` bounds (UUIDv7 IDs, the top bit clear,
handled as apache/iceberg#14216 needs); a slice then reads only the files whose bounds overlap its range, 16 at a
time, projected to the columns it counts, through `DataFileRows`, and keeps the rows in range (first chunk, no
error). A table with delete files is read by a scan, as before. The loader's page listing (`records`) uses it too.
Tested by `GoldFilesTest` and `OutputAccountingTest`; not yet measured at size. Not done: counting only the
snapshots since the last count.

Revision 2026-12-20 (ji), after the user's "Fix it now": **a period with an open failure at transform couldn't
close** (found in (jh)). Gold counted an item's total as still to come until the transform stage sent its end, and
transform doesn't end an item while a record of it has an open failure, so `AccountingBalance` kept the period open
instead of closing it with the failures as exceptions, as AC3 decided. Gold now marks such an item held
(`PointTally.Item.held`, set by `OutputAccounting.item` when the registry holds a record of it as `FAILED` and its
end isn't sent): left out of gold's in digest, as before, but not awaited, the transform stage's own count naming
the failure. An item not ended for any other reason is still awaited. Tests: `OutputAccountingTest`
(`doesNotAwaitAnItemHeldByAnOpenFailure`, `closesAPeriodWithOpenFailuresAtTransform`, each failing without the fix);
the core and stage suites pass (431, 306). The control harness can't cover it, its pipelines having no transform
stage; the next AWS run should show the day's period closing with exceptions. PIPELINE-ACCOUNTING.md §10.2 says so.

Revision 2026-12-20 (jh), the AWS session after the user's "Start the AWS session" (PERFORMANCE.md §16). **A
pipeline name with a hyphen couldn't start its stages on AWS:** the PoC's Application files named the shared control
schema `control_${PIPELINE}`, and `control_ccda-push` isn't a schema name Postgres takes (`AccountingDuty.of`,
"Invalid schema name"); they now use `control_${ICEBERG_PREFIX}`, the pipeline's name with underscores, as the
harness and sandbox already did (`deploy/aws/k8s/pipeline/*-application.yml`). **Run on the PoC:** P2 at 35 a
second (33.2 documents a second, p99 124 s, $14 a million) and Q2 at 100 (64.4, p99 320 s, $8), both exactly once
with the pipeline's accounting balanced at every hop and agreeing with the load test's verdict; transform about
0.15 CPU-seconds a record after the mapping repository's speed-up (0.21–0.22 before). Drill A3 again with (jd), a
split pod force-killed mid-load: restore to resume in 20 minutes, the redo at thousands of items a minute, nothing
lost, every hop balanced; its last 2,657 items took the reconcilers 75 minutes more (KNOWN-GAPS.md §5). The control
harness's 15 scenarios at AWS level, all passed; the network-policy check, 30 probes, all as expected. Point F's
receipts through the transform stage's CLI (`accounting-gold`, `accounting-delivered`, with `--break-glass`, as the
hipaa profile asks of an action outside the control API): two record IDs rejected, then accepted late, the period's
delivered count following. **Found** (KNOWN-GAPS.md §5): a period with an open failure at transform
can't close (fixed in (ji)), gold counting the items transform hasn't ended as totals still to come; transform's count scans gold's
Iceberg table (90 s for a day of 35,000, so too slow for the 15M sizing); the reconcilers' tail after a restore.

Revision 2026-12-20 (jg), after the user's "Build and test first", before the AWS session: what that session
would otherwise have found at AWS prices. **A control API on a signed-set pipeline was held for good**: the transform
stage's version names its set's signer (`/signed-…`, AC1's set-version check) but `TransformAdmin`, the step of the
admin commands and control APIs, was built without it, so its release never matched its workers'
(`control.version_held`); `TransformAdmin.step` now builds it as the workers do (transformer repository,
`TransformConfigurationTest`), found by the sandbox's debug-access check, 140 of 140 after it. **Tooling for what
had none:** `scripts/fhir-loader.py`, a stand-in for the buyer's FHIR loader (lists gold's records and reports
receipts with a client certificate, point F); `sandbox.sh accounting-check` (`scripts/accounting-check.py`):
accounting on the demo pipeline with transform and gold, the loader's receipts, closed periods and a drill at gold,
which the harness can't show (its pipeline has no transform stage); the load test's report balances each day of
the run from the stages' scheduled counts, with the landing node's `accounting` query in its pod (an action such as
`accounting-count` needs break-glass under the hipaa profile, so it waits for the duties' counts), and sets
landing's count against its own verdict (PIPELINE-ACCOUNTING.md §10; `SDH_LOAD_ACCOUNTING=0` leaves it out); `sandbox.sh key-overlap-check`, KEYS.md
§5's inbox key replacement with an overlap (gj) on convert, untried on a cluster before; and `sandbox.sh
split-kill-check`, a split pod killed with no grace while an item is `SPLITTING`. SANDBOX.md describes each.
**What they found.**

- **Landing's scheduled count never ran on the sandbox.** The demo pipelines' lease tables name no schema, so the
  landing node's audit schema is null: its tables are found on the search path, as `AuditTables` and `PurgeRequests`
  already allowed. `LandingAccounting` refused a null schema, the duty logged only `NullPointerException` every
  15 minutes, and no period could balance or close. Fixed: a null schema is the search path
  (`LandingAccountingTest.countsTheSameWithNoSchemaNamedOnTheSearchPath`). `accounting.count_failed` now logs
  where it was thrown (`thrown_at`, `thrown_from`: frames, no message). The AWS PoC's lease table names no schema
  either, so Saturday's AWS session would have found the same. The reference settings and the Testcontainers
  harness name one (`landing_<pipeline>.sdh_lease`), which is why the harness passed there.
- **Gold may hold a record ID more than once**, and `delivered` miscounted it. A document sent twice makes the same
  records. `delivered` took each hour slice's distinct IDs, so an ID in three slices counted three times (7 IDs,
  21 `in`, one rejected ID three failed). It now counts each gold record, as gold does, each taking its ID's one
  receipt, and matches receipts against gold across slices by 64-bit fingerprints, to find receipts for records gold
  lacks (PIPELINE-ACCOUNTING §15.2). HIPAA-OPERATIONS §3.5 tells loaders to report each ID once, and the stand-in
  does.
- **`audit.archive_failed` gave only the exception's class.** The sandbox harness's landing node failed every
  archive with `S3Exception`, and nothing said why. It now adds the store's HTTP status and error code
  (`service_status`, `service_code`), read from the cloud SDK's exception without the SDK in `connector-core`.
  That showed 500 InternalError, and SeaweedFS's log "create 7 volume, created 0" for `sdh-harness-audit`: the
  demo's buckets held 42 of its 50 volumes, each bucket taking 7, so the harness's third bucket had none. Every
  write to it failed, so the harness's audit scenario failed, and so did its accounting close, which writes the
  signed report there. A sandbox limit, not a product fault: `-volume.max` is 80 (SANDBOX.md), 40 under
  Testcontainers (20 before). The Testcontainers harness's retention and erasure timed out twice on an S3 write
  after 13 scenarios passed, for a reason not yet seen; it now saves each service's log (Vault's aside) beside the
  stages' (`target/harness/<run>/logs`).
- **The collector and producer could stop convert scheduling.** On the 3-node sandbox they were required only to
  keep off convert's node. With convert held, they could be placed beside the landing pod, and then convert had no
  worker and stayed Pending, after the harness (the demo's) and during it (the harness's). A first fix kept them
  off landing too, which failed the same way. They are now required beside a split pod, replaced by stopping the
  old pod first, and `release_demo` stops them for a while if a demo stage still has no room (SANDBOX.md "Memory").
- **The key-overlap check's exit-time clean-up ran after its locals were gone** (`p: unbound variable`): its normal
  end cleared only the RETURN trap. It clears both.
- **`accounting-check`'s closed-period and drill steps need a period that ended 2 days earlier,** counted while the
  sandbox ran; a freshly started sandbox has none. They are reported untried then, not failed; the harness's
  accounting scenario closes and drills 1-minute periods.
- **After the fixes (rerun 3, 2026-12-20): every step passed but `accounting-check`'s balance.** The harness's 15
  scenarios passed under Testcontainers and on the sandbox, and so did check, key-overlap, split-kill, the in-pod
  admin CLI, point F and debug-access. Today's period stayed OPEN with split→convert and convert→transform
  differing, and `accounting` named why: 11 split items and 12 convert items ended at 03:05 by the images built
  2026-12-13, before accounting, so they carry no `passed` count and are counted as stuck. That is UPGRADES.md
  §3.10 step 3's case (account from the first whole period after the upgrade), met because the sandbox took the
  release mid-day. Not a fault; a period with no such items is still to be shown balancing on the sandbox, as the
  harness shows it on a fresh pipeline.
- **A pod's admin CLI needs `--operator`**, and under the hipaa profile an action needs `--break-glass`.
  HIPAA-OPERATIONS §3.5 gave neither; it now gives both.

Revision 2026-12-16 (jf), **proposed, not built**, after the user's "Design the view": **the access log**
([ACCESS-LOG.md](ACCESS-LOG.md)). It is for Ontario's PHIPA s. 10.1 (enacted, not proclaimed) and the EHDS logging
component (Annex II point 3.2, from 2029 or 2031): a log that names, for every instance PHI is dealt with, the
type of information, when, who, whose, and (EHDS) its origin.

- **The journal stays free of PHI.** The log is a sealed view joined on request from the journal (and its archive)
  and a new **subject register**. The register is written by split (from the source form) and transform (from the
  FHIR output) with each batch, beside the patient index. For each record it holds:
  - keyed hashes of the patient's identifiers;
  - the identifiers themselves, sealed under a KEK of their own;
  - categories mapped to EHDS's priority categories;
  - the origin.
- **The register is kept as long as the journal,** so the log outlives gold's retention.
- **Who may ask:** one patient under `phi.export`; a span, the IPC's copy, with a ticket and four eyes.
- **Output:** JSON lines or FHIR AuditEvents after IHE BALP's patterns (no BALP profile claimed; (jt)). The transform stage's control API answers for the pipeline.
- **Turned on** by a new `sdh.compliance.jurisdictions` (`ontario-phipa`, `eu-ehds`) with its own checks.
- **Decided by the user the same day** ("Confirm all three"): a register rather than looking patients up on
  demand, a reader at each stage, a jurisdiction setting. Counsel's questions are in its §9.
- **Build steps** AL1–AL6.


Revision 2026-12-14 (je), part AC1 of pipeline accounting (PIPELINE-ACCOUNTING.md §10), after the user's "I would
like to work on accounting, from AC1 to AC7", built in part. The open questions of §9 answered by the user; Claude's
choices, for review: each stage counts its own point from its own schema, with no new rights, and an item's period
comes from its UUIDv7 ID. **Built:** `connector-core`'s `accounting` package: `AccountingPeriod` (UTC days by
default, a zone and a divisor of a day as settings to come), `SetDigest` (4,096 buckets of count and XOR of
SHA-256s), `PointCount`, `PointTally`, `AccountingCounts` (`<control schema>.sdh_accounting_count`, also in
`deploy/reference/postgres-layout.sql` with its grants), `AccountingBalance` (BALANCED, OPEN or UNEXPLAINED, each
stage's own sum and each adjacent pair's digests), and `SplitAccounting` (point C, in items); `connector-stage`'s
`StageAccounting` (point D, in records, for convert and transform). What an item's end passed on is now noted with
it, so a count needs no keys: `split_item.passed` (written in the save that numbers a clean item's completion, or in
`announced` with a final `item.split`; no added statement) and `stage_item.passed` (in `markCompleted`).
`LandingAccounting` (point B, after the user's "Yes, do point B"): every item ID the ledger, `landed_items` (the ID
column only) or `item.abandoned` names, an hour at a time; a ledger row is passed on, and needs its bytes or a done
purge, else it is unbalanced; bytes with no ledger row are in progress; refusals with no item ID come from the audit
journal by when. A count gains `refused` (landing only). `OutputAccounting` (point E, after the user's "Yes, do
point E"), in `connector-stage`, not the transformer repository as first planned, since gold is the transform stage's
`records` table and its registry, both from shared code here: each place (item, number, generation, line) in gold
needs a stored registry row, else made without evidence, and each stored row a place in gold, else lost; an item
whose end transform sent comes into gold as `<item>:<n>`. A count's units may now be checked before what they came
in as is final (`PointTally`). The commands (after the user's "Yes, do the command"): `accounting-count` (operate,
an action) and `accounting` (view, a query), `AccountingCommands` over a new `AccountingAdmin` that landing's,
split's and the record stages' admin contexts implement; routes `POST /accounting/counts` and `GET /accounting`;
the control API fills `--schema` from `sdh.control.shared-schema` as it fills the export sign-off, never from the
caller; a new audit field `sdh.period`; `AccountingCounts.table` now refuses a schema that isn't a plain name.
`SplitAccounting` lost an unused `periods` argument. Buyer's guide: HIPAA-OPERATIONS.md §3.5. The set-version
check (2026-12-15, after the user's "start set-version test" and their choices: the signer in the version, an
unsigned set counted apart): `OutputAccounting` reads each gold row's `stage_version` and `ingested_at` and needs
the version let in by then (`stage_release`, 5 minutes' skew), else the item is unbalanced; `SIGNED_BY`
(`/signed-`) marks a signed set; `PointCount.unsignedSet` and the table's `unsigned_set` count the rest apart, and
the balance names them. In `healthcare-data-transformer`, `MappingTransform.withSignedBy` and
`TransformConfiguration.signedBy` add the signer's key digest to the version, the candidate set's version alike,
and provenance reuses the same check.
UPGRADES.md §3.10 says how to take it. Tests: `AccountingPeriodTest`, `SetDigestTest`, `StageAccountingTest` (each
state counted, an unbalanced item, split against convert balanced and then an item lost between them, on Postgres),
`LandingAccountingTest` (each kind of arrival, on Iceberg in memory and Postgres), `OutputAccountingTest` (gold
place by place, a reprocess's second line, balanced with transform's count), `AccountingCommandsTest` (counts
kept and replaced, the balance read back, periods and wrong options), and the operations, OpenAPI, identity and
audit-catalogue checks. The transformer repository compiles
against it unchanged. Tests added for it: `OutputAccountingTest`
(versions let in, too late, never, within skew, unsigned) and `MappingTransformTest` (a signed set's version).
The harness scenario `accounting` (2026-12-15, after the user's "Yes, write
it"; CONTROL-API-DESIGN.md §14) counts and balances through the control API; it passes on Testcontainers and on the sandbox (2026-12-15, the
table made by the count there), the
balance open as no harness pipeline has a transform stage. `accounting-count` now makes the table where it is
missing (`SchemaChanges` skips it where the reference layout made it), as the sandbox's stages make the shared
schema's tables themselves. **Left for AC1:** moving the load test's verdict onto the commands, on the next AWS run.

**AC2** (2026-12-15, after the user's "AC2 first", under PIPELINE-ACCOUNTING.md §9's answers of that day; §11):
every stage counts on a schedule, and the period's report is read through the control API. `AccountingSettings`
(`sdh.accounting.*`: zone, length, interval 15m, deadline 24h, grace, stuck) and `AccountingDuty`, a thread on
every pod that counts only while the pod holds the stage's duties (`StageDuties.holding()`, new; the landing node
while it holds its intake's lease): the period under way and each that ended within the deadline, oldest first,
through the counters `accounting-count` uses. The workers read the shared control schema from
`sdh.control.shared-schema`, as the control API does; unset, the duty is off with a warning. The landing node and
the transform stage count from tables loaded afresh, never refreshing those their intake or worker commits
through. `AccountingCounts.createIfMissing` also makes the schema, looked for first. The reads: `accounting-periods`
(`GET /accounting/periods`) and `accounting-report` (`GET /accounting/periods/{period}`), with each point's Merkle
roots over its 4,096 bucket digests (`SetDigest.merkleRoot`, `merklePath`, `verify`). Every reference, AWS and
sandbox worker settings file sets the schema and the defaults; the sandbox passes `CONTROL_SCHEMA`. The harness
`accounting` scenario reads the report and the list. Docs: HIPAA-OPERATIONS.md §3.5 (the settings, what each
means, reading the books, the roots), DEPLOYMENT's settings, INSTALL-AWS, UPGRADES §3.10 step 4, the four kit
READMEs, CONTROL-API-DESIGN, IDENTITY, AUDIT-EVENTS. Tests: `AccountingDutyTest`, `SetDigestTest` (roots and
proofs), `AccountingCommandsTest` (periods and report). Passed 2026-12-15: the full suites, the Testcontainers and sandbox harness (`load`, `accounting`), and on the sandbox's harness pipeline each stage (landing, split, convert) counted yesterday's and today's periods on its own a minute after taking its duties, in 3 to 82 ms with no load. **Left for AC2:** its cost at 15 million a day, on the
next AWS run; the report's versions in force and resend links (§11.2).

**AC3** (2026-12-15, after the user's "Yes, start AC3" and four answers that day, PIPELINE-ACCOUNTING.md §9, §12):
closing. The landing node closes (`AccountingCloser`, run after each of its scheduled counts through
`AccountingDuty.closeWith`): a period settles once every point of `sdh.accounting.stages` (new; all five by
default, `[landing, split, convert]` for a pipeline with no transform) counted it a minute after it ended and
nothing is in progress, and closes when the counts' fingerprint is the same at two runs; `CLOSED`, or `CLOSED WITH
EXCEPTIONS` with a failure open or an unexplained line. The report is signed as a compact ES256 JWS by the
pipeline's accounting key (`sdh.accounting.key`, landing only, loaded by `KeyMaterial.ownSigner` where the message
signing key is held, probed at start), written with the unsigned JSON to the audit archive under
`<shared schema>/accounting/` (`AuditArchive.writeObject`; the archive is required with the key), noted in
`sdh_accounting_period` (`AccountingCloses`; landing writes, every stage reads) and audited
`accounting.period_closed` with `sdh.report_digest`. Past the deadline: `LATE`, `accounting.period_late` once,
the gauge `sdh.accounting.late_periods` and the rule `SdhAccountingPeriodLate`; a late period is counted until it
closes, a closed one never again (`AccountingDuty.due`). Record stages' `RegistryPruner` holds an item's rows while
its period isn't closed (a UUIDv7 bound, `lowestAt`; nothing pruned while unknown), and a stage refuses
`retention.after` under the deadline and a day. The reads give each period's standing and the signed report's
digest and place. Keys: `aws_kms_key.accounting` in the reference keys/ (landing alone signs), the PoC's
persistent Terraform (`<p>-accounting`, `harness-accounting`; applied), the sandbox's Vault (`<p>-accounting`)
and the Testcontainers harness. The harness targets on Testcontainers and the sandbox count one-minute periods every
15 seconds (`Target.closesPeriods`), and the `accounting` scenario waits for its periods to close. Docs:
HIPAA-OPERATIONS.md §3.5 (the key, the archive's six years, standings, checking a report, retention), DEPLOYMENT,
INSTALL-AWS §4.3 (eight aliases, exporting the public half), UPGRADES §3.10 step 5, KEYS, OBSERVABILITY,
AUDIT-EVENTS §5.4, the kit READMEs. Tests: `AccountingCloserTest`, `RegistryPrunerTest`, `AccountingDutyTest`.
Passed 2026-12-15: the Testcontainers harness (`load` 21 s, `accounting` 127 s): the landing node closed the
scenario's period, five items, `CLOSED` with a signed report; the full suites; and the sandbox's harness pipeline,
images rebuilt (`load` 14 s, `accounting` 134 s, its periods closed by the landing node with the Vault accounting
key). **Left for AC3:** the AWS run (the PoC's accounting keys applied first), and acknowledgement of a period
closed with exceptions (AC4).

**AC4** (2026-12-15, after the user's "Committed, start AC4" and four answers that day, PIPELINE-ACCOUNTING.md §9,
§13): amendments and acknowledgement. Periods `CLOSED WITH EXCEPTIONS` with failures open (`open_failures`, new on
`sdh_accounting_period` with `unexplained`, `amendments` and the acknowledgement's columns, added where missing by
`AccountingCloses.upgrades`) are watched by split, convert and transform: each duty's `Watcher` reads its own
`stage_failure_event` rows of the period's items after the close and its open failures now
(`AccountingChanges.since`), and keeps both in one transaction (`sdh_accounting_change`, `sdh_accounting_open`).
The landing node's closer reads them in one snapshot and signs each period's new changes into its next amendment
(`<period>/amendment-<n>.jws`, chained by `previousSha256` to the report or the amendment before; up to 1,000 changes
listed a stage), notes it on the period's row, which goes back to `CLOSED` once nothing is open and no line was
unexplained, and audits `accounting.period_amended`. `accounting-acknowledge` (landing only; new permission
`accounting.acknowledge`; `POST /accounting/periods/{period}/acknowledge`, `ticket`) acknowledges once, needing four
eyes where the period closed with an unexplained line; the closer signs it (`<period>/acknowledgement.jws`), and a
gauge `sdh.accounting.unacknowledged_periods` (setting `sdh.accounting.acknowledge-within`, 3 days) feeds the rule
`SdhAccountingPeriodUnacknowledged`. Fixed on the way: an approved (four-eyes) operation is bound again without the
stage's shared schema, so the control service now gives an accounting operation the schema there too. Reference
layout, role mappings (`sdh-accounting-reviewers`), the harness's `REVIEWER`, and the `accounting` scenario's
exceptions part. Docs: PIPELINE-ACCOUNTING §13, HIPAA-OPERATIONS §3.5, UPGRADES §3.10 step 6, IDENTITY (the
permission, the mapping, four eyes), IDENTITY-PROVIDER, CONTROL-API-DEPLOYMENT, CONTROL-API-DESIGN, DEPLOYMENT,
OBSERVABILITY, AUDIT-EVENTS, KEYS, the OpenAPI contract. Tests: `AccountingChangesTest`, `AccountingCloserTest`
(amendments, acknowledgement), `AccountingCommandsTest` (acknowledgement). Passed 2026-12-15: the full suites
of every changed module; the Testcontainers harness (`load` 17 s, `accounting` 252 s: the failing document's
period closed with exceptions, was acknowledged, and was amended to `CLOSED` 15 s after the decline, its
acknowledgement signed); and the sandbox's harness pipeline, images rebuilt (`load` 15 s, `accounting` 262 s).

**AC5** (2026-12-15, after the user's "Committed. Start AC5." and answers that day, PIPELINE-ACCOUNTING.md §9,
§14): the producer's control totals, point A. The landing node keeps what producers declare in the shared schema
(`AccountingDeclared`: `sdh_accounting_batch`, `sdh_accounting_declared`; `Declarations` at the intake): manifests
(`Manifest`, `<anything>.sdh-manifest`, JSON, schema in docs/schemas) read once ready and never landed, their files
named by the keyed hash of their reference and matched as they land or, when they landed first, from the ledger
(`LandingLedger.firstOf`); push requests' `SDH-Batch` / `SDH-Document-Count` and
`POST /intakes/<intake>/batches/<batch>/close` (`PushController.close`, under the push's security rule); queue
attributes `sdh_batch` / `sdh_batch_count` (`BatchService`); a table's snapshot as a batch of its added files, each
declaring its record count (`IntakeSource.declared`, `IcebergTableSource`). The landing node counts point A beside
its own from the same items (`LandingAccounting.countWithProducer`, `ProducerAccounting`, stage `producer`); split
counts items, and push batches closed with documents, that differ from those declared (`SplitAccounting`, given the
shared schema). Two new count fields, `undeclared` and `mismatched` (columns added where missing). The balance shows
the producer's point first and never links it; anything not as declared closes a period with exceptions. Settings
`sdh.landing.declarations` (`allowed`, `required`) and `sdh.accounting.declaration-wait` (6 h). Fixed on the way:
a verdict's counts kept their order (`Map.copyOf` had none), so a signed report lists its roots alike every time.
The harness targets gained `pushTo`, and the `accounting` scenario pushes under a batch and closes it. Docs:
PIPELINE-ACCOUNTING §14, HIPAA-OPERATIONS §3.5 (what producers send), DEPLOYMENT, UPGRADES §3.10 step 7,
AUDIT-EVENTS (four events), the manifest schema, the landing settings files. Tests: `ManifestTest`,
`ProducerAccountingTest`, `StageAccountingTest.countsItemsUnlikeTheirDeclaration`,
`IntakeServiceTest.readsManifestsAndMatchesTheirFiles`. Found by the first harness run: a 6-hour wait is longer
than the harness's 10-minute deadline, and the landing node refused to start; the wait unset is now 6 hours or the
deadline if shorter, and the settings files leave it unset. Passed 2026-12-15: the full suites of every changed
module (1,086 tests); the Testcontainers harness (`load` 17 s, `accounting` 282 s: the batch closed once, the
periods closed, the one with exceptions amended); and the sandbox's harness pipeline, images rebuilt (`load` 15 s,
`accounting` 268 s).

**AC6** (2026-12-15, after the user's "Committed. Let's start AC6." and four answers that day,
PIPELINE-ACCOUNTING.md §9, §15): point F, the buyer's delivery of gold. The transform stage serves its loader, under
a new permission `accounting.deliver`: `accounting-gold` (`GET /accounting/periods/{period}/gold`, gold's records of
a period by item, number and record ID, a page at a time, `OutputAccounting.records`) and `accounting-delivered`
(`POST /accounting/periods/{period}/delivered`, up to 10,000 receipts, each accepted or rejected with the HTTP
status; new route input `RECEIPTS`), kept in `sdh_accounting_receipt` one row a change (`AccountingReceipts`). The
transform stage counts point F, `PointCount.DELIVERED`, beside gold from the same reading
(`OutputAccounting.count(span, Delivery)`): accepted passes, rejected is failed and open, not reported is
`undeclared` where the period isn't waited for and in progress, then not delivered (failed and open), where it is,
and a receipt of a record gold didn't make is `mismatched`. A period is waited for with `sdh.accounting.receipts:
required`, or once any receipt of it arrives; the wait is the deadline less an hour. Shown last in the balance,
never linked. Receipts after a close: `DeliveryWatch`, on the transform stage's duty, counts the period's delivery
again and keeps each record's change since the close (`AccountingChanges.Change` gains `recordId`, the table a
`record_id` column) and the records open now; the closer now amends any closed period with changes pending
(`AccountingCloses.amendable`), and an amendment no longer clears a period closed with something not as declared.
Reference layout, role mappings (`sdh-fhir-loader`), the harness's `LOADER`. Docs: PIPELINE-ACCOUNTING §6 and §15,
HIPAA-OPERATIONS §3.5 (what the loader reports), DEPLOYMENT, UPGRADES §3.10 step 8, IDENTITY, IDENTITY-PROVIDER,
CONTROL-API-DEPLOYMENT, CONTROL-API-DESIGN, AUDIT-EVENTS, the OpenAPI contract, the transform settings files and kit
README. Tests: `AccountingReceiptsTest`, `OutputAccountingTest` (delivery, pages, receipts after a close),
`DeliveryCommandsTest`. Found by the first harness run: binding runs before the permission check, so the refusal at a
stage without gold moved from binding to running, and a viewer is refused 403 before it. Passed 2026-12-15: the full
suites of every changed module (1,094 tests); the Testcontainers harness (`load` 21 s, `accounting` 232 s: a viewer
denied gold's list, the loader refused at convert); and the sandbox's harness pipeline, images rebuilt (`load` 15 s,
`accounting` 298 s). Harness pipelines have no transform stage, so point F's count runs only in the unit tests until
an AWS run.

**AC7** (2026-12-15, after the user's "Yes, start AC7" and three answers that day, PIPELINE-ACCOUNTING.md §9,
§16): the buyer runbook, docs/ACCOUNTING-RUNBOOK.md (who does what, the operations lead's daily review, each
exception with who acts, finding an unexplained item, sign-off, the privacy official's weekly review, the
quarterly drill, what to keep), linked from HIPAA-OPERATIONS §3.5. Two commands on every stage
(`DrillCommands`, through `AccountingCommands.all()`): `accounting-bucket` (`GET
/accounting/periods/{period}/buckets/{bucket}`, `pipeline.view`) lists one bucket's identifiers at each point, the
naming of an unexplained item §10.3 meant and that wasn't built; `accounting-drill` (`POST
/accounting/periods/{period}/drill`, `pipeline.operate`, `itemId`, `ticket`) recounts a period leaving one item
out and balances that against the kept counts, `CAUGHT` where a link newly differs in the item's bucket, keeping
and signing nothing. Both use `CountProbe`, a `ScopedValue` every `PointTally` reports to. Fixed on the way: the
buyer guide sent failures to HIPAA-OPERATIONS §7 (backups); now STAGES.md §15. Docs: PIPELINE-ACCOUNTING §9 and
§16, HIPAA-OPERATIONS §3.5, IDENTITY, AUDIT-EVENTS, CONTROL-API-DESIGN, the OpenAPI contract, KNOWN-GAPS. Tests:
`AccountingCommandsTest`, `OperationsTest`, the harness's `accounting` scenario. Passed 2026-12-15: the full
suites of every changed module (1,095 tests); the Testcontainers harness (`load` 17 s, `accounting` 252 s: a viewer
denied the drill, the drill at split `CAUGHT`, the bucket at landing naming the item); and the sandbox's harness
pipeline, images rebuilt (`load` 15 s, `accounting` 283 s).
Then, at the user's "Fix it now": the read commands and the drill balanced over every stage while the closer used
`sdh.accounting.stages`, so a closed period read `OPEN` in a pipeline without transform. `accounting`,
`accounting-periods`, `accounting-report`, `accounting-drill` (and the others sharing the period options) take
`--stages`, checked by the new `AccountingBalance.stages` that `AccountingSettings` now uses too; the control API
binds the stage's `sdh.accounting.stages` and gives it, as it gives `--schema` (`ControlService.accounting`). Tests:
`AccountingCommandsTest.balancesOnlyThePipelinesStages`; the harness's `accounting` scenario now checks a closed
period's report reads `BALANCED`. Passed 2026-12-15: the full suites of every changed module (1,096 tests), the
Testcontainers harness (`load` 21 s, `accounting` 277 s) and the sandbox's, images rebuilt (`load` 15 s,
`accounting` 252 s).
Then the manuals (user, 2026-12-15: "ensure the operations, and installation manuals and associated runbooks
provide instructions on the setup and scheduled duties"): HIPAA-OPERATIONS §1 gains the operations lead, FHIR
loader team and producer contact, and a new §1.1, every recurring duty in one table (daily, weekly, quarterly,
yearly, after upgrades) with who and where; INSTALL-AWS §5.5, accounting before real documents (reviewers,
producer agreements, the loader's identity, alerts, the calendar, and proof after the load: a period closed, its
report in the bucket, the first drill `CAUGHT`); UPGRADES §3.10 step 9; deploy/reference/README.md's accounting
section; the loader named as a client certificate on the mTLS control API, a token needing a person's MFA.

Revision 2026-12-15 (jd), after the user's "Can we fix the reconciler scan as well?": the third drill A3 on AWS (KNOWN-GAPS.md §5) found the redo after a restore waiting on the reconcilers' search for what was missing, which took 29 minutes a pass at convert. `CommittedRecords.committedBetween` read the stage before's table through Iceberg's generic reader, every data file of the lookback whole, the records' encrypted content too, one after another, on the duties pod. It now plans the span's files from the table's metadata, and reads, 16 at once on virtual threads, only each file's footer and the pages of `item_id`, `record_id`, `chunk_index` and `ingested_at` (`DataFileRows`, the ranged reader a message's rows are read with); a file with deletes against it still goes through Iceberg's reader. Test: `CommittedBetweenTest` (40 files, multi-chunk records, the same answer as a scan). Not yet run on AWS: drill A3 again, in the next session. Also, the same day: **the reconciler counts only what it completed.** Its pass on transform logged `completed=14333` while the registry's completed count didn't move: `StageWorker.completeDue` answered `DONE` for an item that was only progressed, one with a record failed (done, but never complete, by design), and the reconciler counted and audited `stage.item_completion_recovered` for each. `completeDueItems` now says which items it completed, and only those are counted and audited (`RecordStageTest`, the failed-record case). **The PoC's audit archive takes a prefix per database** (`$STATE/audit-prefix`, written by `poc.sh reset` and `harness-up`). **The kits' deployed YAML blocks are checked** (`UpgradeGuideTest.theDeployedBlocksAreKubernetesResourcesOnly`): a settings example fenced plain `yaml` had gone into the landing Deployment on AWS.
Revision 2026-12-14 (jb), after the user's "Build the reconciler change": the convert and transform stages' redo
after a restore read by the pool, not the duties pod. Drill A3 again (ja) found split's redo through its pool done in
under 20 minutes, but convert's and transform's about 20 items a minute: their reconcilers read every missing record's
full row from the stage before's table on the duties pod (`CommittedRecords.withCorrections`, 250m CPU) before
sending it, and transform's 604 expired claims were rebuilt there too. **A `record.recovered` now only names:** up to
100 items, each with the names of its records in the registry or with none, for every record the registry doesn't
know when the message is taken (`ConnectorMessage.RecordRecovered`, ID `rv-` and a SHA-256 of what it names; at
most 1,000 items or names). The reconciler sends the items it finds short without reading a row
(`StageWorker.sendRecovered`, at most 100 items, and 100 names, a message). The pod that takes one reads those items'
rows in one scan (`ReprocessInputs.recovered`, `SourceInputs`), keeps the records asked for, or those its registry
doesn't know by then, and processes them as rebuilt, 100 a batch, after the rest of its batch; a failed read is
audited `stage.batch_failed` and the message tried again. **The claim sweep sends by name too,** with the records'
names, and doesn't send a record again for 15 minutes (`RecordReconciler.SENT_HELD`), so a sweep a minute later
doesn't repeat what is still on the queue. A stage without its own input works as before, on the duties pod. Tests:
`StageReprocessTest` (`sendsRecoveredRecordsToItselfAndTakesThemAsTheRecords`, `takesOnlyTheRecordsARecoveredNames`,
`sendsABatchsWorthOfItemsOrNamesAMessage`, `takesARecoveredRecordOnlyFromTheStageItself`) and
`ConvertStageTest.reconcilesByNameThroughItsOwnInput`, which reads a real `split_records`. Not yet run on the sandbox
or AWS; drill A3 again is owed (KNOWN-GAPS §5).

Revision 2026-12-14 (ja), the AWS session for drill A3 and the harness ("Committed. Run it."). **The restore fetched too much:** `restore.yaml`'s fetch synced every archived WAL segment, three timelines and 12 GB, onto Postgres's 10 GB volume, and failed; it now reads the base backup's start from its manifest and fetches only the timeline histories and the segments from there on, of that timeline or a later one, archived no later than 15 minutes after the target, after checking they fit with a GiB to spare. **A resume at the node limit:** `apply.sh` under `SDH_POC_RESUME` waited for each stage's whole rollout, which KEDA had scaled to its backlog; one transform pod Pending at the cluster's node limit failed `db-resume`; on a resume it now waits for one pod up. **Drill A3 again** (35,000 items at 100/s, T 200 s in): restore 2 min 21 s, the four checks and repairs passed by 13 minutes after it (split's repair 8.5 minutes), split's redo through its pool done within 20 minutes; convert and transform stalled at about 20 items a minute, their reconcilers reading each missing record's row on the duties pod before sending it (a thread dump: `CommittedRecords.withCorrections` under `RecordReconciler.reconcile`), deferring for `BACKLOG`, and transform sweeping 604 expired claims on its duties pod; stopped after 65 minutes (convert 30,787 of 35,000, transform 16,360). **Harness at the AWS level:** 13 of 13, the producer's report opened (iz), control APIs at most 315 MiB. HIPAA.md §11.4 A3, HIPAA-OPERATIONS.md §7, KNOWN-GAPS §5, CONTROL-API-DESIGN.md §15.12.

Revision 2026-12-14 (iz), after the user's "Yes, build both": two gaps the AWS session's harness run left. **The producer's failure report on AWS:** the AWS harness pipeline had no producer key, so the failures scenario left the report untried; `deploy/aws/k8s/harness/apply.sh` now makes one (`$STATE/harness/results-producer.pem`, a test key) and pins its public half at the convert stage (`SDH_RESULTS_RECIPIENT_*`, results left off), and `AwsTarget.producerKey()` reads it (`AwsTargetTest.readsTheProducersKeyPairOrNoneIfMissing`). **The control pods' memory on AWS:** the PoC has no metrics server; `scripts/harness.sh aws` now samples the harness namespace from the kubelets every `SDH_HARNESS_SAMPLE_SEC` (30) seconds with `resources.py`, and writes its report to `control-harness/target/harness/aws-<time>/resources.txt`. CONTROL-API-DESIGN.md §15.12, KNOWN-GAPS §5. Neither yet run on AWS: the next session's harness run.

Revision 2026-12-14 (iy), after the user's "Yes, build it": the redo after a restore shared by each stage's pool. Drill A3 found the work since T redone one item at a time on each stage's duties pod (about 8 s an item at split, about two days for a mid-load T). Each reconciler now sends what it finds to its stage's own input instead, where the stage has one (`sdh.stage.reprocess`): `SplitReconciler` an `item.recovered` (the item's `item.landed` rebuilt from its `landed_items` summary row) for items never split and those stalled; `RecordReconciler` a `record.recovered` (the record's input rebuilt from the stage before's table), a batch of 100 at a time. Each is sealed to the stage and signed by it, and taken only when so signed (`wrong_signer` otherwise); any pod takes it as the message inside, a record noted as rebuilt so a failure is still audited `stage.placement_unknown` (`StageProcessor.rebuilding` and `rebuilt`, now called by the worker). The audit events are as before. KEDA scales on them as on any backlog, and `BacklogWatch` holds the reconciler back while they drain, as they are older than its grace. A stage without its own input works as before; expired claims are always taken on the duties pod. This was STAGES.md §5.3.12's plan, never built until now. Contract: two message types, sent only by a stage to itself; a pod of an earlier release that gets one during a rolling upgrade refuses it, and the next reconcile run finds the item again. Tests: `FileConnectorApplicationTest.sendsTheItemsItFindsToItsOwnInput`, `StageReprocessTest.sendsRecoveredRecordsToItselfAndTakesThemAsTheRecords` and `takesARecoveredRecordOnlyFromTheStageItself`. DEPLOYMENT.md, STAGES.md, DATA-FLOWS.md, HIPAA-OPERATIONS.md §7, HIPAA.md §11.4, KNOWN-GAPS §5. The control harness's `restore` scenario (T with two items in flight and after it) passes on Testcontainers and the sandbox; on Testcontainers its stage logs show the split reconciler sending both items and returning at once, and the split worker splitting them together from its input 9 s later. The convert stage had nothing to redo there (split sent its records again), so `record.recovered` is shown by the unit tests only. Drill A3 on AWS is owed again.

Revision 2026-12-14 (ix), the AWS session of the week's plan, after the user's "Yes, run it": items 1 to 8 on the PoC (`poc.sh up --long-test`, about 8.5 hours, then `down`). The upgrade in place and a restore to before it passed. Performance with the current set (PERFORMANCE.md §15): S1 at 35/s 33.1 documents a second, p99 111 s, $15 a million; S2 at 100/s 37.0, Spot-starved; S3, its rerun, 53.7, p99 374 s, $8 a million; exactly once, nothing left, in all three. A4 passed: six data files deleted by hand, each named by the check and brought back by the repair. A3: the database restored to a point in the middle of S2 in 3 min 47 s, every stage checked and repaired whole (split 10 min 12 s), but the redo since T, by the reconcilers one item at a time, would have taken about two days, so it was stopped: a gap (KNOWN-GAPS.md §5). The patient lookup at size: 2,000 records in 472 s. The control harness at the AWS level: all 13 scenarios pass, the producer's failure report untried (no producer key there). **Fix:** `poc.sh db-resume` lifted the stages' KEDA pauses before landing started, and landing's standby was left `Pending`; `apply.sh` now lifts each stage's pause as it applies the stage, after landing (`SDH_POC_RESUME=1`); its run after A4 brought everything up at the first try. HIPAA.md §11.4 (A3, A4), HIPAA-OPERATIONS.md §7 (the landing node stopped for the check, the redo at size, the timings), KNOWN-GAPS §5 and §6, AWS-POC.md.

Revision 2026-12-13 (iw), step 6 of the week's plan, after the user's "Committed. Start step 6.": the sandbox sweep of the week's work. `up`, `deploy`, `check`, `scale-demo`, `gateway-check` and the sandbox harness (all scenarios) passed at the first run; `debug-access-check` and `control-modes-check` passed after these fixes. **The replay** (`ReplayTrace`) marked only `check::warning` and `check::error` as raising an issue, so after step 1 (rule IDs) a failed record's replay kept its first 1,000 calls alone; it marks `check::ruleWarning` and `check::ruleError` too (`SetReplayTest.marksACheckThatNamesARule`). **The check script** (`scripts/debug-access-check.py`): its sample fix edits the care team check as the set now writes it, under the same rule `CARETEAM-2`; it asks for the producer's report over instants, not dates (a date is its start, so a span ending today left today out); it expects `control.producer_report`, as every operation through the control API is audited, and DEBUG-ACCESS.md §13.19 and UPSTREAM-CORRECTIONS.md say so. **The sandbox** (`scripts/sandbox.sh`): `control-modes-check`'s second control API for the split stage runs at 768 MiB, as `gateway-up`'s does (the README's 1,536 since 2026-12-02 didn't fit beside the harness pipeline); the transform stage's control API is stopped before its sign-off setting changes (`control_env`), since rolling it needs room for a second 1,536 MiB pod; a pod that doesn't start prints the scheduler's events. AWS is still owed.

Revision 2026-12-13 (iv), step 5 of the week's plan (KNOWN-GAPS §5), after the user's "Start step 5.": a bulk retry, and `correct` retired. **Bulk retry:** `retry-run` (`RetryRunCommand`; `POST /retry-runs`, `GET /retry-runs/{runId}`) retries in one run a stage's `FAILED` failures, chosen by error code, the version that failed them and when they failed, oldest first, at most 1,000 a run (100 unless given), never a declined one; `--dry-run` lists them and needs only `pipeline.view`. The run is recorded first (`stage_retry_run`, its reason encrypted and re-keyed with the others, `StageKeys`), then each failure is retried as `retry` does, its `stage_correction` row naming the run (`run_id`); a failure changed meanwhile, or whose content is gone, is skipped and counted. `failure.retry_submitted`, `failure.retried` and `failure.retry_failed` carry `sdh.run_id`; `--status` counts a run's retries by state. Two departures from the plan: no intake selector, since the fail store keeps no intake, and no cancel, since the run submits while the command runs and the stage's workers take each retry within a renewal interval; the dry run and the limit are the guard. **`correct` retired** (decided 2026-12-09: the pipeline edits no data): removed from every stage's commands and the control API, with its `RECORD` body input; corrections submitted before stay as they were, a pending one still applied, applied ones linked and listed; `export` stays, for diagnosis. STAGES.md §15.6c and §15.6e, the three stage READMEs, DATA-FAULT-RUNBOOK.md, CONTROL-API-DESIGN.md, CONTROL-API-DEPLOYMENT.md, IDENTITY.md, AUDIT-EVENTS.md, the OpenAPI file and KNOWN-GAPS §5 updated. Tests: `FailureCommandsTest.retriesTheFailuresChosenInOneRun` and `takesNoCorrectionButKeepsOneSubmittedBefore`, `ControlActionsTest.retriesInARunAndTakesNoCorrection`, `OperationsTest`, the split stage's `AdminCommandsTest` (a correction submitted before is still applied); the harness's `failures` scenario tries a dry retry run and declines the failure for its producer. Not yet run on the sandbox: step 6.

Revision 2026-12-13 (iu), part 4f of the producer failure report (STAGES.md §15.9), after the user's "Start 4f.": the guide for buyers and producers, UPSTREAM-CORRECTIONS.md (D23): the pipeline's name for a document (`<item>:<seq>`), what the producer receives (receipts, results, the sealed failure report and how to open it), what they send back at each intake (the push `Replaces` header, the `.sdh-replaces` marker for files and CSV, a table append's `sdh.replaces`, a queue's `sdh_replaces`), what then happens, the cases with no link, the operator's steps and the limits. Linked from DATA-FAULT-RUNBOOK.md (§8, §9, §16), INTAKE-ONBOARDING.md (§2 step 7), DEBUG-ACCESS.md §13.19 and the stage READMEs. The control harness's `failures` scenario now expects a whole item resent to supersede the split failure (part 4b), and tries a document resent alone at the convert stage, the waiting list and, where the target pins a producer's key (`Target.producerKey`, Testcontainers), the report opened as the producer would. The sandbox pins a producer's key at the transform stage (`sdh.results.recipient`, results off), and `debug-access-check --producer-key` makes the transform stage's report, opens it and checks every issue from report mode. Fixed with it: the split stage never superseded a failure by a resend that split clean, whole item or document (the fast path skipped the fail store, and the check asked for `COMPLETED` while the end is first sent `ARCHIVING`); found by the harness's `failures` scenario on Testcontainers, fixed in `ItemProcessor` and `SplitMessages.splitToTheEnd`, tested by `ItemProcessorTest.supersedesWhatACleanResendCorrects`. And the stage messages' codec dropped a record's link when the document came in no queue message, so a pushed or marked document's `<item>:<seq>` never reached the convert and transform stages; `PayloadCodec` now writes it for every record (`ContractRoundTripTest`). Not yet run on the sandbox: step 6.

Revision 2026-12-13 (it), part 4e of the producer failure report (STAGES.md §15.9), after the user's "Start 4e.": the producer's failure report. `producer-report --from --to [--csv]` (`GET /failures/report`, `pipeline.operate`), made at each stage, lists the failures in the span declined for the producer and not superseded: per document `<item>:<seq>`, the record's format and the document's own identity (`DocumentIdentity.parts`, in memory and in the sealed report only), the item's SHA-256 and landing time, where it starts and failed, its queue message, the error and rule, and every issue by severity, rule ID, line and column; at the transform stage from the set loaded again in report mode (`RecordTransform.reporting`, `MappingTransform`, one at a time in a pod), elsewhere as kept on the row. JSON or CSV, with totals, signed with the stage's key and sealed to the producer's key pinned by `sdh.results.recipient` (`ProducerSeal`), which the split stage now takes too. The fail store lists them with `listForProducerBetween`; `FailureAdmin` gains `failedDocument`, `issueRun` and `producerSeal`. The transform stage's admin wrapper passes the new methods on. Audited `admin.producer_report` (span, key SHA-256, count). Tests: `FailureCommandsTest.makesTheProducersFailureReportSealedToTheirKey`, `MappingTransformTest.listsEveryIssueReportModeRaisesForTheProducersReport`, `DocumentIdentityTest`. Not run on the sandbox or AWS.

Revision 2026-12-13 (is), part 4d of the producer failure report (STAGES.md §15.9), after the user's "Start 4d.": the waiting view. Each record stage reads a document's own identity (`DocumentIdentity`: C-CDA `setId` or `id`, X12 `CLM01`, FHIR Bundle `identifier`, a CSV key column named by `sdh.stage.identity-column`) from the form it has the record in, and keeps it only as an HMAC under the pipeline's ID key, label `document-identity` (§7.3, as the patient index's keys), on the record's registry row (`identity_digest`). `waiting [--days <n>]` and `GET /failures/waiting` list failures declined for the producer and not superseded, with up to 5 later documents of the same digest as suggested resends, for an operator to confirm before `resolve --by`; never content or an identifier. Also fixed: an output the step made lost its record message's `Replaces` (4b), so a resend passing a record stage after conversion or mapping didn't supersede its failure.

Revision 2026-12-13 (ir), part 4c of the producer failure report (STAGES.md §15.9), after the user's "If I have committed, start 4c.": two operator actions for a failure no link resolved. `resolve --by <item>:<seq>` supersedes a failure, open or declined, by `RESEND`, naming the document the producer confirms resent it, only once that document has passed the stage (each stage's `FailureAdmin.passage`: the registry's newest object for record stages, the checkpoint and fail store for split; for `--seq -1`, an item ended there with no failure open or declined); never by content, never by the failure's own item. `close --agreed` supersedes one by `AGREEMENT`, for a producer who can't say which document resent it. Both keep the ticket, from standard input, encrypted as a reason; audited `failure.resolved` and `failure.closed` with how and by what, never the ticket. Control API `POST /failures/{itemId}/{seq}/resolve` and `…/close`; the API description now also lists decline's `category`.

Revision 2026-12-11 (ij), built, after the user's "Yes, build it" on publishing the source of the customer images' base with each release: `scripts/base-sources.py` fetches, checks and bundles the source of every OS package the customer images hold, and `sign-release.sh` signs and verifies the archive with the tarballs (§14.2, "Source of the base image"). Whether it is published or kept behind a written offer, and the offer's wording, stay with counsel (KNOWN-GAPS §2).

Revision 2026-12-10 (ii), built, after the user asked for a check that the deployed containers carry proper licensing attribution, then "Yes, fix 1–5": §14.2. All nine images (each stage's customer and service images, and the WSTL set kit's) were built and their `/app/legal/` read: the stages' attribution was complete, byte for byte what each jar's check passed. Five gaps were found and closed or recorded. **The kit's FHIR validator** (`validator_cli.jar`) is shaded: it bundles 101 components but keeps one LICENSE (Lombok's) and one NOTICE (HttpCore's), and `THIRD-PARTY-KIT.txt` said only "Apache-2.0". A new transformer module, `wstl-set-kit-notices`, depends on exactly the jar's manifest Class-Path, and the build kit's attribution steps write its `THIRD-PARTY.txt`, carried by the kit as `legal/THIRD-PARTY-VALIDATOR.txt` with its texts: each component's own NOTICE (Apache POI's, among those the shading lost), elections (javassist: Apache-2.0), copyright lines, and Saxon-HE's source, which the MPL-2.0 requires. The licence policy gained names (MPL-1.1, Unicode-3.0, the Indiana University Extreme! Lab licence 1.2 that XPP3's sources carry, whose POM calls it Apache-1.1, its text in `src/license/texts/`), per-component BSD variants from each project's LICENSE, and ten copyright lines; `sdh.license.packaging-extras=false` for a module that isn't a repackaged application. The connectors' and the stage's `THIRD-PARTY.txt` are unchanged. **The transform stage had no attribution test:** the transformer's own `ThirdPartyAttributionIT` checks its jar as the connectors' does, and the validator's entries against its manifest, so a new validator fails until they are named; `-Pdist` and `-Pimages` run it with `-DskipTests`. **Images:** `scripts/check-image-legal.sh`, run by `build-image.sh` on every image it builds (and so shipped in the build kit), reads `/app/legal/` out of the image: labels, our LICENSE and NOTICE, `THIRD-PARTY.txt` (and the kit's two), decisions, texts, the SBOM, and every installed OS package in `os-packages.txt` with its copyright file present. **Third-party images** the pipeline runs but the vendor doesn't distribute are listed with their licenses in `deploy/reference/README.md`. **Recorded in KNOWN-GAPS §2:** the GPL source offer for the customer images, and the WSTL sets' and templates' license (`mapping/LICENSE` is a placeholder). Then, after the user's "Yes, add them" (2026-12-11): `wstl-set-templates` carries our proprietary LICENSE and a NOTICE under `META-INF/`, as the connectors' jars do, until the sets' license is decided; its NOTICE and the transform stage's credit the LOINC and UCUM codes the templates hold.

Revision 2026-12-10 (ih), built, after the user asked to close two limits the runbook's new tier table found (DATA-FAULT-RUNBOOK.md §14.3) "this week": [DEBUG-ACCESS.md](DEBUG-ACCESS.md) §13.18. **The replay's calls:** it kept the first 10,000, and the US Core set makes about 760,000 on a sample, so the trace ended in the header. `ReplayTrace.Calls` now keeps the first 1,000 and the 100 before each call raising an issue (`check::warning`, `check::error`), up to 20,000 so kept, each numbered, the raising call marked; a call's name and place are looked up only when kept. **Coverage with a signed set not yet deployed:** `coverage` of an item takes `set` and `signature`; the set must be signed by one of the stage's signers (`sdh.transform.wstl-signers`), since a set could write a value into an output path's name and coverage shows those names, so an unsigned set stays the replay's, at tier 2. One at a time in a pod; the report's version names the set; audited with its digest and signer (`sdh.set_signer`). A verifier sees a fix on the real record at tier 0 between signing and deploying (DATA-FAULT-RUNBOOK.md §15). Connectors: `RecordTransform.candidate`, `CandidateSet`, `RecordStageAdmin.candidate`, `CoverageCommand`, `ControlRoute.Input.SEAL_SIGNED_SET`, `Attr.SET_SIGNER`; transformer: `MappingTransform.candidate`, `withSigners`, `TransformConfiguration.signers`, `SetSignature.signature(byte[])`. Tests: `SetReplayTest.keepsTheCallsBeforeAnIssuePastTheFirst`, `CandidateSetTest` (3), `CoverageCommandTest` (2). Not run on the sandbox or AWS.

Revision 2026-12-10 (ig), built, after the user asked for real examples of the artefacts that find a fault in a WSTL set and then said "Yes, fix both": [DEBUG-ACCESS.md](DEBUG-ACCESS.md) §13.17. A planted producer fault (an allergy onset with a no-break space and a dash) in the public myra-jones-v7 sample was found from tier 0 alone, and showed two faults and a weakness. **The US Core set lost a date it couldn't read without a word**, and a TS-form value that is no date (`20241301`) failed the whole section: `common/date-checks.wstl` (mapping) now walks the document's time elements once and warns at each element whose date is left out, or only partly used, with its line and column and never the value; `ToDate` gives nil for a date that doesn't exist; the Patient's own `birthTime` warning gives way to it, and the document's `effectiveTime` is warned of only when partly lost (one that can't be read stays the Composition's error). New fixture `date-forms`; three documents' issue baselines change, all truly; no Bundle changed. **`set-coverage --against` couldn't tell a faithful synthetic copy from one without the fault:** it compared no counts, and a pair is found by equal text, so a reformatted date has none. The coverage report (connectors' `CoverageReport`) gains `output`, each output path with its count, summed as the rest; `set-coverage` compares every count when the copy is of the item's size (the same values at each path) and says when a smaller copy was compared without them. Cost, by the set's benchmark alternated without and with the walk: within the runs' spread in time (−4% to +6%), +2% to +4.5% in memory allocated, once elements that hold no time are skipped (12% to 18% before). KNOWN-GAPS.md §5 gains the row on the transform stage keeping no warning. Docs: DEBUG-ACCESS.md §5.1, §8.3, §13.17; DATA-FAULT-RUNBOOK.md §10.5; the set's README ("Data checks"); the transform stage's README. Tests: `CoverageReportTest.countsTheOutputsPaths`, `SetCoverageTest.comparesCountsForACopyOfTheItemsSize`, the set's `MappingTest` (390).

Revision 2026-12-08 (if), built, after the user's go-ahead for the rest of the debugger's list ("Also do item 5"): [DEBUG-ACCESS.md](DEBUG-ACCESS.md) §13.16. **An unsupported record's coverage:** `CoverageReport.stored(seq, contentType, mapping)` (connectors), filled by `RecordStageAdmin.cover` from each record's message; the report's records carry `contentType` and `mapping` (a name that isn't plain written `other`), and the sums gain a `mapping` section, so tier 0 says why a record ended `TRANSFORM_UNSUPPORTED`. The transformer's `set-coverage` takes each record as the item's report says it was stored, or `--mapping <name>`, or else the set's one mapping, ends one the set doesn't read `TRANSFORM_UNSUPPORTED` as the stage does, and names a copy stored otherwise as a difference. **Sandbox check:** `debug-access-check` pushes a restricted copy of myra-jones-v7 and an item of 1,000 small documents, and tries a restricted record at tiers 0 and 1, lineage past 1,000 forms, a grant revoked mid-call, and tier 0x with a sign-off set on the transform stage's control API (unset after). KNOWN-GAPS.md §5's row on access to a failure's content removed (DEBUG-ACCESS.md §1). DATA-FAULT-RUNBOOK.md §1's table gains de-identification (§ 164.514(a)–(b)) and § 164.530(j), and its pointers are corrected (§2.1, §12, §9.14); §9.5 covers an unsupported record. Tests: `CoverageReportTest`, `SetCoverageTest.endsARecordTheSetDoesntReadAsTheStageDoes`.

Revision 2026-12-08 (ie), built, after the user's "for DA4, we may create a draft form" and their choices (build the export as well, refer to agreements by ID, Markdown in its own folder, buyer-operated only): build step DA4 of [DEBUG-ACCESS.md](DEBUG-ACCESS.md), the tier 0x export form (§5.2, §13.15). `shape` and `coverage` (one, or a span) take `exportForm` (`--export-form --sign-off <reference>` in a pod); the view is tier 0 as it is, marked `"tier":"0x"` and carrying `"signOff"` (`ExportForm`, connectors' `shape` package). Through the control API the reference is the stage's setting `sdh.control.debug.export-sign-off` (`ControlSettings.Debug`, checked at start), added by `ControlService` with `AdminArgs.withOption`; a caller can't give one, and unset the call is refused, `403 export-form-not-signed-off`. New audit field `sdh.sign_off`; `sdh.tier` gains `0x`. The signed form is the buyer's and never in the product. New [agreements/](agreements/README.md): drafts for counsel of the privacy official's sign-off (0X), a debugging-support schedule to the BAA (DS, DS-1 to DS-16), and the buyer's agreements register; DATA-FAULT-RUNBOOK.md gains §2.1 (the agreements a step needs, by kind and clause) and cites them in §3, §9.3, §9.12, §11.3, §12, §13; SUPPORT-AND-DEBUG-ROLES.md §4, HIPAA-OPERATIONS.md §9, CONTROL-API-DEPLOYMENT.md §4, AUDIT-EVENTS.md, VENDOR-COMMITMENTS.md V1a, the OpenAPI document and the security docs index (D21) point to them. Tests: `ExportFormTest`, `FailureCommandsTest.givesTheExportFormWithItsSignOff`, `ControlSealedTest.stampsTheExportFormWithTheStagesSignOff`; `debug-access-check` asks for it where unset.

Revision 2026-12-08 (id), built, after the user's "Read coverage first": DEBUG-ACCESS.md §12's question on read coverage's limits. **A value only tested, or only hashed, is no longer counted as read.** `ReadTracking` gives each input value one use, the first that applies: `READ` (its text, number or truth taken by anything but a test, or text made of it), `TESTED` (only compared, or tested for presence, truth or type), `KEYED` (only its hash taken), `UNREAD`. A test is told by its caller, found by `StackWalker` past the accessors and any wrapper passing the call on: an `equals` method, or the runtime's `isTruthy`, `isBoolean`, `isString`, `isNumber`, `isTruePrimitive`; an accessor that gives nothing (a text's number) only tests. Before, a field a set only tested in a condition counted as read, so coverage could hide a dropped field. `unread()` is every value not read; `use(path)` is new. The coverage report's `input` entries gain `tested` and `keyed` (`CoverageReport.Use`, connectors); `read` counts only values read. `set-coverage --against` compares each path's uses, reading a report without the new counts as before. The replay's `unread` entries carry `use`. The WSTL set kit passes a column only tested with the note `coverage.field_tested` (a code translated by conditions is only tested yet in the output), and its pass line counts "only tested"; its guide (§9) says so, and that a column used only for `kit::Id` counts as read (its text is in the id), correcting the guide. Over the US Core set's 19 synthetic documents 1,184 values counted as read before are only tested (template roots, status and mood codes, but also `telecom.use`, `addr.use`, `administrativeGenderCode.code`), 14 only keyed; output unchanged, no measurable cost. Tests: `ReadTrackingTest`, `ReadCoverageTest.countsValuesOnlyTestedOrKeyedApart`, `SetReplayTest`. Not done: a function that tests a value's text (`matchesRegex`) still reads it. Docs: DEBUG-ACCESS.md §5.1, §8.3, §12, §13.2, §13.9, §13.12, §13.13; DATA-FAULT-RUNBOOK.md §10.3, §10.5, §10.7; WSTL-SET-KIT.md §4.3, §11; the kit's GUIDE.md §9 and codes table.

Revision 2026-12-08 (ic), built, after the user's go-ahead ("Yes, start DA7a"): **build step DA7a of [DEBUG-ACCESS.md](DEBUG-ACCESS.md), a synthetic copy's coverage.** Not in quickrun, which can't depend on the transformer's read tracking or the connectors' coverage report: the transform image gains `set-coverage <set> <record.json>... [--against <report.json>]` beside `set-digest`, printing the set's digest line and the records' coverage as the stage's `coverage` gives it (the two share `ReadCoverage.map`), and with `--against` comparing it with an item's report by paths, pairs, resource types, repeated identifier systems and outcomes, values never shown. The runbook's §10.5 uses it. A published C-CDA sample converted by ccda-quickrun matches the stage's coverage of the stored JSON. DEBUG-ACCESS.md §13.12.

Revision 2026-12-08 (ib), built and run, after the user's go-ahead ("Yes, start DA8"): **build step DA8 of [DEBUG-ACCESS.md](DEBUG-ACCESS.md), the harness scenario and the procedure.** The control harness gains `debug` (`DebugScenario`): a failed record's shape, a debug case over its item at split and convert, tier 1 and tier 2 grants and the item's forms under each, a verifier's grant, each grant revoked and attested, the case closed with every read in its summary, and every refusal on the way (separation of duties, tier, scope, unattested reads, after the close, replay at split and convert); the harness gains a debugger, a verifier and an approver, and `Unsealer.parts`. HIPAA-OPERATIONS.md §9.1 gives the procedure. Found and fixed: a form that isn't well-formed XML failed the whole lineage (`WstxLazyException` uncaught in `TierOneView`): it is now withheld at tier 1, the others given; `replay` was missing from the OpenAPI description, and `ControlOpenApiTest` now checks every route is described. `debug-access-check` also asks for two replays at once. Testcontainers (13 of 13) and sandbox (`debug`; the check 94 of 94) pass; AWS: `debug` passes with 11 more, after the harness landing node was given a revocation list (the hipaa profile's `push-revocation`); `erasure` failed on a stale intake port-forward after `restore`, fixed in `AwsTarget`, and passes on a rerun with `restore`. DEBUG-ACCESS.md §13.11.

Revision 2026-12-08 (ia), built, after the user's choice of the control API pod over a Job of its own: **build step DA7 of [DEBUG-ACCESS.md](DEBUG-ACCESS.md), the replay.** `replay` (`POST /items/{itemId}/replay`, `phi.debug`, control API only) runs the transform stage's set again on an item's records in the stage's control API pod under an active tier 2 grant, and seals one trace a record to the caller: the stage's fail-fast outcome, report mode's issues with their text and place, the rules that fired with file and line (`ReplayTrace`, a runtime context wrapper), each input value read or never read (`ReadTracking`), and the output; then the index, naming the set by digest. With an unsigned set (`set`, a `.tar.gz` base64), the grant must be a fix check's (`DebugGrants.access` gains a phase), the set runs in the stage's sandbox, and its digest is audited (`sdh.set_digest`). The stage's own set is loaded again from where it was loaded and must have the digest it runs. Limits in the pod: one replay at a time, 60 s a record a mode, the stage's largest record. The command is connector-stage's (`ReplayCommand`, over `ReplayAdmin`, which the record stage implements through `RecordTransform.replay`); the transformer gives `SetReplay`, and `WstlSet` keeps where it was loaded from, takes a runtime wrapper and builds a cancellable engine. Not built: convert's replay (no set), quickrun's DA7a. DEBUG-ACCESS.md §13.9.

Revision 2026-12-08 (hz), built: **the stage before may read which records the next stage took up, so its maintenance runs again under a role per stage.** The control harness's `erasure` scenario failed at split: it adopted the pipeline's purge, then every run failed (`data.purge_run_failed error=IllegalStateException`) until the scenario gave up. The cause was not the purge: since (hk) a stage's maintenance deletes a file its compaction replaced once the stage after took up its records, reading the next stage's `stage_record` (`JdbcReplacedFiles.releasable`), but since (fq) the next stage grants the stage before `SELECT` on `stage_item` alone, so with a role per stage every full maintenance run of split failed at its end once convert had made its registry (`permission denied for table stage_record`): a purge's rows were rewritten, but the run counted as failed, so no purge was ever checked and finished, orphans weren't cleaned and no held file was released. The sandbox and the AWS performance pipelines, whose stages act as one role, weren't affected; the harness, which runs each stage as its role, hid it behind its start deadlock until (hy). Now `StageRegistry`, making its tables, also grants each role with `USAGE` on its schema `SELECT` on the four columns of `stage_record` that query reads (`stage`, `item_id`, `record_id`, `state`; `JdbcReplacedFiles.TakenUp.COLUMNS`) and no other: not the owner, digest, message key or pending message (`SchemaReaders.grant` with columns). `postgres-stage-roles.sql` makes the same grant at once; `postgres.sql` and IDENTITY.md §2.3 say so. Tested by file-connector `StageRolesIT.theStageBeforeReadsWhichRecordsTheNextTookUp` (split's held file found releasable, as split's role, once convert stored its record; failed before with the harness's error) and the refusals of the other columns, and the harness's `erasure` scenario.

Revision 2026-12-08 (hy), built, after the sandbox run of DA6 found that a debug case and an operator's sealing key were known only at the stage that held them (DEBUG-ACCESS.md §13.7) and the user's choice, "Shared per pipeline": **the sealing keys and debug cases are kept in one schema the pipeline's stages share.** Setting: `sdh.control.shared-schema` (`ControlSettings`), the schema `OperatorKeys` and `DebugCases` use (`ControlConfiguration.sharedSchema`); unset, the stage's own schema beside its audit journal, as before, with a warning logged at start. Layout: `postgres-layout.sql` makes `control_<pipeline>` and the five tables (as the two stores make them), owned by the catalog role, with `USAGE` and `SELECT`, `INSERT`, `UPDATE` for every stage's role (no `DELETE`, no right to create there); `postgres-relayout.sql` runs the layout again on a database already a role per stage (UPGRADES.md §3.8). Code: `SchemaChanges` looks a `CREATE TABLE IF NOT EXISTS`'s table up in the catalogs first, since Postgres asks for the right to create in the schema before it looks, and the two stores make their tables through it. Set in the reference `control-application.yml`, the sandbox's and AWS harness's control settings (token and mtls) and the Testcontainers harness. Docs: DEBUG-ACCESS.md §13.4 corrected, §13.7, §13.8; IDENTITY.md §2.3; CONTROL-API-DEPLOYMENT.md's settings; UPGRADES.md §3.8; deploy/reference/README.md. Tested by `SchemaChangesTest` (5) and `StageRolesIT` (5, on Postgres 18); on the sandbox, `debug-access-check` passed all 81 checks, one case opened at the transform stage giving the split, convert and transform stages' forms under one grant, its summary listing all 17 reads (DEBUG-ACCESS.md §13.8). Fixed on the way: the Testcontainers harness starts the workers in the pipeline's order (it had deadlocked since (hm), convert waiting for split's table); `gateway-up` gives the transform stage's control pods 1,024 MiB, not the README's 1,536, which fit beside the gateway's pods only when the scheduler split them. Open: the harness's `erasure` scenario fails, split's purge leaving rows, the same on the commit before (DEBUG-ACCESS.md §13.8).

Revision 2026-12-07 (hx), built, after the user's "Yes, start DA6" and the agreed shape (each stage serves its own slice under the same grant): build step DA6 of [DEBUG-ACCESS.md](DEBUG-ACCESS.md), the lineage bundle at tiers 1 and 2 (§8.1, §13.6). **Operation:** `lineage` (`LineageCommand`, `phi.debug`, `POST /items/{itemId}/lineage` with `caseId`, `tier`, `seq`), sealed, on split (`SplitAdminContext`), convert and transform (`RecordStageAdmin`), each implementing `LineageAdmin` (`forms`, `content`): the landed item (split, whole item only) and every row of the item in the stage's own table, every generation, `output` or `failed-input`, with an `about` of no value; one sealed part a form, then an index with the item's failures by number, state and code; at most 1,000 forms. **Gate:** `Invocation` gains `DebugGrants` (null in the CLI, the control API passing `DebugCases`); `DebugCases.access` is DA5's `active` plus the case naming the stage, and `Access.read` records each form's read before it is read; `403 no-active-grant` otherwise. `Refusal` moves to the `admin` package so a stage operation can give its own status and code. **Tier 1:** `TierOneView` (`shape` package) rewrites XML (StAX, Woodstox, no DTD) and JSON (its own reader) keeping codes, code systems, units, FHIR's code-typed elements and tier 0's vocabulary, every other value written as its tier 0 form; other formats withheld. **Docs:** IDENTITY.md §4.1, AUDIT-EVENTS.md §6.1, CONTROL-API-DESIGN.md, the OpenAPI document, DEBUG-ACCESS.md §8.1, §11, §12, §13.6, HIPAA-OPERATIONS.md §9, SUPPORT-AND-DEBUG-ROLES.md, the transform kit README. Tested by `TierOneViewTest` (4) and `ControlLineageTest` (2). Not run on the sandbox or AWS.

Revision 2026-12-07 (hw), built, after the user's "Start DA5": build step DA5 of [DEBUG-ACCESS.md](DEBUG-ACCESS.md), debug cases and grants (§6, §7, §9, §13.4), with the numbers the user agreed: at most 100 items a case, a grant 8 hours unless asked and 24 at most. **Store:** `DebugCases` (`connector-stage`'s `control` package), four tables beside the operator keys (`sdh_debug_cases`, `sdh_debug_grants`, `sdh_debug_reads`, `sdh_debug_roles`), each change in a transaction holding the case's row, every deciding time the database's. **Operations:** `DebugCaseCommands`, the control API's own like the operator keys': `debug-cases` and `debug-case` (`pipeline.view`), `debug-case-open` and `debug-grant-request` (`debug.request`), and `debug-case-approve`, `-reject`, `-review`, `-waive`, `-close`, `debug-grant-approve`, `-reject`, `-revoke`, `-attest` (`debug.approve`); routes under `/debug-cases`. **Rules:** no one approves their own case or grant; tier 2 not by whoever asked; approvers and grantees of a case kept apart (`sdh_debug_roles`); verifier apart from diagnoser and fix-checker unless `debug-separate-verifier` is waived for the case; an overdue review stops grants; the diagnoser can't close; closing needs each grant that read something attested, revokes the rest and keeps the summary. **Ending on its own:** `ControlRunner` calls `DebugCases.sweep` (once a minute) for `debug.case_expired`, `debug.grant_lapsed`, `debug.grant_expired`, `debug.case_review_overdue`, each audited once after commit. **New:** permissions `debug.request`, `debug.approve`, `phi.debug`; audit fields `sdh.case_id`, `sdh.grant_id`, `sdh.grantee`, `sdh.tier`, `sdh.grant_phase`; setting `sdh.control.debug.review` (30 days, at most). `DebugCases.active` and `read` are there for DA6 and DA7; nothing calls them yet. Documented: IDENTITY.md §4.1, §4.2, AUDIT-EVENTS.md §2, §6.1, §6.4, CONTROL-API-DEPLOYMENT.md §4, CONTROL-API.md, CONTROL-API-DESIGN.md, the OpenAPI document, HIPAA-OPERATIONS.md §9, DEBUG-ACCESS.md §10–§13.4, HIPAA.md P15. Tested by `DebugCasesTest` (4) and `ControlDebugCasesTest`. Not run on the sandbox or AWS.

Revision 2026-12-07 (hv), built, after the user's "Start DA3": build step DA3 of [DEBUG-ACCESS.md](DEBUG-ACCESS.md), tier 0 summed and the items behind a fault found (§4, §13.3). **Summed:** `shape` and `coverage` take a span (`--from`, `--to`, at most 31 days; `shape` also `--error-code`) instead of an item: `shape` sums the views of the stage's open failures that failed in it, at most 1,000 (`FailureStore.listOpenBetween`), and `coverage` the coverage of the items whose output the stage stored in it, at most 200, each mapped again; control routes `POST /failures/shape` and `POST /items/coverage`, the same operations and audit events, with `kind` `sum`, `selector`, `refused_count` and `outcome` `too-few`. `TierZeroSum` (`connector-stage`'s `shape` package) adds each view's entries (`ShapeReport.facts`, `CoverageReport.facts`) and says of each in how many views it was seen and how often; an entry seen in fewer than 11 is left out (the CMS cell-size rule), with a second where a section splits the views and one alone could be worked out from the total; fewer than 11 views give no sum; restricted views are left out and counted, as `1-10` below the minimum. **Found:** `find-items` (`FindItemsCommand`, every record stage, `data.shape`, `POST /items/find`): the records naming a patient (identifiers after the key on standard input, as `patients` takes them; through the patient index, or a span of at most 31 days) or holding a FHIR resource (`--resource Type/id`, a span of at most 31 days), by item, seq and record ID, at most 10,000, sealed; identifiers and resource never audited. `ShapeCommand.time` and `ShapeCommand.span` are public for the record stage's `coverage`; `PatientsCommand.lookup` is package-wide. Documented: IDENTITY.md §4.1, AUDIT-EVENTS.md §6.1, CONTROL-API.md, CONTROL-API-DESIGN.md, the OpenAPI document, HIPAA-OPERATIONS.md §9, DEBUG-ACCESS.md §13.3, HIPAA.md P15. Tested by `TierZeroSumTest` (4), `FailureCommandsTest.sumsTheShapesOfASpansFailuresSealed` and `PatientsCommandTest.findsTheItemsOfAPatientOrAResource`. Not run on the sandbox or AWS.

Revision 2026-12-07 (hu), built, after the user's "Committed, start DA2": build step DA2 of [DEBUG-ACCESS.md](DEBUG-ACCESS.md), an item's read coverage (§5.1, §13.2). **The step's capability:** `RecordTransform.covers()` and `cover(input, bytes, report)`, defaults saying no; the transform stage's `MappingTransform` maps the record again under the set in force with its input wrapped by `ReadTracking` (DESIGN.md (go)), writes the output once (writing reads what was copied into it), and hands the input, the unread paths and the output to `ReadCoverage`, storing and sending nothing and adding no provenance; `TransformAdmin.SetClosing` passes both on. **The operation** `coverage` (`CoverageCommand` in `connector-record-stage`, added to every record stage; a stage whose step can't cover refuses it): `POST /items/{itemId}/coverage`, `seq` optional, sealed, under `data.shape`. `RecordStageAdmin.cover` reads each current record of the item's newest generation from the source as `SourceInputs` finds them for a reprocess, through an audited reader, and wipes each once mapped. **The report** (`CoverageReport` in `connector-stage`'s `shape` package, value-free): input paths with values held and read, pairs of input and output paths holding equal text (at least 4 characters, found at no more than 3 input paths), resources by type, repeated identifiers by type and system (values compared by SHA-256 while built, never written; systems outside HL7's URLs and public OID arcs as `local`), each record's outcome, and the mapping's versions; at most 5,000 entries a part. Keys in paths are shown as `shape` shows them (`ShapeKeys`, moved out of `JsonShape`). Restricted items (input or output labels, as `Vocabulary` decides) are refused, audited `outcome` `restricted`. `FailureCommands.seq` is now public, for the command. Documented: IDENTITY.md §4.1, AUDIT-EVENTS.md §6.1, CONTROL-API.md, CONTROL-API-DESIGN.md, HIPAA-OPERATIONS.md §9, the transform stage's README, DEBUG-ACCESS.md §13.2, HIPAA.md P15. Tested by `ReadCoverageTest` (4, transformer). Not run on the sandbox or AWS.

Revision 2026-12-07 (ht), built, after the user's "Committed, start DA1": build step DA1 of [DEBUG-ACCESS.md](DEBUG-ACCESS.md), a failed record's tier 0 view (§5.1, §13.1). **The operation** `shape` (`ShapeCommand`), added to every record stage's commands (`RecordStageAdmin.commands`), so the convert and transform stages: `POST /failures/{itemId}/{seq}/shape`, a sealed route (`ControlRoute.sealed`, `openapi-v1.yaml` `failureShape`), under the new permission `data.shape` (`Permission.DATA_SHAPE`). It reads the record as `export` does (`FailureAdmin.failedContent`, a `reader.record_read`), wipes it once read, and seals the view's JSON to the caller's key (`ExportSealer`); audited as `control.shape` or `admin.shape` with `bytes`, `format`, `count` (paths) and `recipient_key`. **The view** (`com.sdh.healthcare.connector.stage.shape`): `RecordShape` tells the format from the first character (XML, JSON, else text a line at a time); `XmlShape` reads XML with Woodstox set up as the converter's (no DTDs, no external entities); `JsonShape` is a small RFC 8259 reader of its own, so numbers keep their written form and a fault has its line and column; `ValueForm` masks each value (digits `9`, letter runs `A`, spaces collapsed, punctuation kept, invisible characters named, OIDs `oid`, UUIDs `uuid`, no form past 64 characters) and names its features and length bucket; `Vocabulary` shows template IDs, HL7's structural attributes and OIDs under HL7's public arcs, and marks a record restricted by a confidentiality code `R` or `V` or a DS4P privacy template; `ShapeReport` holds at most 5,000 paths and 20 forms a path, counting the rest, and gives a parse fault's place and parser class, never its message. **A restricted record is refused**, audited with `outcome` `restricted`, until debug cases (DA5). Documented: IDENTITY.md §4.1, AUDIT-EVENTS.md §6.1, CONTROL-API.md, CONTROL-API-DESIGN.md, HIPAA-OPERATIONS.md §9, the role mappings in the reference and sandbox settings, IDENTITY-PROVIDER.md, CONTROL-API-DEPLOYMENT.md and the convert and transform READMEs; the harness's targets map `data.shape`. Tested by `RecordShapeTest` (10) and `FailureCommandsTest.givesAFailedRecordsShapeSealed`. Not run on the sandbox or AWS.

Revision 2026-12-06 (hs), built, after the user's "Yes, start digest": **every stage carries the item's SHA-256, so the transform stage names the item by its content in each output's Provenance** (TRANSFORM-PROVENANCE.md §2.5, the second `source` entity, `ni:///sha-256;<base64url>`). Landing already kept it (`landed_items.item_sha256`, §5.3.15); it reached no later stage. Carried exactly as the landing time is (revision (hp)): the split stage reads it from the item's summary row with what else landing kept (`LandedRefs.itemSha256`) and puts it on every row it writes (`item_sha256`, a new optional column of the records layout, `RecordsTable.ITEM_SHA256`, field 35) and on every `record.split` (`itemSha256`). Convert and transform copy it from their input message to their rows and messages (`RecordBatchWriter.itemSha256`, per item); a correction takes it from the failed record's row, a resend from the committed row, and a new lineage, cause or landing time keeps it. The transform stage gives it to `OutputProvenance.Stamp` (transformer `MappingTransform`), which already wrote the entity when given one, and keeps it in the output's facts. Added under contract 3.0, before its release: optional on rows and messages, null for those from before and for an item landing has no digest for (one resumed after a restart, whose first chunks weren't read again, §5.3.15; or purged), and not part of a message's ID. Such an output's Provenance names the item by ID only. Each stage adds the column to its own table when upgraded ((hm)). An unchanged reprocess of an output made without it resends that output's provenance as it was, without the digest (option A, TRANSFORM-PROVENANCE.md §3.2). It is a plain digest, as in landing: it is now on every stage's rows too, in plain, and in the sealed record messages and the encrypted gold output (security/DATA-FLOWS.md). Tests: `ContractRoundTripTest.recordItemSha256RoundTrips` (every record message, left out when unknown, kept through a lineage, cause and landing time, the message ID unchanged), `ItemProcessorTest.carriesTheItemsLandingTimeAndDigestOntoItsRowsAndMessages` (read from a real item's summary row, on all three rows and messages), `RecordStageProcessorTest.carriesTheItemsLandingTimeAndDigestToTheRowAndTheMessage` (from the input to the gold row and `record.transformed`; none from an input without it), and in the transformer `MappingTransformProvenanceTest.theItemsDigestIsASourceEntity` (the second source entity and the kept facts; one entity without it). Tried on the sandbox the same day (SANDBOX.md, "Checked"): all 12 gold rows carried the digest landing gave in the push receipt, and each of the 7 Bundles named the item by it. Docs: §8.2, §10.1 here; SANDBOX.md; TRANSFORM-PROVENANCE.md §2.5, §9; DATA-FLOWS.md §6; security/DATA-FLOWS.md; KNOWN-GAPS.md §5.

Revision 2026-12-05 (hr), proposed, built 2026-12-06 except hosting the extensions' definitions, after the user's questions whether each FHIR Bundle should carry a Device for the transformer and a Provenance for the transformation, what a reprocess does to provenance, and what can't be done: **transformation provenance** ([TRANSFORM-PROVENANCE.md](TRANSFORM-PROVENANCE.md)). US Core 6.1 allows it and doesn't require it; R4 describes a transformer recorded as an `assembler` agent. The transform stage, not the set, would add to every Bundle a set makes as FHIR R4: a Device (the stage's build, the set's name, version, digest and signer, and the set's signature, so the set can be checked offline), the operating Organization (the agent, below), and a US Core Provenance (`target` every resource the set made, `recorded` when made, activity `iso-21089-lifecycle` `transform`, since HL7 has no `TRANSFORM` code; the item as `source` by ID and content digest; the place, line, cause and run in an extension). The set's clinical Provenance is unchanged. A record whose output changed is a new activity (W3C PROV-DM), so it gets a new Provenance beside the old. **Scenario 1,** reprocessed with no change to the mapping: the same Device and, when the output is unchanged, the earlier Provenance sent again unchanged (below). **Scenario 2,** reprocessed with a new mapping or transformer: a new Device (the new plan, whose provenance is the set's signature) and a `revision` entity naming the superseded output's Provenance. A new generation names only the item, in either. `same_output` and exact copies compare the set's output before these are added. Revised the same day after reading US Core 7.0.0 and the 10.0.0 ballot build (unchanged on transformation; HL7's Basic Provenance guide for C-CDA and FHIR, Release 1 of 2020, is to cover it later), FHIR R5 (only the roles `source` and `revision` are used, which R4 and R5 share), W3C PROV-DM, and Da Vinci PDex 2.2.0: **the source format** goes on the source entity as PDex's `ProvenanceSourceFrom` (`hl7ccda`, X12 and v2 codes; `customtx` for CSV), declared by each set in its manifest; and since PDex allows only an Organization or Practitioner as `agent.who`, **the agent** is a choice between the Device and the operating Organization with the Device linked (recommended). None of these sources speaks of reprocessing; the two scenarios apply their principles. Revised again the same day after reading **HL7's Basic Provenance guide for C-CDA and FHIR, Release 1** (2020, from the user's licensed copy): its CONF:1003 asks for the transformer (assembler) **organization** and timestamp, so **the agent is the operating Organization**, the Device linked; and its CONF:1013 (a Provenance's last-updated time changes only when its target does) means **a rerun with unchanged output sends the earlier Provenance again, unchanged**, rather than a new one as PROV-DM alone would give (the rerun stays in gold and the audit). It also says a change of format doesn't change authorship, which the design meets, and assumes transports carry integrity, which §5 adds. The user decided the extensions' domain (`smiledigitalhealth.com`) and that provenance is on by default, the `hipaa` profile refusing it off unless waived. Listed as not possible, with reasons: version-specific targets, links across generations, withdrawing resources a new run no longer makes, choosing the right output, authorship, naming operators, anything after gold. **Signing each output for recipients is not built**: § 164.312(c)(2) is addressable and met within the pipeline, HIPAA has no electronic signature standard, and a signature doesn't survive loading into a FHIR server; it waits on a buyer's or regulation's need, the proposed Security Rule, or FIPS 140 (§5). HIPAA and HITECH grounds in its §6, read from the regulation text; the last four decisions made the same day (§7): the user accepted the recommendations to include the set's signature in the Device, to list every resource in `target` (measured when built), and to use `customtx` for CSV; and FHIR R4's document rules (an identifier is never re-used, a document is immutable) give **a reprocessed document whose output changed its own `Bundle.identifier`, with `Composition.relatesTo` `replaces` naming the one it supersedes** (§3.7). Nothing is left to decide before building. Found while reading: the US Core set reuses the C-CDA's `ClinicalDocument/id` as the FHIR document's identifier, which FHIR's `transforms` relationship suggests should differ; HL7's C-CDA on FHIR 2.0.0 has no map for the header, so FHIR R4's rules govern; so at the user's word the US Core set (mapping repository) now gives the first output its own identifier too (a `urn:uuid` from the C-CDA's id, the same for the same C-CDA), keeping the C-CDA's id as `Composition.relatesTo` `transforms`; every baseline changed in just those two places. The set now also maps the C-CDA's `relatedDocument` (`RPLC` → `replaces`, `APND` → `appends`, `XFRM` → `transforms`, naming the parent C-CDA's id). At the user's request, **guidance for set authors and engineers** (§2.8): sets map authorship from the source, never the transformation, the vendor or the pipeline as author; the kit guide's section 7.8 says so by profile, the CSV template points to it, and the mapping README's "Adding an implementation" tells engineers making AU Core, EU or other standards sets. AU Core 2.0.0, HL7 Europe Base and Core 2.0.1 and the European Patient Summary ballot define no Provenance profile, so the stage's Provenance claims the profile a set names in its manifest (`provenanceProfile`), none by default. Added 2026-12-06, to decide when building (§7): how the definitions of the product's own extensions reach readers' validators and servers (canonical URLs, a FHIR package with each release, hosting, versioning). Decided by the user the same day (§7.1): canonical URLs under `https://fhir.smiledigitalhealth.com/sdh/StructureDefinition/`, after HL7's, NHS England's, Oracle Health's and Epic's published forms, changeable until the first output reaches a buyer; the package `com.smiledigitalhealth.sdh` shipped with each release and hosted, also on the FHIR registry; kept by a standards implementation team still to be hired. A change never breaks a URL: one every earlier output still meets raises the version; any other is a new extension at a new URL, the old kept, retired, for good (chosen by the user). What was to be watched (the Basic Provenance guide, output signing's triggers, the §4 limits, provenance for earlier outputs) is listed as things to do with their triggers (§7.2). Then, at the user's request, a guide for maintainers, [PROVENANCE-MAINTENANCE.md](PROVENANCE-MAINTENANCE.md): obligations (never break a URL, never remove anything published, hosted copies published from the release, no PHI, two people a change), the web content (definitions, packages, the vendor's set-signing public keys current and retired, a page for each transformer release and standards set version, all hosted for good, as the user chose), and the steps at each release, set change and key change; with a section for buyers' operators, whose kit-made sets' reviewer keys are theirs to give their readers. Building began 2026-12-06 (TRANSFORM-PROVENANCE.md §9): the settings (`sdh.transform.provenance.*`, the organization required while on), the `hipaa` profile's `provenance-off` check, the manifest's `sourceFormat` and `provenanceProfile` (the US Core set `hl7ccda` and US Core Provenance, the CSV template `customtx`), and `OutputProvenance`, which makes the resources from a record's facts. Then the same day the record stage's call to it: the set's output is digested before the transform finishes it; the registry keeps each output's facts on its row and the stage's plan once in a new `stage_note` table; and, as the user chose (option A), an unchanged reprocess, even under a new set version, sends the earlier Device and Provenance byte for byte, made again from those facts. A gold record's ID is made from the set's output before the provenance is added, at the user's word, so the same document in two items still gives the same ID. `target`'s cost, measured the same day over the 18 test documents that map: about 62 bytes a resource, 4.6% of the stored output, finishing 0.2% of the mapping's time; every resource stays listed. The extensions' definitions, written the same day as the package `com.smiledigitalhealth.sdh` 0.1.0 (healthcare-data-transformer's `fhir-package/`), with the `transform-cause` code system: the kit's HL7 validator, given the package, finds no error in them or in the stage's output and refuses an output missing a required part (`FhirPackageTest`); under `CC0-1.0`, as HL7's are (the user's choice); packed by `-Pdist` and signed by `sign-release.sh` with the tarballs; the breaking-change check and hosting are to do (TRANSFORM-PROVENANCE.md §7.2). C-CDA on FHIR also says every resource in a FHIR document should have explicit Provenance (met by `target` per resource) and sketches an assembler with the organization `onBehalfOf`, where this design follows the Basic Provenance guide and PDex in putting it in `who`.

Revision 2026-12-04 (hq), documented, nothing built, after the user's question whether very large CSVs are a problem for S3, landing and split, "Yes, record them", and "is it slower than taking an equivalent number of C-CDAs": **a large CSV against as many C-CDA documents** (§6.3). Record for record it costs the same or less: one item landed and split, not N, and its records spread over convert's and transform's pods by record ID. Three things differ: one pod splits the whole file, so past the 30-minute poll interval (about 3 million rows today) its partition waits; the file completes or stays open as one; and a push can't resume. A failure after landing doesn't land the file again (only a broken push is sent again whole); on the user's word, large files should be sent in chunks, which removes all three with no change here, and §6.3 says what the producer is told (header in each chunk, cut between rows, size, groups kept together, chunks tied by name, resends processed again as `sameAs`). What would remove the differences here is listed, none built; a CSV of millions of rows, with a CSV map, is to be run on AWS. Also: §6.3 said a file over `max-item-bytes` goes to a local `failed/` directory, from before landing; it now says the item fails `LIMIT_ITEM_SIZE` and stays in landing. Docs: §6.3; KNOWN-GAPS.md §5.

Revision 2026-12-04 (hp), built, after the user's "Yes, build it": **every stage carries the item's landing time.** Gold isn't in landing order ((ho)), and a later requirement may need to order it so; until now a row's landing time was found only through its item. The split stage reads it from the item's summary row with what else landing kept (`LandedRefs.landedAt`) and puts it on every row it writes (`landed_at`, a new optional column of the records layout, `RecordsTable.LANDED_AT`, field 34) and on every `record.split` (`landedAt`). Convert and transform copy it from their input message to their rows and messages (`RecordBatchWriter.landedAt`, per item); a correction takes it from the failed record's row, a resend from the committed row, and a new lineage or cause keeps it. Added under contract 3.0, before its release: optional on rows and messages, null for those from before, and not part of a message's ID. Each stage adds the column to its own table when upgraded ((hm): a reader never does). A gold reader has it on the message it is given (`QueueReader` takes the message), so it needs no change. Tests: `ContractRoundTripTest.recordLandedAtRoundTrips` (every record message, left out when unknown, kept through a lineage and cause, the message ID unchanged), `ItemProcessorTest.carriesTheItemsLandingTimeOntoItsRowsAndMessages` (read from a real item's summary row, on all three rows and messages), `RecordStageProcessorTest.carriesTheItemsLandingTimeToTheRowAndTheMessage` (from the input to the gold row and `record.transformed`; none from an input without it). Tried on the sandbox the same day (SANDBOX.md, "Checked"): each stage added the column to its table on upgrade; every row of the check's 12 items in `split_records`, silver's `records` and gold carries the item's landing time from landing and `split_landed`, to the microsecond, gold's by way of the messages; rows from before read null. Its cost, one timestamp a chunk row the same across an item, is measured on the soak (PERFORMANCE.md §11.1). Docs: §8.2, §10.1 here; STAGES.md §1; PERFORMANCE.md §11.1; KNOWN-GAPS.md §5; DATA-FLOWS.md §5; SANDBOX.md.

Revision 2026-12-04 (ho), documented, nothing built, after the user's "we should be clear in the design notes": **gold isn't in landing order.** Landing is the only serial step; parallel split, convert and transform pods mean an item's records reach gold in any order and mixed with other items', a later item may reach gold before an earlier one, and a retry, correction, reprocess, replay, outage recovery or restore repair reaches gold whenever an operator acts, possibly days after records landed later. Gold's commit order, `ingested_at` and readers' message order say nothing about landing order; readers order by `item_id`, `seq`, `generation`, `line` and the item's `landedAt`, or by the source's own fields. Gold rows didn't carry the landing time themselves: a reader found it by the item. Carrying it through (`landed_at` on every stage's rows and record messages) is useful if a later requirement orders gold by landing; on the user's word it is weighed as part of the soak test's assessment, when that is committed to (PERFORMANCE.md §11.1; KNOWN-GAPS.md §5). Built the same day, revision (hp); the soak measures its cost. Docs: STAGES.md §1; §4 here; DATA-FLOWS.md §4.1; EVENTS-AND-GROUPING-FUTURE-WORK.md §1.

Revision 2026-12-04 (hn), proposed, nothing built, after the user's questions on HL7 v2 and X12 records that resolve only with others ("is this a pipeline problem?"), on CSV rows bundled by a field for write efficiency to a FHIR repository, and "Yes, write it": **records that depend on others, a sketch for a future project** ([EVENTS-AND-GROUPING-FUTURE-WORK.md](EVENTS-AND-GROUPING-FUTURE-WORK.md)). The record stages stay stateless and owe the facts: each source event's identity, apart from §15.8's processing revisions, with resends flagged; X12's hierarchical context copied into each record at split; and an envelope beside each Bundle, written from the set (event type, keyed-hash subject keys, targets, order), with resource ids derived from the keys. A new stateful stage after gold resolves: one writer per subject by a Postgres lock, an event log of references to gold rows, a deterministic fold refolded on late or reprocessed events, held halves visible and counted, and an append-only current-state gold; v2 ADT, the 837/835 join and 834 enrollment are its folds. Grouping is told apart by purpose: rows that mean one thing within a file are one record (`group-by` on the CSV splitter, sorted first); grouping for write efficiency belongs to an optional FHIR sink after gold, grouping by subject key and paced per server. Matching patients by likeness stays the buyer's EMPI. Docs: HL7V2-FUTURE-WORK.md §4 and PAYER-X12-FUTURE-WORK.md §4 point to it; KNOWN-GAPS.md §5 gains the CSV grouping and sink row.

Revision 2026-12-04 (hm), built, after the user's "Yes, fix it": **a record stage never makes the tables it reads.** At the AWS install test's first install (part 3) the transform pod opened its source, convert's `records` in silver, before convert had made it; `StageTables.source()` made a missing source (`IngestTables.shared`), S3 refused the write (transform may only read silver), and the pod restarted once. Now `source()`, and the tables `sdh.results.upstream` names (`earlier()`), wait while the table is missing: `IngestTables.existing` loads it as it is, or finds nothing, looking every 2 s and logging "Waiting for table …" each minute; the stage isn't ready until then (the pods have a readiness probe only, so a wait isn't killed). Each is made by its own stage when it first starts (split's `split_records` and convert's `records` at startup), as the splitter already waits for landing's `landed_items` (`LandedItemsTable`). A reader no longer adds a newer release's optional columns to its source (`addMissingColumns`), which was the same write: the reader selects only the required columns, and the writer adds its own when it is upgraded. The store guard is still told of the table. Tests: `StageTablesTest.waitsForTheSourceAndNeverMakesIt` (it waits, makes nothing, returns once the stage before has, and stops when interrupted), `IngestTablesTest.anExistingTableIsLoadedAsItIs`; connector-record-stage, convert-stage and transform-stage pass. Tried on the sandbox the same day (SANDBOX.md, "Checked"): the demo pipeline's check passed with no wait; a fresh harness pipeline came up with no restart; its convert, pointed at a table no stage makes, waited not ready, logged each minute, made nothing, and was ready once set back. Not yet seen on AWS. Docs: STAGES.md §17.7; KNOWN-GAPS.md §5; INSTALL-AWS.md §5.2; SANDBOX.md.

Revision 2026-12-04 (hl), measured, nothing built: part 3 of the AWS install test (INSTALL-AWS.md §7; the user's "Yes, measure latency", their question whether 60 documents a second remain achievable, "Yes, test consumers 4"). **On the reference platform the split stage's consumers, not its database pool, set the pace.** 33,000 documents went through at 4.2 to 4.5 a second, and landed → gold took p50 387 s, p99 2,292 s (the target: p99 under 200 s), nearly all of it the wait for split. Split's phases (`sdh_stage_phase_duration_seconds`): an item 1,570 ms, of which the append 1,335 ms (about 2 items a group commit); `pool_wait` 0 ms over 293,287 takes, so the 2-connection pool PERFORMANCE.md §13.3 suspected isn't the limit here, and RDS ran at 11–15% CPU. About 7 items were in flight on 2–3 pods: the reference's `splitter-application.yml` sets no `sdh.split.consumers`, so each pod splits one batch at a time ((dh)), where the PoC ran 8. With 4 (3,300 documents at once, against the same at 1): landed → split p50 / p99 127 / 284 s → 17 / 35 s, 6.1 items a group commit instead of 2.0; the queue moved to transform (KEDA ran 1–3 of its pods, on CPU requests: convert's last record → transform's first 17 / 34 s → 117 / 253 s), so landed → gold only 154 / 302 s → 140 / 273 s, 7.71 → 8.65 documents a second. So the reference wants `sdh.split.consumers` set (4 fits 12 partitions on 3 pods) and transform's pods and nodes sized; 60 a second is then pods and nodes, no code change. Set the same day, after the user's "Yes, set it": `deploy/reference/splitter-application.yml` has `sdh.split.consumers: 4` (tested: `ReferenceConfigurationTest`; not yet run on AWS in that form, only by the environment variable). Also found: a reader stage can create its own input table at first install (KNOWN-GAPS.md §5); a worker's resident memory is about 184 MiB beyond all the JVM's Native Memory Tracking counts (PERFORMANCE.md §14). Docs: PERFORMANCE.md §14; KNOWN-GAPS.md §5; INSTALL-AWS.md §7 steps 3 and 7.

Revision 2026-12-02 (hj), built, after the user's "Yes, investigate it" and "Yes, build option 1": bronze's read cost. The AWS install test's bronze served 193 GB of GETs, 1.2 MB a GET and 5.8 MB a document, for 0.7 GB given it. A read by position (`DataFileRows`, PERFORMANCE.md §3.2) fetches the file's tail, then each page holding its rows whole, and no table set a page size, so pages were Parquet's 1 MiB for a 22 KB document. **Pages of 64 KiB** (`IngestTables.PAGE_BYTES`): in `PROPERTIES` for new tables and in `WRITE_OVERRIDES`, which every writer and compaction applies, so existing tables' new and compacted files get it. The ciphertext filling the pages is encrypted, so the smaller page costs no compression (a 6.6 MB file of 300 such records grew 0.26%); each page adds a header and offset-index entry. **A read-ahead of a page** (`RangedInputFile.READ_AHEAD`, from 256 KiB), which had become the floor of each read: the small columns' pages near each other still come in one request. Measured by `DataFileRowsTest.readsADocumentSizedRecordNearItsSize` (300 records of 22 KB, the writers' own settings, a store read by range): one record's read went from 3 requests and 1,363,124 bytes to 3 and 262,773 (the 128 KiB tail, 64 KiB of small columns' pages, the record's 66 KB page). The tail stays 128 KiB: the file's footer and indexes were 23 KB; a compacted 64 MiB file's are about ten times that, so a read there may take one more small request for its row group's offset index. Weighed and left: caching each file's tail across a batch's reads (option 2; latency, not bytes; to weigh after measuring on S3), and silver's compaction churn (17.9 GB of PUTs for 3.6 GB, 441 KB a document of noncurrent versions: a storage lever, separate). Measured on S3 2026-12-04 (the AWS install test, part 3, 33,000 documents): bronze served 69.76 GB in 129,552 GETs, **538 KB a GET and 2.11 MB a document** (part 2: 1.2 MB and 5.8 MB), 2.7 times less a document; still about twice the test's 263 KB, as not every read is by position (lookups). Docs: PERFORMANCE.md §3.2; INSTALL-AWS.md §7 step 7 (what a document costs).
Revision 2026-12-02 (hk), built, after the user's "Silver churn", their two questions on outages ("How does this hold when the service is down for a period?", "Is a day long enough?") and "Yes, build it": **silver's writes were Iceberg's metadata file, not compaction.** The AWS install test's silver uploaded 17.9 GB for 3.7 GB of data and kept 14.6 GB of noncurrent versions, 560 KB each on average: during the 2.5-hour load no data file could be deleted (snapshots were kept 24 hours), so those versions were the metadata files `delete-after-commit` removes, one a commit once a table has 100. Each commit writes a metadata file listing every snapshot kept, and snapshot expiry kept 24 hours or 2,000, whichever keeps more: at a commit a second nothing expired, each file grew to about a megabyte, and the bytes written grew with the square of the commits (about 21,000 commits, 10 to 15 GB). The same files are read before each commit. Over a whole day at that rate each commit would write and read about 10 MB. **Snapshots are now kept an hour and at least 100** (`sdh.maintenance.snapshot-retention`, `min-snapshots`), **checked every `manifests` interval (5 minutes)**, not only hourly, so a metadata file holds about an hour of commits whatever the load. Nothing reads old snapshots for data (a message's snapshot is a hint, revision (db); one found expired is remembered), and the long operations (compaction, a purge, a re-key, given-up items) run in the same single-threaded maintenance pass as the expiry, so none loses its starting snapshot. **The files compaction replaces are held past their snapshots' expiry** (`ReplacedFiles`, `JdbcReplacedFiles`, tables `replaced_file` and `replaced_record` in the stage's registry schema), as a waiting message names the file its record was written to, and with an hour's retention a stage down for longer would otherwise catch up by a scan of the day for every record. Compaction notes each file it replaced with the records in it; expiry leaves those files in storage, orphan cleanup skips them, and maintenance deletes one once it has been held `sdh.maintenance.replaced.hold` (24 h) and the stage after has taken up every record in it (in its `stage_record` registry in any state but `CLAIMED`, read through `sdh.stage.next-registry-schema` as the item-end resend reads it), or once held `replaced.max-hold` (30 days, the topics' retention), when no message names it any more. So a stage down, or a pipeline shut down, for up to the topics' retention finds every waiting record readable by position, at the cost of the replaced files of the outage staying in storage. A time hold was weighed and left: too short and a long outage's catch-up runs at the scan's rate; too long and every pipeline keeps weeks of copies; and after a shutdown the first pass would delete what the backlog needs. Where no stage follows in the pipeline (gold, the patient index), or its registry isn't named (bronze, which the landing node holds for the split stage), the hold is `replaced.hold` alone, which a buyer raises to the longest their gold readers or split stage may be down. **Erasure doesn't wait:** a purge or a re-key deletes every held file of its table in the same run, and retention those of the days it deletes. After a restore, while a table keeps its orphans, held files are kept too. Measured by `ReplacedFilesMaintenanceTest.keepsTheMetadataFileSmallWithAnHoursRetention` (600 commits, expiry every ten): 16.4 MB of metadata written at 24 h/2,000, the last file 50 KB and growing with each commit; 7.0 MB at 1 h/100, the last 12 KB and flat. The hold: `ReplacedFilesMaintenanceTest` (held through expiry and orphan cleanup, released once taken up, kept while a record is only claimed, deleted by a purge and by retention), `JdbcReplacedFilesTest`. Also found: the kits' example settings kept snapshots 7 days and at least 10, which at the same rate is a week of snapshots in every metadata file; they now give the defaults. Measured on S3 2026-12-04 (the AWS install test, part 3, a 2-hour load of 33,000 documents): silver uploaded **15.83 GB** (part 2: 17.9 GB, 12% less) and kept **10.65 GB of noncurrent versions** (14.6 GB, 27% less), its metadata files 527 KB each (560 KB): at this commit rate an hour holds thousands of snapshots, so the hour bounds the file only once a load runs longer than an hour; for one this size the lever is fewer commits, not retention. The held files only rose through the day, as the 24 h hold means; no item failed on a missing file. Docs: §8.4; PERFORMANCE.md §2.2, §3.3, §14; INSTALL-AWS.md §7 step 7; RETENTION.md; HIPAA-OPERATIONS.md §7; DEPLOYMENT.md ("Outages").

Revision 2026-12-02 (hi), built, after the user's "Yes, start it" and choices ("Acceptance counts", "Yes, close it"): KNOWN-GAPS §5's restore to a time before the last upgrade. On the AWS drill of 2026-12-02 the current release's control pods were held on a database restored to before it was let in, so `restore/check` couldn't be reached, and the runbook ran T's release instead, which can't bring back a metadata file if it is older than (hh). **An acceptance serves a control pod.** `ControlReleaseCheck.judge` takes the newest acceptance of the pod's release (`StageReleases.accepted`): one made after the current release was let in is `ACCEPTED`, which serves; an older one counts for nothing, so a release accepted once isn't served again two releases on. After a restore the operator accepts the current release on each stage (`version --accept`, by the CLI in a control pod under `--break-glass`, the ticket as the reason; audited `stage.version_forced`), the control pods serve within a minute (`control.version_matched` now names `let_in_by`), and the same acceptance lets in the workers at the runbook's step 8. Weighed and dropped: serving the restore's routes from a held pod while no worker lease is live (per-route gating, and the workers would still need an acceptance), and a new restore let-in action (a held pod can't be reached for its four eyes). **The hold is the API's, not the Service's alone.** Found while reading for this: a held pod answered only `/readyz` `503`; reached another way (a port-forward) it served every call, and its runner took up approved operations. Now `ControlService` answers every call but the probes, the OpenAPI description and `GET /version` with `503 held` (audited, `decision` `held`), operations, decisions and break-glass results included, and `ControlRunner` takes up nothing while held; an operation running when the pod is held finishes, so a repair isn't cut short. Tests: `ControlReleaseCheckTest` (an acceptance since the current release serves, an older or another release's doesn't; the audit's `let_in_by`), `ControlServerTest.holdsAPodOfAReleaseNotLetInUntilItIsAccepted` (a stage keeping releases: held, `/readyz` and the API `503`, the listing `200`; accepted, it serves). Tried on the sandbox the same day (SANDBOX.md, "Checked"): on the harness pipeline, a database restored to before an upgrade held the current release's control pods (`503 held` through a port-forward, `GET /version` served); `version --accept` in each, and within about 10 seconds they served (`let_in_by=accepted`); check and four-eyes repair `whole`, the workers let in, a new item complete. Found there: the sandbox's harness took the READMEs' new 1,536 MiB control pods and didn't fit; `scripts/sandbox.sh` `deploy_controls` sets 768. Not tried: AWS, the hipaa profile's `--break-glass`, and workers let in by the acceptance (items in flight at T). **The same rule for the workers**, after the user's "Yes, fix it": a worker's drain gate took any acceptance of its release, however old (`DrainGate.decide`), so a release accepted once could be let in again as a rollback two releases on, with no new acceptance. Now both use `StageReleases.Accepted.madeSince(LetIn)`: an acceptance counts only if made after the current release was let in, both by the database's `clock_timestamp()`; to roll back to a release accepted before, accept it again. Test: `DrainGateTest.anAcceptanceBeforeTheCurrentReleaseCountsForNothing`. Not tried on AWS: the drill of 2026-12-04 (part 3) had no release changed since T, so nothing was held and `version --accept` refused ("the stage's current one already"); trying it needs an upgrade between T and the drill. Docs: HIPAA-OPERATIONS.md §7 step 4; UPGRADES.md §3 step 5, §3.3, §7; STAGES.md §14.4a; AUDIT-EVENTS.md; KNOWN-GAPS.md §5; INSTALL-AWS.md §7 step 3; the OpenAPI description.

Revision 2026-12-02 (hh), built, after the user's "Do outage test and patients-index and fixes" (the AWS install test, INSTALL-AWS.md §7 steps 3 and 6). **A restore brings back the table's metadata file the restored catalog names.** On the AWS drill every table was `unloadable` at the check: a table keeps its last 100 metadata files and deletes older ones as it commits (`IngestTables`), so on a busy pipeline the file a catalog restored to T names is gone minutes after T, and HIPAA-OPERATIONS.md §7 step 4 had the operator bring each back by hand. Now a stage gives each table with its catalog's settings (`DataAdmin.Erasable.catalogSettings`: landing's, split's, and the record stages' sink catalog, `StageTables.sinkCatalogSettings`); when a table won't load, `RestoreCommands` reads the catalog's row (`TableRestore.catalogMetadata`, a read-only `SELECT` on `iceberg_tables`) and, if that file is gone from the store (`TableRestore.metadataFile`), reports the table `metadata-missing` with the file among its `missing`, not whole; the repair brings it back from the store's versions (`SupportsRecoveryOperations`, as for the data files), loads the table and walks it, counting it among those brought back. A table whose file is there but won't load, or whose file has no version left, or whose catalog's settings aren't given, is reported as before. Tested: `RestoreCommandsTest.bringsBackTheMetadataFileTheCatalogNames`, `aMetadataFileWithNoVersionStaysMissing`. Also: the reference control APIs run at a priority class above the workers (`deploy/reference/k8s/priority-class.yaml`, `sdh-control-api`, 1000), so a control API pod that finds the nodes' CPU requests full preempts a worker (the AWS load, where three second replicas stayed `Pending` after a node's replacement); `ReferenceManifestsTest.everyPodRunsAsItsStageWithABudgetAndASpread` checks it. Tried on AWS 2026-12-02 (INSTALL-AWS.md §7 step 3, the second drill): the check reported split's and convert's tables `metadata-missing`, and the repair brought both files back from their versions and went on, `whole: true`; the control pods ran at priority 1000. The same drill found two gaps (KNOWN-GAPS.md §5): a T before the last upgrade can't be checked by the current release, and split's control API ran out of memory at 768Mi repairing a table of 68,337 files; the reference's control pods were raised to 1.5 GiB, and its landing node, killed once at 1 GiB in table maintenance, to 2 GiB (`ReferenceManifestsTest` passes; the stage READMEs' control examples to 1.5 GiB too).

Revision 2026-11-30 (hg), built: the reference alert rules and dashboard (gf) tried on the sandbox. The rules loaded into the sandbox's Prometheus (Grafana LGTM's, by `rule_files` and a reload) and all nine evaluate; the dashboard imported into its Grafana with its 18 panels, and every panel's query runs. `SdhFailuresOpen` fired for the sandbox check's failed items, and `SdhTelemetryMissing` for the harness pipeline removed within the hour, as meant. Two faults found and fixed: `sdh.inbound.oldest_file_age`, in the backlog rule, a dashboard panel and OBSERVABILITY.md §6, has not existed since the split stage took items from an inbox (its directory gone), so it is dropped; and the convert and transform stages counted no `sdh.records.stored`, so "no progress" could only see the split stage. `StageWorker` now counts each record it commits and registers, without a format (`Telemetry.recordsStored(long)`; `StageWorkerTest` checks the count, and that a duplicate isn't counted). A third, found writing the rules' tests: "failures rising" added two `sum by (job)` vectors, which drops a job that has only one of the counters, so the convert and transform stages (no `sdh.items.failed`) could never fire it; it now sums both through one selector. `deploy/reference/prometheus-rules.test.yaml` tests all nine alerts with `promtool test rules` (Prometheus 3.15.0, from the sandbox's Grafana LGTM): when each fires, and when it stays quiet (another intake, an idle pipeline, a pod under the threshold, memory outside the heap). What the sandbox doesn't send was checked by name instead: one sample each of `sdh.intake.up`, `sdh.intake.last_poll_age`, `sdh.intake.outage_seconds`, `sdh.landing.oldest_waiting_age` and `sdh.process.cpu_wait`, pushed to its OTLP receiver with the stages' units, arrived under the names the rules use (`cpu_wait` needs the cgroup's `cpu.pressure`, which the minikube kernel lacks; it is there on AWS, PERFORMANCE.md §10; the intake gauges need a listed source, and the sandbox's is HTTP push). On images with the new counter, `sandbox.sh check` passed and the convert and transform stages each reported 12 records stored, as split did. Not seen live: an alert of the rules' own firing for a stuck stage (the 15 minutes' window and wait), which the tests cover. Docs: OBSERVABILITY.md §6, §6.1, §6.3; deploy/reference/README.md; SANDBOX.md, "Checked".

Revision 2026-11-30 (hf), built, after the sandbox's full harness run on the day's images: the control harness's scenarios start stopped workers in one order, the convert stage's first (`Steps.RESTART_ORDER`), since on the sandbox the convert pod may go on one worker only, which the other stages' pods, and the control pods back after a database restore, can fill first. The erasure scenario had that order since (hb); the restore scenario still started landing's first, and on the sandbox its convert workers were neither ready nor stopped within 5 minutes after the restore, leaving the convert stage without workers for the erasure scenario after it. With the order shared, both passed on the sandbox (SANDBOX.md, "Checked"). The other ten scenarios passed in the same run, and `control-modes-check` passed again after `control-modes-check.py`'s rework in (he).

Revision 2026-11-30 (he), built, after the user's "The quick three" (KNOWN-GAPS.md §6, the control API through an ingress with client certificates): `scripts/sandbox.sh gateway-up` adds a second control Deployment for the first pipeline's transform stage, `sdh-control-transform-<pipeline>-mtls`, from the stage's README in `mtls` mode (`deploy/sandbox/harness/control-mtls-application.yml`, its clients' CA and revocation list made afresh), behind a third gateway listener, `control-mtls` (9443, `Passthrough`), and a TLSRoute for its Service's name alone (`deploy/sandbox/gateway/control-transform-mtls.yaml`). `gateway-check` runs `scripts/control-modes-check.py` across the two through the gateway, which now takes a URL path as a route's prefix and `--mtls-name` for the name to send as SNI and verify. The gateway's Service is a NodePort, reached at the node running Envoy's pod: Envoy Gateway sets `externalTrafficPolicy: Local`, and a port-forward ends at the first refused handshake. All 21 checks passed, and the certificate served was the control pod's own (CONTROL-API-DEPLOYMENT.md §9). **Found and fixed on the way, in the transform stage:** its control API ran out of heap after about 13 minutes (`OutOfMemoryError`, restarted by its liveness probe), in either mode. The control API's release check builds the stage's command context once a minute, and `TransformAdmin`, written for a one-shot CLI, loaded the WSTL set and closed it in a shutdown hook, which kept every set loaded, its engine included, until the pod ended, and left each unpacked set in the pod's `/tmp`. Its step now closes its set with the context (`TransformAdmin.SetClosing`; `TransformAdminTest`), and the record stage's context already closes a step that is `AutoCloseable`. On the sandbox with the fix, both control pods ran 19 minutes, through 19 release checks, without a restart, and `gateway-check` passed again.

Revision 2026-11-30 (hd), built, after the user's "The quick three" (KNOWN-GAPS.md §6, a harness scenario that waits for retention to delete rows): the control harness's `retention` scenario completes an item at the convert stage, copies its silver rows as they are, `ingested_at` moved back, into a day two days before the shortest period (`AgedRows`, an append of plain Parquet files to the stage's own table, with no transform stage reading it), sets that period, and waits for the stage's own maintenance to delete that day whole while keeping today's rows, then for the run's `maintenance.retention` audit event; the period in force is set back after. Only where the harness reaches the stages' tables (`Target.agesRows`: Testcontainers, through a JDBC catalog of its own over the stages' database and store; the control-harness module now depends on connector-core and Iceberg's AWS module for it). Elsewhere it says so and passes. Passed on Testcontainers in 40 s (RETENTION.md §8).

Revision 2026-11-30 (hc), built, after the user's "Do 2 and 3" (KNOWN-GAPS.md §6, a control Deployment of each kind on one stage): `scripts/sandbox.sh control-modes-check` gives the harness pipeline's split stage a second control Deployment, `sdh-control-split-mtls`, from its README's, in `mtls` mode (`deploy/sandbox/harness/control-mtls-application.yml`), with a CA for the clients alone and its revocation list made each run by `scripts/control-modes-check.py pki`; `control-modes-check.py check` then tries both through port-forwards (SANDBOX.md, "Two control Deployments on one stage"). Passed on 2026-11-30, 21 checks and the pod's log. Found on the way, all in the check itself: a refused connection had counted as a refusal (now the endpoint must answer first, and only a handshake's or the API's refusal counts); `control-revocation` is a compliance finding only when revocation isn't checked; revoking a sealing key needs `keys.admin`, even the key's own subject's; audit events are named `sdh.audit.control.<operation>`; and a port-forward outlives the killing of minikube's `kubectl` wrapper, so a stale one held the port on a rerun (now ended by its command line, before and after). A rerun deletes the Deployment rather than rolling it: the sandbox has no room for a second of its pods.

Revision 2026-11-30 (hb), built, after the user's "Do 2 and 3" (KNOWN-GAPS.md §6, the cryptographic erase rehearsed): the control harness's `erasure` scenario now rehearses it where the target can destroy its own keys (Testcontainers, the sandbox). An item is read through the split stage; the database is backed up before the erasure; the KEKs the erasure certificates name are destroyed in Vault (`Target.destroyKeys`); the database is restored (`Target.restoreDatabaseKeysGone`), and every stage's control API and workers must refuse to start, each on its KEK. Found and fixed on the way. **Vault's `encrypt` makes a missing key** for a token that may `create`: the Testcontainers stages held the root token, so the check's own trial wrap remade a destroyed KEK; they now hold a token of their own whose policy grants `update` and `read` only, as KEYS.md §4.2 has it, which now warns against `create`. **`restore-check` answered `500`** on a table whose current metadata file was gone, since `Catalog.tableExists` loads the table: it now reports the table `unloadable`, and `DataAdmin.controlLog` passes over such a table; HIPAA-OPERATIONS.md §7 now says where that file's location is (the catalog's `metadata_location`). **A rewrite in an unpartitioned table** (a purge or compaction of the landing ledger) asked for a location with the partition's empty path, giving a key with a double slash, which SeaweedFS keeps under another key, so a repair couldn't find its versions; `TableMaintenance.newLocation` leaves the path out, as Iceberg's own writers do (`TableRestoreTest`). With its KEK destroyed, a stage can't be checked, repaired or erased again through the product: an erased pipeline's database restored afterwards has its schemas deleted again (HIPAA-OPERATIONS.md §8, step 5).

Revision 2026-11-30 (ha), built, after the user's "Yes, build the index" (KNOWN-GAPS.md §5, the patient lookup): the transform stage's **patient index** (§11.4, `patients-index`). Beside the gold sink, `<sink>_patients` holds, for each patient identifier a FHIR record names, two keyed hashes (of system and value, and of the value alone; HMACs with the sink's ID key under labels of their own) and where the record is; written with each batch and committed before its records; partitioned by day, sorted by key, with a bloom filter on the key; kept, purged, compacted, restored and erased with the sink. `patients` with identifiers goes through it over any span and reads only the records it points to; listing, and a stage without an index, keep the 31-day scan. `patients-index` indexes records stored before the index (or by a release without it), moving the table property `sdh.patient-index.indexed-from` back. `PatientIdentifiers` moved to connector-core. Measured on the sandbox (SANDBOX.md, Checked): a lookup of 894 records in 17 s, four days' 10,767 records indexed in 67 s. Found there: a scanning operator command doesn't fit beside the stage in a 1,088 MiB transform pod (exit 137); it ran at 2 GiB. After the user's "Yes, redo the sums", the sandbox's transform pods have 1,920 MiB, the landing pod placed beside the convert pod and the collector and producer beside the split pod (SANDBOX.md "Memory"). Still owed: the index and its backfill at size on AWS.

Revision 2026-11-30 (gz), built, after the user's "Start it then if they need no long session AWS" (KNOWN-GAPS.md §8, "The perimeter"): the perimeter's example files, `deploy/reference/perimeter/`. An egress allow-list (NETWORK.md §3 as a list: destination, from, port, protocol, and whether it goes in the cluster, through an endpoint or through the firewall); for an mTLS push intake, TLS passthrough to the landing node by its name, as a Gateway API v1 listener and TLSRoute, and on EKS an Envoy Gateway GatewayClass with an NLB open to the producers' ranges only; for an OAuth2 push intake, an ALB that ends TLS, applies the WAF and re-encrypts to the pod (unverified hop, NETWORK.md §9). A WAF can't guard the mTLS path: it can't attach to an NLB or read a connection passed through. `platform/push-waf.tf` (with `push_waf`): the producers' ranges, `POST` to the intake's path only, a rate per address, AWS's known-bad-inputs and IP-reputation groups (not the common rule set, which blocks bodies over 8 KB), logs with `authorization` redacted; an empty `producer_cidrs` refuses everything. The reference egress firewall matched TLS names only, so it dropped OCSP and SFTP or SMB sources outside the VPC: `egress_ocsp_hosts` (HTTP host names) and `egress_sources` (address and port) let them through. `terraform validate` passes; nothing applied. The sandbox gateway gained a passthrough listener to the first pipeline's landing node, and `gateway-check` pushes through it: the landing node's own certificate, refusal without a client certificate, nothing for another name, a producer's push landed. Still owed: the AWS files run on AWS, and the control API's ingress on AWS.

Revision 2026-11-30 (gy), built, after the user's "Yes, next item" (the install runbooks, KNOWN-GAPS.md §8): what was owed without an AWS session. The reference settings set `sdh.stage.retention.queue-retention` to the topics' 30 days at the convert and transform stages (they had the 7-day default); a reference PgBouncer, `deploy/reference/pgbouncer/`, from the PoC's, with a pool per stage role, TLS both ways, two replicas apart and its network policy, not run in this form; the AWS audit store in Terraform, `platform/collector.tf` (a log group under the platform key, six years by default, and the collector's Pod Identity role allowed only to add to it; `terraform validate` passes); INSTALL-AWS.md pointed at them; and D18, [INTAKE-ONBOARDING.md](security/INTAKE-ONBOARDING.md): onboarding a push producer (its CA, subject, revocation and results key, all confirmed out of band) or a source (a pinned host key, an account of its own, a bucket policy, a consumer group), the checks and the record, and offboarding, not yet followed with a real sender. Still owed in §8: the perimeter's example manifests, other clouds, and the AWS run itself.

Revision 2026-11-30 (gx), built, after the user's "Yes, next item": ready-made collector configurations for the audit store (HIPAA.md §8.1 item 15; HIPAA-OPERATIONS.md §2.7), in `deploy/reference/collector/`: a shared `collector-base.yaml` and one `audit-<store>.yaml` each for CloudWatch Logs, Cloud Logging, Azure Monitor, Splunk HEC, Elastic, Loki, OTLP and syslog, run together, each keeping every event in a queue on the volume, retried without a limit, over TLS; a hardened StatefulSet of two (`collector.yaml`) and the CloudWatch role's policy. All eight pass `otelcol-contrib validate` 0.162.0. Found by it: the `googlecloud` exporter has no `retry_on_failure`, and 0.162.0 renames `otlphttp` to `otlp_http` (the docs' examples follow). On the sandbox the StatefulSet with the OTLP file delivered to Loki, and an event sent while Loki was blocked was retried, kept through a restart of both replicas, and delivered when unblocked; renaming the exporter with an event queued left that event unsent, since the queue is kept under the exporter's name (now a caution in §2.7). The sandbox's and the PoC's own collectors still use `otlphttp`.

Revision 2026-11-30 (gw), built, after the user's "Yes, start it": the release before run against tables a newer release made (UPGRADES.md §4, §7). `scripts/sandbox.sh images-before <commit> [<transformer commit>]` builds the four customer images from earlier commits through `git archive`, with a Maven local repository of its own falling back to `~/.m2`, into `state/images-before.env`; `deploy` takes either list (`SDH_IMAGES`); `going-back` deploys and checks the current release, the release before, and the current one again. Run with connectors 4be6a88 and transformer 7556ef7 over the tables of the current release (a settings-ledger table and two purge-request columns newer): all three rounds processed the 12 samples alike, the release before let in `drained`, the current one `previous`, no restarts (SANDBOX.md, "Checked"). The image build is now one function over a pair of source folders (`build_image_set`). Untried: an Iceberg column added by a newer release, items part way, the stages' own database roles.

Revision 2026-11-30 (gv), built, after the user's "Yes, next item" and choice of Envoy Gateway: the transform stage's control API deployed for the first time, on the sandbox, behind a gateway (CONTROL-API-DEPLOYMENT.md §2.2, §9; SANDBOX.md, "The control gateway"). `scripts/sandbox.sh gateway-up` holds the demo pipeline's transform workers at none, installs Envoy Gateway 1.10.0 (its `install.yaml` pinned by checksum), and deploys the control API from the transform README's Deployment, Service and policy, renamed for the pipeline, with the test issuer, an HTTPRoute (prefix stripped, 30 minutes) and a BackendTLSPolicy (`deploy/sandbox/gateway/`); `gateway-check` (`scripts/control-gateway-check.py`) passed all of its checks, and changing the policy's hostname made every call fail `503`, so the gateway verifies the pod. Found: the sandbox's images and demo deployment predated `public-base-path` and the set's digest-named ConfigMap (rebuilt and redeployed); `gateway-up` now says to `deploy` first when the set's ConfigMap is missing. Untried: client certificates through passthrough, a sealed stream at size, other gateways.

Revision 2026-11-30 (gu), built, after the user's "Yes, start triage": the interim static analysis's first triage (KNOWN-GAPS.md §3), every SpotBugs and PMD finding of both repositories read, recorded in `build/sast/TRIAGE.md`. Fixed: `BrokerWatch`'s check is volatile and run on a copy, since `close` could clear it while the scheduler's thread ran it; `StageProperties` checks `sdh.stage.registry-schema` and `next-registry-schema` where they're bound (a lower-case identifier), since they reach SQL by name in `ReprocessStore` and `CorrectionStore`, which the admin commands make without the registry that checked it; dead code removed. The reviewed false positives are excluded by class with their reasons (`build/sast/spotbugs-exclude.xml`, the transformer's the same), and PMD accepts an empty catch block with a comment. SpotBugs 318 to 36 (no security finding left), PMD 176 to 140, all reviewed.

Revision 2026-11-29 (gt), built, after the user's "Create the guide.": the WSTL set kit's guide ([WSTL-SET-KIT.md](WSTL-SET-KIT.md) §12, step 4; §14, item 10). It is a class-path resource of the transform stage, `wstl-set/GUIDE.md`, printed by the new `wstl-set guide` and carried in the kit archive as `GUIDE.md`, so a delivery team has it with the kit and needs no repository. It covers the ground rules (synthetic data only, the reviewer isn't the author, no values in messages), running the image (`--user` and a bind mount) or the archive, the process from change ticket to DevOps' `render.sh` with `WSTL_BUNDLE` and `WSTL_SIGNERS`, the workspace and `kit.json`, a Whistle primer around the template, a worked example (a new column through a new code table), the helpers and tables, errors against warnings (the pipeline fails a record on an error and keeps no warning), the sandbox's limits, cases, coverage and its blind spots, validation and supplied packages, signing keys made with OpenSSL, and every code with what to do. Every command was run against the packaged archive: the worked example's new column left the template's cases passing; an unknown code's case kept its error; a changed mapping failed `check` by place and `accept` took it; OpenSSL's keys signed, `verify` accepted the reviewers' file and refused another key; `render.sh` rendered the bundle with the signature patches. `WstlSetToolTest.theGuideExplainsEveryCode` fails if a code in the kit's sources isn't in the guide. The transform README's "Your own sets", the kit README, UPGRADES.md §3.4 and its gap row, INSTALL-AWS.md §3.4 and §5.1 and KNOWN-GAPS.md §5 now point at it. `WstlSetToolTest` (10). Untried: a delivery team using it, and the image alias it gives (the image's run form itself passed in (gs)).

Revision 2026-11-29 (gs), built, after the user's "Yes" to the kit image and "Yes, download them": the WSTL set kit's image and archive ([WSTL-SET-KIT.md](WSTL-SET-KIT.md) §11, question 2). Cut off from the network, the HL7 validator couldn't run: it needs the base specification and terminology packages, and online it asks for the latest of some, so its result could drift. The kit pins seven CC0 packages from packages.fhir.org by SHA-256, as it pins the validator (7.0.3), and runs the validator with `-no-http-access` and a cache of its own (`PackageCache`: the kit's packages and every `.tgz` in the workspace's `packages/`, unpacked safely, its supplied packages' missing dependencies listed as `validation.package_missing`). The same result came online and offline. The transform stage's `-Pdist` build makes `wstl-set-kit-<version>.tar.gz` (about 420 MB); `build-image.sh <stage> kit` makes the `wstl-set-kit` image, the stage's image plus 236 MB, `FROM` it by digest in the release (`sign-release.sh`, which also pushes, scans, signs and attests it and signs the tarball; untried). In the sdh-it VM, the image with `--network none`, a read-only root, another uid and a bind-mounted workspace passed `new` and `check` in 8 s; a named volume took the image's owner and was refused, now in plain words (`kit.io_failed: permission denied (run the kit as the workspace's owner)`, `WstlSetTool.describe`). `PackageCacheTest` (3), `WstlSetToolTest` (9).

Revision 2026-11-29 (gr), asked for by the user ("I'd fix the gap"; option A for the validator): the handover's signature now reaches the pipeline. `render.sh` with `WSTL_SIGNERS`, a PEM file of the reviewers' public keys, copies the bundle's `set.sig` and the keys into the set's immutable ConfigMap and patches the transform and control Deployments with `SDH_TRANSFORM_WSTLSIGNATURE` and `SDH_TRANSFORM_WSTLSIGNERS`, so each pod checks the signature at start (as (fz) built) besides the digest pin. It refuses an unsigned bundle then, `WSTL_SIGNATURE` without signers or beside a bundle, and a signers' file holding a private key; without `WSTL_SIGNERS` it warns that the set is pinned only. `ReferenceManifestsTest` (11). Decided with it: the HL7 validator ships in a separate kit image built from the stage's image by digest, not in the stage's image, which every pod runs and never uses it ([WSTL-SET-KIT.md](WSTL-SET-KIT.md) §11, question 2); not built yet.

Revision 2026-11-29 (gq), two fixes to (gp) the user asked for ("Yes"): the check's report named its kit `development` even from the packaged JAR, since the stage's classes sit inside its Spring Boot JAR and the manifest gives no version; it now reads `META-INF/build-info.properties` and prints `Kit: transform-stage <version>, built <time>`. And determinism (step 5) had no failing test: no WSTL the sandbox loads was found to map differently twice, so `SetCheck` takes the second mapping through a package-private seam (`Remap`), and a test changes one case's second output and checks the check fails there, by code, quoting no value. `WstlSetToolTest` (8) ([WSTL-SET-KIT.md](WSTL-SET-KIT.md) §14).

Revision 2026-11-29 (gp), built: the WSTL set kit's CSV path end to end ([WSTL-SET-KIT.md](WSTL-SET-KIT.md) §12, step 3; §14), continuing from the user's "let's continue with the CSV work". In the Whistle runtime, a code-table plugin (`TablesPlugin`): a set imports each table as a CSV file, read once at the load, and `tables::coding` raises a data check's error for a code not in its table, quoting nothing; the set sandbox allows it. In mapping, `wstl-set-templates`, the templates as a jar the transform stage carries; its CSV template is a laboratory results extract as a FHIR R4 Bundle, with its helpers (`lib/kit.wstl`, copied into each set rather than imported by name), three tables and ten synthetic cases. In the transform stage, `wstl-set` (`bin/wstl-set`): `new`, `add-case`, `check` (manifest, tables, load, cases, determinism, coverage through `ReadTracking`, validation by the HL7 validator's JAR, a reproducible pack), `accept`, `sign`, `bundle`, `verify` and `extract`; every message is a code and words, quoting no value. In the connectors, `render.sh` takes `WSTL_BUNDLE`, and the licence attribution leaves out the `sdh.mapping` group as our own. The report isn't signed: the signature over the digest is what is trusted. `WstlSetToolTest` (6), `TablesPluginTest` (5), `TemplatesTest` (2), `ReferenceManifestsTest` (10). Open: where the validator ships (§11, question 2), the guide, and a determinism-failure test.

Revision 2026-11-29 (go), a trial, not a feature: the WSTL set kit's coverage works with no Whistle runtime change ([WSTL-SET-KIT.md](WSTL-SET-KIT.md) §11, question 1). `ReadTracking`, in the transform stage's tests, wraps a record's input so each value is noted when a mapping reads it (text, number, truth, comparison, or `toString`, which `strFmt` and `strJoin` use). Over the 17 synthetic C-CDA documents the US Core set maps, the output was unchanged byte for byte, at no measurable cost; 3,222 of 30,914 values outside the converter's positions were never read, mostly C-CDA structure and narrative layout, some for the standards team to confirm. Limits: a field only tested in a condition counts as read; a value used only as a key counts as unread. `ReadTrackingTest` (2).

Revision 2026-11-29 (gn): the WSTL set sandbox ([WSTL-SET-KIT.md](WSTL-SET-KIT.md) §3, [STAGES.md](STAGES.md) §17.10.2), the kit's first step, built in the transform stage (`SetSandbox`, used by `WstlSet`). A set may read files inside its own folder only, links followed; isn't given the file built-ins; may import only `CheckPlugin`; and can't use the clock, `uuid` or the debug target, which would log a record's value. No Whistle runtime change: its `BuiltinsConfig` and a subclass of its built-ins plugin carry the limits. A path or plugin refused stops the load; a refused call fails the record (`TRANSFORM_FAILED`, `refused=clock|uuid`), as the runtime resolves functions when they are called. `SetSandboxTest` (6), each refusal beside an unlimited control; the US Core set loads and maps as before (transformer build, 87 tests). The KNOWN-GAPS §5 row is closed.

Revision 2026-11-29 (gm), designed, not built: the WSTL set kit, [WSTL-SET-KIT.md](WSTL-SET-KIT.md). Decided 2026-11-29 with the user: buyers and delivery teams, who aren't developers and can't reach the repositories, make sets mostly for proprietary inputs, to whichever profile their jurisdiction uses; standards sets stay with engineering; sets are written in Whistle, with code tables as data; a set is handed over as a bundle the deployer verifies, never pushed into a running pipeline. Found while designing it: a set can read any file in the pod and load any plugin, so a sandbox comes first (KNOWN-GAPS §5).

Revision 2026-11-29 (gl), drafted, not run: the AWS install guide's offline part (KNOWN-GAPS §8; part 2, a costed run on a new member account, waits for the user's approval). `deploy/reference/aws/terraform/platform/`, apart from the PoC's: one pipeline's VPC with private subnets in three zones and no public address, interface endpoints (KMS, STS, EKS auth, ECR api and dkr, logs, EC2, SSM with `ssmmessages` and `ec2messages`) and an S3 gateway endpoint limited to the pipeline's buckets and ECR's layers, AWS Network Firewall in one zone then a NAT gateway, allowing out only TLS to `egress_domains` by SNI (strict order, `drop_established`, alerts logged), flow logs, resolver query logs; EKS with a private API endpoint only, the api, audit and authenticator logs, Secrets under the platform key, access entries only, three on-demand m7g.xlarge nodes with encrypted disks and IMDSv2 at one hop, the VPC CNI's network policies, and an SSM bastion for the API; RDS PostgreSQL 18 db.t4g.medium Multi-AZ (`rds.force_ssl`, TLS 1.2, SCRAM passwords, connection and DDL logging, 35 days' point-in-time recovery, RDS-managed master secret); MSK, three kafka.t3.small, SASL/SCRAM over TLS only, no auto-created topics, RF 3, `min.insync.replicas` 2, SCRAM secrets made empty and associated once filled, ACLs enforced once the admin has its own; the buckets intake, bronze, silver, gold and backups, all versioned under the platform key, Object Lock on bronze and backups, noncurrent versions and lock for the recovery window, policies refusing plaintext, TLS below 1.2 and protection changes by anyone but the platform administrator; ECR with mirrors for the platform images; a role a stage by Pod Identity, its trust bound to the cluster, namespace and service account, its policy S3 only; Cognito with MFA, a group a permission and a PKCE client. `.../keys/`, applied by a key custodian: the three KEKs and four signing keys of the reference settings' aliases, their policies as KEYS.md §4.2 with no root statement. Both pass `terraform validate` (1.17.2, provider 6.73.0, from the PoC's local provider); neither planned. `deploy/reference/kafka-topics.sh` (each topic and DLQ, 12 and 3 partitions, RF 3, `min.insync.replicas` 2, 30 days, partitions added only with `RAISE_PARTITIONS=1`), `deploy/reference/aws/network-policies-aws.yaml`, and [security/INSTALL-AWS.md](security/INSTALL-AWS.md), ordered by ENVIRONMENT-SETUP.md §0 to §7, every command marked not yet run: the support matrix, the bucket list, the database server and `postgres.sql` on RDS, Kafka users, topics and ACLs on MSK, and the key ceremony filling `secrets.sh`'s folder. Found while writing (INSTALL-AWS.md, "Findings"): the reference network policies assume in-cluster Postgres and Kafka and an S3 interface endpoint; `queue-retention` is left at 7 days while topics keep 30; Cognito needs four more control API settings; `postgres.sql` on RDS needs `createrole_self_grant`. Docs: the KNOWN-GAPS §8 rows it addresses.

Revision 2026-11-29 (gk), built: reference manifests for one pipeline (KNOWN-GAPS §8, chosen by the user ahead of the AWS install guide, which applies them). `deploy/reference/k8s/`: the namespace (restricted Pod Security Standard, labelled `sdh.smiledigitalhealth.com/infra-client`), a ServiceAccount a stage with no API token (each associated with its cloud role by Pod Identity or IRSA), the landing node (two pods, `Recreate`, never on one node, a PodDisruptionBudget of `maxUnavailable: 1`), the split, convert and transform stages (rolling updates behind the drain check, zone and host spread, a PodDisruptionBudget, the replicas left to KEDA; the transform stage's WSTL set pinned by `WSTL_DIGEST`), KEDA's ScaledObjects (minimum 1) and TriggerAuthentication, the four control API Deployments with their Services, PodDisruptionBudgets (`minAvailable: 1`) and spread, and the control settings (`control-application.yml`). `kustomization.yaml` makes each stage's settings, each control API's and the WSTL set into ConfigMaps named for their content (the set immutable), so a change is a rollout, and leaves out the network policies a bucket intake doesn't need. `values.env` names every value left to the deployment, with an example pipeline; `render.sh` fills them in (read as data, never run; an `SDH_` name refused, since a stage's secrets go in its Secret) into a new folder, with the stages' settings and network policies, copies the set, builds it with `kubectl kustomize` and refuses anything unfilled but the stages' `SDH_` settings. `secrets.sh` makes each stage's keys and environment Secrets, the control APIs' TLS Secrets and KEDA's login from the key ceremony's folder, refusing a file others may read and an environment file that sets more or less than the stage reads, applied server side so no annotation copies a Secret's data. `kafka-acls.sh` grants KEDA's user, `keda-<pipeline>`, Describe on the scaled stages' inputs and groups, as the AWS PoC's `keda` has (not tried by `KafkaSecurityIT`). Not taken from the PoC: node pools, Spot tolerations and the duties pods (the README says when to add them). `ReferenceManifestsTest` (connector-runtime, 9 tests): every placeholder has a value and every value is used; each stage's Secrets hold exactly the files under `/run/secrets` and the `SDH_` variables its settings read; every Deployment runs as a ServiceAccount defined there, without token, service links, root or a writable root, with memory asked as limited, a host and zone spread and a PodDisruptionBudget, referring only to Secrets `secrets.sh` makes and ConfigMaps the kustomization makes; each ScaledObject's topic and group are those its stage's settings read; the network policies select the pods; and, with `kubectl` and `envsubst`, the example renders and builds and `render.sh` refuses a wrong intake, an `SDH_` value and an existing folder. Not applied to a cluster yet: the AWS install guide will be the first. Docs: `deploy/reference/README.md` ("Deploying"), ENVIRONMENT-SETUP.md §5 step 2 and §11, CONTROL-API-DEPLOYMENT.md §1, the KNOWN-GAPS §8 row removed.

Revision 2026-11-29 (gj), built: a second key while a stage's inbox key or the stage before's signing key is replaced (KEYS.md §5, §8; KNOWN-GAPS §5, agreed with the user 2026-11-29). `sdh.crypto.keys.overlap`: `until`, and the old `inbox` (`kid`, `pem`, `passphrase`), the old `landing-signer` (`kid`, `pem`), or both. `MessageOpener` takes an `Overlap`: a message whose `kid` names no current key is tried with the old keys while the clock is before `until`, and each one opened with an old key is told to its listener; after `until` the old keys open nothing (`UNKNOWN_RECIPIENT_KEY`, `UNKNOWN_SIGNER`, and the reconcilers redo the item as before) and the end is told once. Everything the stage seals or signs stays under the new keys: `recipient`, `signing` and its own `inbox.public-pem` are the new ones, and the overlap only reads. `KeyMaterial` refuses to start when an old key has a new key's `kid` (or the stage's own signing `kid`) or is the same key (the private scalar, or the public key's SHA-256), when the new key is missing, when `until` is, when the overlap names no old key, and on a landing node, which opens no messages; an overlap whose `until` has passed at a start loads nothing. Audit events (`KeyOverlapAudit`, AUDIT-EVENTS.md §4.6): `keys.overlap_started` for each old key at a start, `keys.previous_key_read` (the first read with each old key at once, then a count at most once a minute, the rest at the end or at stop), `keys.overlap_ended`, and `keys.overlap_expired` (W) for a start after `until`; new fields `sdh.key_role`, `sdh.kid`, `sdh.kid_previous`, `sdh.overlap_until`. Not covered: a stage's own old signing key, for reprocess messages it queued to itself before its own key changed (refused and redone). Tests: `connector-contract` `KeyOverlapTest` (both keys open, reads told, nothing after the end, an old key under a current `kid` refused); `file-connector` `KeyOverlapTest` (both keys accepted through `KeyMaterial` and the audit events, new output under the new keys only, no old key without an overlap, an expired overlap, and the configuration errors: same key, same `kid`, new key missing, no `until`, no old key, landing). Not tried: a replacement on the sandbox or AWS with messages in flight. Docs: KEYS.md §2, §5, §8; CONFIGURATION.md §4; AUDIT-EVENTS.md §2, §4.6; the KNOWN-GAPS §5 row removed.

Revision 2026-11-29 (gi), built: a collector with a private CA (OBSERVABILITY.md §9, chosen by the user). `sdh.telemetry.otlp.trusted-cas`, a PEM file of CA certificates (`OtlpTrust`: read at start, refused if unreadable or holding no certificate, naming the setting). Set, every exporter trusts those CAs only: the OpenTelemetry span, log and metric exporters (`setTrustedCertificates`), the admin commands' audit exporter, and the JVM's metrics, whose Micrometer registry gets an `OtlpHttpMetricsSender` over the JDK's `HttpClient` with a TLS context of the CAs (Boot's own sender backs off for a bean of that type). Unset, the JVM's trust store and Micrometer's own sender, as before. Tests: `OtlpTrustTest` (unset, a keytool-made CA, a missing file, a file with no certificate). Not tried: an export to a collector with a private CA's certificate. Docs: OBSERVABILITY.md §2.1, §9; KNOWN-GAPS §6.

Revision 2026-11-29 (gh), built: the test owed for an intake's type changed under the same name (KNOWN-GAPS §6, chosen by the user). The ledger keys an item by intake, path, size and `versionText()`; the directory route reports a file's time in milliseconds (`GenericFile.getLastModified`), SFTP in whole seconds (`getMTime() * 1000`). `SftpSourceTest.aDirectoryItemServedBySftpKeepsItsVersionOnlyInWholeSeconds` serves the same files both ways: a file whose time has no fraction of a second has the same version text, so it is taken for the one already landed; one with a fraction is a new version, landed again as a duplicate (nothing dropped). No code changed. SMB's and the object stores' versions (an ETag or generation added) are read from the code, not tested. Docs: UPGRADES.md §3.5 step 4, §7; KNOWN-GAPS §6 row dropped.

Revision 2026-11-29 (gg), built: the push intake's own limits (KNOWN-GAPS §5, chosen by the user). Tomcat's `maxConnections` and `acceptCount` on the push connector, from `sdh.landing.http.max-connections` (100) and `accept-count` (20): connections past the first wait in the accept queue, past both are refused, before TLS or a thread is spent. `PushRateLimit`: a token bucket per authenticated sender (the same sender key as idempotency and results), `pushes-per-minute` (600; 0 for none) with a burst of a tenth of it, at least one; past it `429` with `Retry-After` (the seconds until the bucket holds a push), counted as `sdh.push.requests{result=limited}` and audited `push.rate_limited` once a run, with the intake only (no sender, as the other push events). Checked after authentication and before the body is read, so a limited push costs no landing. Buckets are bounded by the senders the intake accepts; full ones are dropped past 10,000. Unauthenticated floods are bounded only by the connection caps: the load balancer's per-client limits stay advised. Tests: `PushRateLimitTest` (burst, refill, first of a run, `Retry-After`, no limit), `PushMtlsApplicationTest.capsItsConnections`. Not tried: a flood against a running node. Docs: NETWORK.md §9, ENVIRONMENT-SETUP.md, CONFIGURATION.md, AUDIT-EVENTS.md, the landing README, §5.3.15 settings.

Revision 2026-11-29 (gf), built: the alert rules and a dashboard shipped (KNOWN-GAPS §5, chosen as local work by the user). `deploy/reference/prometheus-rules.yaml` holds OBSERVABILITY.md §6.1's nine alerts as Prometheus rules, in four groups (intake, progress, failures, resources), with the metric names Prometheus 3's OTLP receiver makes (dots to underscores, `_total` on counters, `_seconds` and `_ratio` from the units) and the attributes as labels (`sdh_intake`, `sdh_error_code`), grouped by `service_namespace` and `job`. "No progress" fires for a stage storing nothing for 15 minutes while another stage of its pipeline stores, since which stage comes before which is the pipeline's; "telemetry missing" for a job whose `target_info` was seen in the past hour and not in the past 10 minutes, so it needs no list of stages; "failures rising" for a half hour's rate above three times the week's and above one a minute. Three thresholds are marked for the operator to set (the poll, the latency target, a planned stop). `deploy/reference/grafana-dashboard.json`: 18 panels (now, flow, failures, resources) with a data source and pipeline picker. `promtool check rules` (Prometheus 3.5.0, run in the sdh-it VM) passes all nine. Not tried: the rules in a running Prometheus, the dashboard loaded into Grafana, an alert fired on the sandbox. Docs: OBSERVABILITY.md §6.3, §9; deploy/reference/README.md; KNOWN-GAPS §5 row dropped.

Revision 2026-11-29 (ge), built: seven small product gaps from KNOWN-GAPS §5, asked for by the user ("Yes, start those"). **No service account token in the kits.** Each stage README's Deployments, workers and control alike, set `automountServiceAccountToken: false`; the AWS PoC's patches have since 2026-11-12, with EKS Pod Identity (HARDENING.md §2.5, §6). **Gold readers' broker rights.** `deploy/reference/kafka-acls.sh` grants each reader named in `GOLD_READERS` `Read` and `Describe` on `<p>.fhir` and `Read` on its consumer group, both `<reader>-<p>`; names are checked, and the script never removes one (IDENTITY.md §9). **A bind address for each listener.** `sdh.landing.http.address`, `sdh.stage.ready-address`, `sdh.control.address` and `sdh.control.probe-address` (`ListenAddress`: an IP address or a name the host resolves; unset, every interface as before); a name that resolves to nothing stops the start, naming the setting (NETWORK.md §2). **The ingress's prefix on the paths the control API answers.** `sdh.control.public-base-path` (a plain path, checked at start) is put before `Location` and a finished operation's `resultAt` as they are sent; both are kept, and replayed, as the pod's paths, so a change of the setting applies to answers kept before it. `X-Forwarded-Prefix` was weighed and dropped: a header any caller could send would decide where other callers are sent. **Control pods checked for their release.** `ControlReleaseCheck` compares the pod's release with its stage's current and previous let-in releases (through the stage's `DrainAdmin` context, at start and each minute after): neither, and `/readyz` answers `503` and `control.version_held` is audited; matched again, `control.version_matched`. A stage with no release let in, and the landing node, which keeps none, aren't checked; a look that fails keeps what was last found, and a pod that has never looked is held. **`store-versioning` behind an access point.** A Multi-Region Access Point accepts neither `GetBucketVersioning` nor `ListObjectVersions` (AWS's list of its operations), so following `s3.access-points.<bucket>` alone couldn't work; with the user's choice of S3 Control (over a setting naming the buckets), `StoreVersioning` reads the access point's ARN, finds the buckets behind it (`GetMultiRegionAccessPointRoutes`, asked of each of the five regions that answer for routes in turn; `GetAccessPoint` for a single-region one) and asks each in its own region: on only if every one is, off if any is. New dependency: the AWS SDK's `s3control`. New rights, documented, applied nowhere: `s3:GetMultiRegionAccessPointRoutes` or `s3:GetAccessPoint`, and `s3:GetBucketVersioning` on each bucket behind. The restore repair still lists versions through the FileIO, which a Multi-Region Access Point refuses: kept in KNOWN-GAPS §5. **Every HL7 v3 code system's URI** (mapping repository, US Core 6.1 set): `common::V3CodeSystem` maps each of the 181 CodeSystems in `hl7.terminology.r4#5.0.0` with an OID under `2.16.840.1.113883.5` to its `terminology.hl7.org` URI, generated from their identifiers, the 14 the set had first; `KnownCodeSystem` keeps the rest, so other OIDs never scan the v3 list. Three samples' baselines changed, each only in a coding's system (RouteOfAdministration, ObservationValue). Tests: `ListenAddressTest`, `DrainGateTest.theReadyPortBindsItsAddress`, `PushMtlsApplicationTest.bindsTheAddressGiven`, `ControlServerTest` (a bad base path or address stops the start), `ControlActionsTest` (`Location` under a base path), `ControlReleaseCheckTest`, `StoreVersioningTest` (access point ARNs and verdicts behind them, with fake lookups); the mapping's 359 tests. Not tried: a host with two networks, a real access point, a control rollout on the sandbox. Docs: NETWORK.md §2, §9; HARDENING.md §2.5, §6; IDENTITY.md §9; UPGRADES.md §3, §7; CONTROL-API-DEPLOYMENT.md §2.2, §4, §9; HIPAA-OPERATIONS.md §7.3; AUDIT-EVENTS.md; the stage READMEs; the set's README.

Revision 2026-11-29 (gd), built: the control API's token checks fit the identity providers' defaults (KNOWN-GAPS §5, from IDENTITY-PROVIDER.md §8), asked for by the user ("Yes, start those"). **The profile allows tokens issued for up to 90 minutes.** `ComplianceRules.CONTROL_TOKEN_LIMIT` is now 90 minutes, the longest of Entra ID's default access tokens (60 to 90), so an Entra ID tenant sets `max-lifetime: 90m` without a token lifetime policy or a waiver; the API's default stays `1h`. The limit stays on the issued lifetime (`exp − iat`): checking the time left (`exp − now`) instead was weighed and dropped, since it would refuse a 90-minute token for its first half hour and accept it after. **The audience may be read from another claim.** `sdh.control.auth.jwt.audience-claim` (default `aud`) names it; `client_id` lets Cognito's access tokens, which have no `aud` unless resource-bound, pass, while its ID tokens, which name the client in `aud`, are still refused. **The roles claim may be a path.** `roles-claim` is looked up by its name first (custom claims named by URLs keep working), then as a path of objects' names separated by dots (`realm_access.roles`). **MFA claims may be lists and have other names.** `mfa.acr-claim` and `mfa.amr-claim` (defaults `acr`, `amr`) name the claims, and each may hold one value or a list: Entra ID's version 2 tokens pass with `acr-claim: acrs` and an authentication context's ID, and an Okta token inline hook's claim of its own name is read. **A refusal names its reason's class.** Each token check fails with a `ControlConfiguration.Refusal` carrying its class; `control.unauthenticated`'s `sdh.reason` is now the first failed check's class (`issuer`, `audience`, `expired`, `lifetime`, `mfa`, `principal`, `other`) or, for a failure no check made, `signature`, `no-credential`, `keys-unavailable` or `not-listed`, in place of the exception's class name; the caller's `401` still says only `unauthenticated`. Tests: `ControlTokenTest` (audience claim, roles path, each reason's class), `ControlMfaTest` (`acrs`, a renamed `amr`, single values), `ControlServerTest` (the reasons of five refused calls), `ComplianceRulesTest` (90 minutes passes, 91 doesn't). None of it is tried against a real provider's tenant (KNOWN-GAPS §6). Docs: IDENTITY-PROVIDER.md §4, §5, §7, §8; CONTROL-API-DEPLOYMENT.md §3.1, §4; CONFIGURATION.md; AUDIT-EVENTS.md; CONTROL-API-DESIGN.md; IDENTITY.md.

Revision 2026-11-29 (gc), built: an erasure certificate names a KEK changed by redeploying its setting (KNOWN-GAPS §5, from A12 (fr)), asked for by the user ("Yes, KEK gap next"). **Each KEK a stage starts with is kept in its control log.** `ControlLog.keepKek` keeps a `kek` entry for it beside the stage's tables (§18.6), named `kek-` and the first 32 hex digits of the reference's SHA-256, with the reference as a field and `stage` as its principal; `keep` leaves an entry already there as it is, so a start under a KEK already kept costs one existence check. The landing node, split and the record stages (convert, transform) keep it at each start, once their tables are loaded, with the KEK `KekWatch` read (the setting's, or the one rotated to); `ControlLog.of(table, scope)` opens the log as `DataAdmin.controlLog` finds it. A store that can't be written stops the start, as a store that can't be written stops the stage anyway. The erase's `retired` takes the `kek` entries as it takes rotations' and re-keys' ends: any not stored under now is a `retiredKeks` entry. The control store was chosen over the settings ledger, which keeps only hashes, in the database a restore takes back in time. `restore-check` passes `kek` entries over: they are records, not changes to make again. Tested by `ControlLogTest.keepsEachKekOnce`, `DataLifecycleTest.eraseDropsEverythingAndSignsACertificate` (a KEK kept at an earlier start, not stored under, is retired; the one in use isn't) and `RestoreCommandsTest.makesTheControlChangesAgain`. Left: a KEK a stage used before this release isn't named, unless a rotation or re-key moved from it; not run on the sandbox or AWS.
Revision 2026-11-29 (gb), built: revocation of the push intake's producer certificates (KNOWN-GAPS §5), asked for by the user ("Yes, push intake next"). **The control API's checks, on the push intake's Tomcat.** `ControlCrl` (fu, ga) becomes `ClientRevocation` in `connector-stage`, its log events named by whoever uses it (`control.crl_reloaded` unchanged; `landing.push.crl_reloaded`, `crl_unreadable`, `crl_reload_failed` for the push intake); `PushWebConfiguration` adds it as a connector customizer after Spring Boot's TLS set-up, stopped with the server. `sdh.landing.http.mtls.crl` (lists, one for each CA in a producer's chain, looked at every `crl-reload`, 1 minute, and taken up without a restart) and `sdh.landing.http.mtls.ocsp` (each certificate's responder, hard fail, falling back to the lists) are as the control API's; a list file that can't be read stops the node's start (`HttpSettings.of`). A revoked producer certificate is refused in the handshake though its subject is listed, so nothing it sends lands. **The profile:** the new check `push-revocation` refuses an HTTP push intake with `mtls` and neither setting (45 CFR 164.312(d), (e)(1)); no deployment here uses an mTLS push intake, so none changes. Tested by `PushMtlsApplicationTest.refusesOtherClients` (a listed producer's certificate the CA revoked fails the handshake; the others' pushes land with the list in force) and `ComplianceRulesTest.producerCertificatesMustBeCheckedForRevocation`; OCSP on the push intake rests on `ControlServerTest`'s test of the same class. Not run on the sandbox or AWS.
Revision 2026-11-29 (ga), built: the control API's client certificates checked by OCSP, and through an intermediate CA, two of what A8 (fu) left, asked for by the user ("Yes, OCSP next"). **OCSP:** `sdh.control.auth.mtls.ocsp: true` sets `ocspEnabled` on each of the connector's TLS hosts (`ControlCrl`, which now takes either check or both), and Tomcat's JSSE path adds a `PKIXRevocationChecker` to that host's trust manager, so nothing JVM-wide (`ocsp.enable`) is set: the checker asks the responder each certificate names in its authority information access, about each certificate of the chain, on each new connection. Hard fail (`ocspSoftFail` false): a certificate whose status can't be had is refused unless the lists, if set, say it isn't revoked, so with OCSP alone every client is refused while the responder is unreachable; a slow one holds the handshake up to the JDK's `com.sun.security.ocsp.timeout`. **Intermediate CAs:** the CRL file may hold a list for each CA, concatenated, and every certificate of the chain but the trust anchor is checked: an intermediate's client certificates need its list and the root's. That already worked; it is now tested and documented. **The profile:** `control-revocation` passes a control API with the lists or OCSP. NETWORK.md §3 adds the responder as a connection the control pods make (usually HTTP, port 80); the reference policies don't open it. Tested by `ControlServerTest.asksTheResponderAboutAClientCertificate` (a test responder signing with the CA's key, BouncyCastle: good let in, revoked refused, responder gone refused) and `checksEachCaOfAChain` (with both lists, revoked refused and current let in; without the root's, refused), and `ComplianceRulesTest`. Not done: a responder of the deployer's choosing, a cache of answers, soft fail, fetching lists from a distribution point, revocation of the push intake's producer certificates; not tried against a real CA's responder; not run on the sandbox or AWS.
Revision 2026-11-29 (fz), built: A9 of the HIPAA vendor review (KNOWN-GAPS §5), a signed WSTL set, asked for by the user ("Let's start at A9."), who chose a detached signature over a signed OCI artifact, and the signers or the pin to satisfy the profile. **A set may carry a detached signature, checked at start.** What is signed is the set's statement, the line `set-digest` prints (`<digest>  <name>@<version>` and a line feed; `SetSignature.statement`, which `set-digest` now prints too): the digest covers every file, so the signature covers the set, and the signature sits beside the set rather than in it, leaving the digest as it was. `sdh.transform.wstl-signers` names a PEM file of one or more public keys (EC, RSA or Ed25519, so a new key can be added before the old is retired), and `sdh.transform.wstl-signature` the signature, base64 as `cosign sign-blob` writes it or DER as `openssl dgst -sha256 -sign` does; SHA-256 with ECDSA or RSA (PKCS #1 v1.5), or Ed25519. With signers, `TransformConfiguration.load` refuses, and closes, a set whose signature is by none of them, and refuses signers without a signature and a signature without signers (`transform.set_not_loaded`, naming the setting, the set's digest and the number of keys, never a key or signature); `transform.set_loaded` gains `signer` (`sha256:` and the first 16 hex digits of the key's SPKI digest, or `none`). Pin and signers may both be set, and both must then hold. **The profile:** `wstl-unpinned` now passes a transform stage with either `sdh.transform.wstl-digest` or `sdh.transform.wstl-signers`. With signers the deployer no longer chooses what runs; the signing keys belong with the reviewers, and the signers' ConfigMap is as sensitive as the Deployment (UPGRADES.md §3.4). The README's Deployment shows the signature as `set.sig` in the set's ConfigMap and the signers in their own, commented out; `apply.sh` and the sandbox still pin only. Tested by `SetSignatureTest` (each key kind, either encoding; another statement, a stranger's key, a non-signature; unreadable or keyless signers, an empty, oversized or missing signature), `TransformConfigurationTest.loadsTheSetSigned` (with and without the pin; the environment variables) and `doesntStartUnsigned`, `SetDigestTest` (the statement), and `ComplianceRulesTest.aWstlSetMustBePinnedOrSigned`; a signature made with openssl (ECDSA, DER and base64; Ed25519) checked by hand, and its fingerprint matched `openssl pkey | sha256sum`. Not done: a set larger than a ConfigMap (1 MiB), which a signed OCI artifact would bring; the set isn't checked again after start; not run on the sandbox or AWS.
Revision 2026-11-29 (fy), run: the sandbox harness and an AWS session, asked for by the user ("Ok AWS session. And how about the sandbox session?"), the AWS spend approved up to $6 ("Approve, up to $6"). **Sandbox:** all 11 scenarios pass (support, access, load, failures, breakglass, pause, keys, outages, failover, restore, erasure) in 14 min 13 s, with the memory-swap check (fv) and `enableServiceLinks: false` (fw) on minikube; the VMs stopped after. **AWS, with the (fx) images:** the harness's restore scenario passes (296 s), so the stage roles' missing `s3:ListBucketVersions` and `s3:GetObjectVersion` were the whole of (fw)'s failure. **Patient lookup (A13):** over the span 2026-11-29 to 2026-11-30 it read 17,000 records (15,000 of them not FHIR) in 1,383 s, about 0.08 s a record (it was 1.6 s after (fw)'s span scan, and 30 s before), in one sealed export part. The span held 17,000 records, not the 32,000 objects loaded that day; why was not traced. At that rate a day of 32,000 records takes about 45 minutes, inside the 15 days an access request allows; a multi-year lookup at size is still owed (KNOWN-GAPS §5).
Revision 2026-11-29 (fx), built: the patient lookup reads each record by its position in its data file, asked for by the user ("Start.") after (fw) left it at about 1.6 s a record. **The scan that finds the records now says where each one's rows are.** `CommittedRecords.eachBetween` (a span) and the new `eachOf` (items, `ITEMS_A_SCAN` a scan) project Iceberg's `_file` and `_pos` metadata columns with the rows, and take each data file's size from the scan's plan, giving a `Place` (file, size, first row) with each record. `RecordTable.location` puts it in the record's `StorageRef`, so `RecordInputStream` reads the rows by position (PERFORMANCE.md §3.2), as it does for a queue message, not by a scan of the record's day. A place it can't use (the file compacted away, or its rows another record's) still falls back to the scan. A projection, unlike `select`, doesn't add the filter's columns, so `chunk_index` and `ingested_at` are projected too. **Found while testing it:** the fallback scan found a record's rows by item, number and day only, and an operator's correction has its record's item and number (STAGES.md §15.6c), so reading either by scan threw `ChunkIntegrityException`. The scan now filters on the record ID too. Tested by `ConvertStageTest` (each place holds the record's own chunks, in order; a record read by its place is the record read by scan; a first row shifted by one is caught). Timed on AWS in (fy): about 0.08 s a record.
Revision 2026-11-29 (fw), built and run on AWS: the unattended night's session, approved by the user up to $10 ("Approve, up to $10"), with A1 to A12, A8's CRL and the memory-swap check (fv) on EKS. **What the runs found, each fixed except where noted:** PgBouncer's Deployment had two `strategy` keys, so `poc.sh up` failed (`state.yaml` keeps maxSurge 0); the harness pipeline's roles were refused by `pg_hba` once A7 took them out of the catalog role, so the line names them; every Service put `<SVC>_PORT=tcp://…` variables into every pod, which Spring read as `sdh.control.*` settings, so the hipaa profile refused the control pods as plaintext and landing crash-looped after the database came back: every kit Deployment now sets `enableServiceLinks: false`, checked by `HardeningGuideTest`; and the AWS harness reads its test issuer's keys over HTTP, under a waiver scoped to the harness (KNOWN-GAPS §7). The stages pass the memory-swap check on EKS. **Harness:** 10 of 11 scenarios pass (support, access, load, failures, breakglass, pause, keys, outages, failover, erasure); restore fails, convert's repair refused by S3, likely for want of `s3:ListBucketVersions` and `s3:GetObjectVersion` in the stage roles: added on each stage's own buckets and applied after the session with the user's approval ("Yes, add them"); the scenario passes since (fy). **Comparison with run Q** (100/s, 32,000 objects, maxima 6/12/18, Graviton3 burst): load-20261129T071514Z took 650 s, 49.2 docs/s (Q 535 s, 62.6), and the repeat load-20261129T101036Z 560 s, 57.1 docs/s, p50 / p99 landed to gold 120 / 366 s (Q 95 / 332), $12 per million; both exactly once, none left behind. Most of the first run's gap was noise; convert's register step stayed slower in both (0.29–0.31 s a batch against 0.17), a small cost of A1 to A12. **Patient lookup (A13):** over a day of 32,000 records it read about 30 s a record, about 12 days for the day: after finding the span's items it scanned the whole table once an item, and a table partitioned by day can't prune on an item. `CommittedRecords.eachBetween` now reads the span in one scan, pruned to its days, and `--item-id` lists go through `withCorrections`, 500 items a scan; both read records made from operators' corrections too, which the help promised ("every copy and revision") and `all` left out. On AWS that came to about 1.6 s a record (911 in 25 minutes), still about 14 hours for the day: each record's read is its own scan, since the admin's `RecordLocation` carries no data file or row, so `RecordInputStream` can't read by position. Carrying each row's file, size and position out of the span scan is owed (KNOWN-GAPS §5). Tested by `ConvertStageTest`. The sandbox wasn't run: its VMs need 22 GiB and the host had 20 GiB free.
Revision 2026-11-29 (fv), built: a stage checks that its memory can't be swapped to a disk (KNOWN-GAPS §5), asked for by the user before the AWS run ("Execute the plan"). **The profile's new `memory-swap` refuses a stage whose memory may be swapped to a disk.** `ComplianceRules.swap` reads the host's `/proc/swaps` (which a container sees as the host's) and, if it lists an area other than zram, the container's cgroup v2 `memory.swap.max`: the stage starts if there is no such area or the limit is `0`; a limit of anything else, or either file unreadable (cgroup v1, or not Linux), is a finding. zswap writes only to a swap area behind it, so it is covered. The check is of the host, not the settings: `ComplianceGuard` and the support bundle's compliance answer read the files (`ComplianceRules.hostFile`); `evaluate` without a host reader, as for a deployment's settings checked elsewhere (`ReferenceConfigurationTest`), doesn't look. Encrypted swap is waived (`sdh.compliance.waive.memory-swap`) with that reason, since it can't be told from plain swap from inside. Hibernation and memory snapshots of the VM can't be seen from the node and stay the platform's (HARDENING.md §3). Tested by `ComplianceRulesTest`; on EKS the stages pass it (`compliance.checked profile=hipaa count=0`, (fw)); not yet run on the sandbox. Found while building it: `ItemPurgeClearTest` failed at random, from Iceberg 1.12 comparing UUID bounds signed ([apache/iceberg#14216](https://github.com/apache/iceberg/issues/14216)): with random (v4) item IDs a file's two items may span the sign bit, and a filter on either skips the file. Item IDs are UUIDv7 (`UuidV7`), whose top bit stays 0 for millennia, so the product's filters are right; the test now uses UUIDv7 IDs and `findsAnItemAmongFarApartItems` checks two far apart (KNOWN-GAPS §5).

Revision 2026-11-28 (fu), built: A8 of the HIPAA vendor review (KNOWN-GAPS §5), revocation of the control API's client certificates, asked for by the user ("begin A8 as recommended"), a CRL only. **A revoked client certificate is refused in the TLS handshake.** `sdh.control.auth.mtls.crl` names the CA's certificate revocation list, PEM or DER; `ControlCrl`, a Tomcat connector customizer run after Spring Boot's SSL set-up, sets it as each TLS host's `certificateRevocationListFile`, so Tomcat's PKIX trust manager checks it with revocation on: a revoked certificate is refused even with its subject listed, and every client certificate once the list is past its next update. The file is looked at every `sdh.control.auth.mtls.crl-reload` (1 minute); when its contents change and hold a CRL, the connector's TLS hosts are reloaded (`reloadSslHostConfigs`) without a restart; a list that can't be parsed is logged as `control.crl_unreadable` and the one in force kept. A list that can't be read at startup keeps the API from starting (`ControlSettings.check`). The profile's new `control-revocation` refuses a control API taking client certificates without one. Tested by `ControlServerTest` (a revoked certificate refused, another of the same subject let in, a new list taken up, an unreadable one refused at startup) and `ComplianceRulesTest`. Not done: OCSP, fetching the list from the certificate's distribution point, a list per CA where an intermediate CA issues the client certificates, and revocation for the push intake's producer certificates.

Revision 2026-11-28 (ft), built: the rest of A11 of the HIPAA vendor review, a pipeline-wide purge, asked for by the user ("Build it now"). **A purge asked at the landing node is the pipeline's.** Since (fq) no stage may write another's schema, so the purge isn't sent to the others: they read it. The landing node's `PurgeRequests` (`pipelineOf`) marks each purge it is asked `pipeline`; `sdh_control_purges` gains `pipeline` and `origin`; the landing node grants `SELECT` on it to each role with `USAGE` on its schema (`SchemaReaders`, the grant `StageRegistry` made for `stage_item`, now shared), and `postgres-layout.sql` gives the split, convert and transform roles that `USAGE`. A stage whose `sdh.maintenance.purges-from` names the landing node's schema takes up, at each maintenance tick before its own purges, every pipeline purge it hasn't yet (`PurgeRequests.adopt`, one `INSERT … SELECT` under the same operation ID, requester and ticket, `origin` the landing node's scope), audits each as `data.purge_adopted`, and carries it out as its own, with no second approval: the landing node's was the four eyes. Purges asked before (`pipeline` false) aren't taken up. One that can't be read is tried at the next tick. A restore's repair asks the landing node's again from its control log, and the stages take it up again. `purges` answers `pipeline` and `origin`. `deploy/reference/` sets `purges-from` on the three stages; the migration script makes the grant at once; the Testcontainers harness sets it, and its retention scenario now asks once, at the landing node, and checks each stage did it; on the sandbox, whose pipelines share `public` (`Target.pipelinePurges` false), it still asks at each stage. Tested by `StageRolesIT` (each role takes up the landing node's purge, once, and may neither change it nor read the rest of the schema) and the harness. Not done: a schema holding more than one landing node's purges (the sandbox) would have each stage take up all of them, so `purges-from` must name a schema of this pipeline's landing node alone.

Revision 2026-11-28 (fs), built: part of A11 of the HIPAA vendor review (KNOWN-GAPS §5), what a purge leaves, decided with the user ("keep the failure records and remove the hash"). **A purge keeps the item's failures and ledger entry, without what could name its content:** once no row is left to rewrite, `PurgePass` clears `reason_enc`, `reason_key` and `reason_kek` on the item's failures and their events (operators' free text), keeping codes, positions, states and who changed them when; at the landing node `ItemPurge` keeps the item's ledger rows with `item_sha256` cleared (a rewrite of the files holding them, as a purge's, through the same fence and snapshot expiry), since a plain SHA-256 of a small item confirms what it held. The done check counts a ledger row as left while its hash is set. Side effects: a repeated push answers its receipt with `sha256: null`; the ledger still recognises the source as landed, so the same source isn't landed again, and an exact copy still links to the purged item by its keyed digest. Tested by `ItemPurgeClearTest` and `DataLifecycleTest`. The pipeline-wide purge is (ft).

Revision 2026-11-28 (fr), built: A9's pin, A10 and A12 of the HIPAA vendor review (KNOWN-GAPS §5), asked for by the user ("Yes, start them"); A11, a pipeline-wide purge, waits on the decision of what a purge leaves (HIPAA.md P4), and the signed WSTL set on a choice of how. **(A10) Retention required under the profile:** the new check `retention` refuses a stage with no `sdh.maintenance.retention-bounds.maximum` or with maintenance off; with a maximum the stage already refuses an unset retention of its own and the control API refuses `forever`, so nothing is kept for ever by default. `deploy/reference/` sets each stage's retention and the maximum as placeholders (`LANDING_RETENTION`, `SPLIT_RETENTION`, `CONVERT_RETENTION`, `TRANSFORM_RETENTION`, `RETENTION_MAXIMUM`), which the AWS harness fills with 30 days and a year; the PoC's pipelines keep 30 days, at most a year; the kits' examples six years. The harness's retention scenario now checks the maximum's refusals and puts back the retention it found, rather than `forever`. **(A9) The WSTL set pinned under the profile:** the new check `wstl-unpinned` refuses a transform stage (one with `sdh.transform.wstl`) without `sdh.transform.wstl-digest`. Signing the set is still open. **(A12) Retired KEKs on the erasure certificate:** `erase` reads the stage's control log before it drops anything, and the certificate gains `retiredKeks` (each rotation's and re-key's ends that the stage no longer stores under) and `controlLogRead`; a KEK changed by redeploying its setting isn't logged, so the key register stays the full list ([security/RETENTION.md](security/RETENTION.md) §4). Tested by `ComplianceRulesTest`, `ReferenceConfigurationTest`, `DataLifecycleTest` and the Testcontainers harness; not run on the sandbox or AWS.

Revision 2026-11-28 (fq), built: a database role per stage (A7 of the HIPAA vendor review, KNOWN-GAPS §5), asked for by the user ("Yes, build A7"). **Inside a pipeline's database, each stage reaches its own tables only.** `deploy/reference/postgres.sql` no longer has every stage act as the catalog role: each stage's login role owns a schema of its own (`landing_<p>`, `split_<p>`, `convert_<p>`, `transform_<p>`), made there by the script, and its `search_path` is `public` alone. The Iceberg JDBC catalog's two tables are made by the script (`postgres-layout.sql`, as Iceberg 1.12 makes them for schema version V1), owned by the catalog role, and every stage may read and write them. No stage may create a schema or anything in `public`. The stage before reads one table of the next stage's, `stage_item` (`ItemEndResender`): the script gives it `USAGE` on that schema, and `StageRegistry`, making the table, grants `SELECT` on it to each role with `USAGE` on its schema and no other right. Code: `SchemaChanges` looks for a schema in `pg_namespace` before `CREATE SCHEMA IF NOT EXISTS`, which Postgres refuses to a role without the database's `CREATE` even when the schema is there; every caller goes through it; `JdbcLeaseStore` makes its schema when its table is qualified, since a record stage makes its lease table first. Settings: each reference stage keeps its lease table in its own schema (`sdh.lease.jdbc.table`), so the landing node's tables leave `public`. `postgres-stage-roles.sql` changes a database laid out before, with the stages stopped: it moves the landing node's tables to its schema, gives each stage's tables to its role and makes the grants, deleting nothing (UPGRADES.md §3.6). Tested: file-connector `StageRolesIT` runs both scripts on Postgres 18 (each stage making its tables as its own role, and the Iceberg catalog opened as one; the refusals of other stages' tables, of `public` and of schemas; the old layout changed with its rows kept); the Testcontainers harness (H1) now lays out its database with `postgres.sql` and runs each stage as its role, with its restore by `pg_restore --create`. The AWS harness takes the same script (`poc.sh harness_database`, the shared file inlined on psql's input), not yet run. Not changed: the sandbox and the AWS performance pipelines, which share one database across pipelines as `sdh_catalog`. Still open: any stage may write any table's catalog rows (IDENTITY.md §9).

Revision 2026-11-28 (fp), built: six of the KNOWN-GAPS §5 audit and access gaps (A1 to A6 of the HIPAA vendor review), asked for by the user ("Yes, start A1–A7"; A7, a database role per stage, is proposed separately). **(A1) No early audit event dropped:** the 1,000-event cap on events held before the journal opens is gone; a process warns once past 10,000 (`Telemetry.EARLY_WARNING`), since a journal opens before any work starts and waiting for room could hold up the thread that opens it. **(A2) `audit-verify` accepts replaced signing keys:** `sdh.crypto.keys.signing.retired` lists their pinned public halves (`kid`, `pem`, `sha256`); each seal is checked with the key its `kid` names (`AuditSeal.kid`, `AuditTrail.verify(…, List<SealKey>, …)`), and one naming none is `SEAL_INVALID`; with no current key known, seals stay unchecked ([security/KEYS.md](security/KEYS.md) §5). **(A3) Configuration changes recorded:** `SettingsLedger` keeps each setting's SHA-256 (of the name and the value `GET /settings` shows, secrets removed) in `sdh_settings_seen` in the stage's schema, by scope, and audits `settings.checked` (with `sdh.settings_digest`), `settings.changed` per setting by name, and `intake.changed` when an `sdh.landing.` setting differs ([security/UPGRADES.md](security/UPGRADES.md) §3.5). Not keyed, unlike the gap's first wording: what is hashed is already shown to a `pipeline.view` holder. **(A4) The OTLP export carries `sdh.chain_id` and `sdh.audit_seq`:** `Telemetry.audit` now appends to the journal first (`AuditJournal.place` returns the `Position`), then exports. **(A5) MFA required in the control API's tokens:** `sdh.control.auth.jwt.mfa.acr` and `.amr`; a token passes with an accepted `acr` or one accepted `amr` method; the profile's new `control-mfa` refuses a token-authenticated control API naming neither. Entra ID's v2 tokens and Okta's custom authorization servers need extra steps or the waiver ([security/IDENTITY-PROVIDER.md](security/IDENTITY-PROVIDER.md) §4, §8). The harness issuer's tokens list `amr: [pwd, mfa]`, and the Testcontainers, sandbox and PoC harness settings require it. **(A6) The restricted CLI:** under any profile but `none`, the CLI runs only commands that read no PHI and need `pipeline.view` alone; any other needs `--break-glass "<reason>"`, audited as `admin.break_glass` (W) before the command's own event, which carries `decision=break-glass` and the reason ([security/IDENTITY.md](security/IDENTITY.md) §3.2). Tested by `EarlyAuditEventsTest`, `JdbcAuditJournalTest`, `SettingsLedgerTest`, `ControlMfaTest`, `ComplianceRulesTest` and `StageAdminTest`. Not run on the sandbox or AWS.

Revision 2026-11-28 (fo), built: telemetry names the pipeline from the settings, asked for by the user ("We should fix the gap with the pipe-line name"; KNOWN-GAPS §5). **`sdh.telemetry.pipeline` is sent as `service.namespace`** ([security/OBSERVABILITY.md](security/OBSERVABILITY.md) §2.2), so the kits' Deployments no longer carry `service.namespace=<pipeline>` filled in by hand, only `service.instance.id`. The name must make a valid namespace (`sdh-<pipeline>`: lower-case letters, digits and hyphens, at most 59), or the stage refuses to start; blank is none. `TelemetryConfiguration` now builds the `Resource` bean (Boot's backs off): Boot's attributes as before, with the pipeline added unless `OTEL_RESOURCE_ATTRIBUTES` or `management.opentelemetry.resource-attributes` give a `service.namespace`, which wins. Admin commands' audit events carry it too (`AdminTelemetry`). The reference, sandbox and PoC settings set it to `${PIPELINE}`, the kits' examples to `claims`, and the Testcontainers harness to its pipeline. Tested by `PipelineResourceTest`. Not run on the sandbox or AWS.

Revision 2026-11-26 (fn), built: the transform stage's WSTL set is pinned, and never changed under running pods, asked for by the user ("Yes, do both") after asking whether sets should be pushed into running pods or the transformer deployed again for each change ([security/UPGRADES.md](security/UPGRADES.md) §3.4). **Decided: no push into a running pod;** a set stays fixed for a pod's life (the drain check, one version an item, reprocess outcomes compared by version all rest on it), and a new set needs no new image, only a rollout. Found while answering: the set's ConfigMap had one name and was edited in place (`apply.sh`, the sandbox), and a mounted ConfigMap changed in place is changed under the running pods. They keep the set they loaded, but each new pod (KEDA scaling out, a restart, a node drained) loads the new set, a new release the drain check holds back, not ready: the stage quietly loses the pods it scales to. Changes, in the transformer: `sdh.transform.wstl-digest` (`TransformConfiguration.load`): set, a set with another digest stops the start (`transform.set_not_loaded`, naming both digests), and `transform.set_loaded` says `pinned`; a value that isn't 64 hex digits is refused; unset, any set loads, as before. `set-digest <set>` (`SetDigest`, a mode of the application, like `admin` and `control`) prints `<digest>  <name>@<version>` with no settings, database or keys. The README's Deployments mount an immutable ConfigMap named for the set (`transform-stage-wstl-<set id>`) and pin it (`SDH_TRANSFORM_WSTLDIGEST`: Spring's environment binding drops the dash). Here: `apply.sh` and `scripts/sandbox.sh` compute the digest with `set-digest` (kept beside the set as `<set>.digest`), create `<stage>-wstl-<12 hex>` immutable, fill in the README's placeholders, and delete the old `<stage>-wstl` once the stage has rolled out. Tested: `TransformConfigurationTest.loadsTheSetPinned` (either case), `doesntStartWithAnotherSet` (another digest, and one that isn't a digest), `bindsThePinFromTheEnvironment`; `SetDigestTest` (the digest the stage computes; a missing set, a wrong usage); the scripts' digest helper and the README's placeholders filled in, offline. Not yet deployed to the sandbox or AWS. Left: signed sets and a compliance check requiring the pin (KNOWN-GAPS.md §5).

Revision 2026-11-25 (fm), built: `audit-verify` reads one snapshot, found by the sandbox's control harness while checking [security/NETWORK.md](security/NETWORK.md) §4's network policies (D1). **A chain still being written no longer looks changed.** `AuditTrail.verify` read a chain's head row, then its entries, as separate statements at Postgres's default READ COMMITTED; an entry committed between the two left the head behind the entries, reported as `HEAD_MISMATCH`, a change. The harness's `erasure` scenario failed so once, on a landing chain one entry long, and passed when rerun. Now the check's transaction begins `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY`: per transaction, not per session, so PgBouncer's transaction mode passes it to no other client. Tested: `JdbcAuditJournalTest.checksAChainBeingWrittenAsOfOneMoment`, which writes entries after the head is read, fails without the change. Run on the sandbox the same day, in rebuilt images, under §4's network policies: all eleven scenarios pass.

Revision 2026-11-24 (fl), built and run on the sandbox the same day: [HIPAA.md](HIPAA.md) §11.4 L3, asked for by the user ("Yes, start L3"). **The `restore` scenario runs at the sandbox level, and all eleven scenarios pass.**
- The sandbox's harness pipeline has a database of its own, `sdh_harness`, and buckets of its own, `sdh-harness-bronze` and `sdh-harness-silver`, which keep object versions. `harness-up` makes them; `harness-down` drops the database and deletes the buckets, every version with them. The demo pipelines keep `sdh` and the shared buckets, which don't keep versions: versioning can't be turned off once on, and nothing in SeaweedFS would expire their maintenance's deletions.
- The pipeline templates (`deploy/sandbox/pipeline/*-application.yml`) take the database and buckets from `sandbox.sh` (`pipeline_database`, `pipeline_bucket`); the demo pipelines' are as before.
- `SandboxTarget` turns versioning on in the harness buckets with the sandbox's admin key, and backs up and restores the database whole, as `AwsTarget` does. That code is now shared, in the harness's `kube.DatabaseBackups`: `pg_dump` in `postgres-0` to its volume, then, with the workers stopped, the control APIs scaled to none, the database dropped, `pg_restore --create`, and the control APIs back.
- Found by running it, fixed in the harness, no product change:
  - after a restore, each control API's port-forward is started again (`PortForward.reconnect`), on the AWS PoC too: one that attached while the new pod started dropped the first TLS handshake;
  - the harness pipelines' reconcilers (split's landing reconciler, convert's) wait 30 s and look every minute, as at the Testcontainers level, on the sandbox and the AWS PoC (`k8s/harness/apply.sh`): with the defaults (10 and 15 minutes) an item the restored registry lacked wasn't sent again within the scenario's 10 minutes.
- Run (2026-11-24, images rebuilt from the working tree): all eleven scenarios pass in 15 minutes, `restore` in 195 s (support 2 s, access 0 s, load 15 s, failures 47 s, break-glass 6 s, pause 128 s, keys 61 s, outages 135 s, failover 104 s, erasure 209 s). The AWS PoC's harness changes are checked offline only (§11.4 A1).

Revision 2026-11-24 (fk), run on AWS the same day (runs P and Q, PERFORMANCE.md §10: 32.5 documents a second at 35/s, p99 124 s; 62.6 at 100/s, $12 a million; Postgres and Kafka not the limit): after (fj), asked for by the user ("no plain-text transmission", for realistic performance measures, with Postgres and Kafka given enough not to be the limit). **Nothing in plaintext on the AWS PoC's network, and a node for its shared services.** Kafka's plaintext listeners (the controller, the broker's own connections, the admin tools in its pod) are bound to 127.0.0.1; the Service, the readiness probe and the network policies have SASL_SSL on 9094 only. `poc.sh up` makes a SCRAM user for each stage of each pipeline with `kafka-acls.sh`'s rights, `keda` (Describe on the stages' inputs and groups; a `TriggerAuthentication` beside each `ScaledObject`) and `gold-check-<p>` (Read on `<p>.fhir`). Postgres takes TLS only (`hostnossl ... reject`). PgBouncer, now two, takes TLS only from the stages and verifies Postgres (`verify-full`), each with half the old pools (110 server connections each, 220 in all; `check-config.sh` multiplies by the replicas). The four stages' settings run the hipaa profile, nothing waived (`ReferenceConfigurationTest` now checks them, and that the sandbox's are refused); the gold check (`GoldCheck`, transformer) logs in to Kafka when `KAFKA_JAAS` is set. Postgres (1.5 CPUs, 4 GiB, `shared_buffers` 1 GiB), the PgBouncers (0.5 CPU each) and Kafka (1 CPU, 3 GiB, 1 GiB heap) move to a new on-demand `m7g.xlarge` node group, `state`, tainted for them (about $0.16 an hour; the autoscaler's cap is 10). Earlier performance results are no baseline for what follows (PERFORMANCE.md §10); the sandbox still runs in plaintext. Fixed on the way up: `KAFKA_OPTS` set (the Kafka image's start script needs it with a SASL listener), and PgBouncer rolls with `maxSurge: 0` (no room on the state node for a third).

Revision 2026-11-24 (fj), built, not yet run on AWS: after (fi), asked for by the user. **A guard against a full database volume, and the exposures documented for buyers.** The AWS PoC's Postgres pod has a third container, `capacity-guard` (the Postgres image, `guard.sh`): it makes Postgres read-only below 10% of the volume free and lifts its hold at 20%, so a WAL outbox the shipper can't send never fills the volume; the shipper warns about anything waiting over 10 minutes; `poc.sh up` refuses to start without the backup bucket and role; `status` shows the volume, the outbox and the archive. Tested locally with stand-ins for `df` and `psql`. For buyers, HIPAA-OPERATIONS.md gains "Securing the broker" (§2.6: no plaintext listener, super users only the brokers' and a break-glass admin, never `User:ANONYMOUS`), "Protecting the backups" (§7: the gap, that the product can't check who may overwrite backups or delete versions, and how to close it: write-once storage, another account, least privilege, alerts), versioning's irreversibility on S3, and §7.2, watching the database's capacity (what to monitor, thresholds, and what to do). HIPAA.md §8.1 items 7 and 12 and §8.5 name the same, for the product and for the PoC.

Revision 2026-11-24 (fi), built, not yet applied or run on AWS: [HIPAA.md](HIPAA.md) §11.4 L4 and L5 (P7, P12), asked for by the user, with the choices they took (stock images, the IAM changes written for review before any apply, the harness pipeline only, versions kept 7 days). **The AWS PoC ready to restore, and to deploy from the reference settings.** Bronze, silver and gold keep object versions, noncurrent ones for 7 days, and the stages' role may read whether they do (`s3:GetBucketVersioning`, for (fg)). Postgres archives its WAL to a new backup bucket: `archive_command` copies each segment into an outbox on the data volume, and a sidecar (the official AWS CLI image, under a role that reaches that bucket only) sends it, each segment once; `poc.sh up` and `db-backup` take base backups; `poc.sh db-restore --to <time>` restores the server to a point in time, keeping the data it replaced, and leaves the stages stopped for HIPAA-OPERATIONS §7's checks and repairs (`db-resume` after). Postgres takes TLS and Kafka has a second listener, SASL_SSL with SCRAM and the standard authorizer; the harness pipeline is deployed from `deploy/reference/` (hipaa profile, its own database from `postgres.sql`, verify-full, a SCRAM user per stage with `kafka-acls.sh`'s rights), with three named changes (AWS-POC.md §8.2). The performance pipeline keeps its plaintext paths, so its runs stay comparable. `AwsTarget` now restores (`pg_dump`/`pg_restore --create` of the harness's database in the Postgres pod), stops workers (`Workers.stop`), and cuts the database by stopping Postgres. Tested offline only: `terraform validate`, the manifests rendered and parsed, the scripts' syntax, the harness's settings rendered from the reference files, `AwsTargetTest`. Applying it needs the user's review of the IAM changes and a session's cost (A1).

Revision 2026-11-24 (fh), built: [HIPAA.md](HIPAA.md) §11.4 L1 (P11), asked for by the user. **Kafka with client certificates, in the control harness.** The Testcontainers target takes a Kafka login (`KafkaLogin`: `scram`, the default, or `certificate`; `sdh.harness.kafka-login`, `SDH_HARNESS_KAFKA_LOGIN` for `scripts/harness.sh`). With `certificate` the broker's client listener is `SSL` with `ssl.client.auth=required`, trusting the harness's CA, and maps a certificate's CN to the user (`ssl.principal.mapping.rules`), so the users and super users are those of SCRAM; each stage gets a client certificate in a PKCS12 store, and its URIs name the store, with its password as a placeholder from the process's environment (`SDH_KAFKA_KEYSTORE_PASSWORD`), as (fd) requires. No stage code changed: Camel's Kafka options and the broker check's admin client (`KafkaCheck`, from the consumer's properties) carry the key store. Tested: all eleven scenarios pass with each login (2026-11-24, 14 minutes each). DEPLOYMENT.md lists it as tested, outside the reference settings.

Revision 2026-11-24 (fg), built: §18.9 step 1's last part, asked for by the user. **The hipaa profile checks that each table's bucket keeps versions.** The compliance rules read settings only, before anything connects, so this check asks the store instead, once the settings have passed: `IngestTables` (connector-core) tells a listener of each table as it is created or loaded (`whenOpened`), and the compliance guard installs `StoreVersioningGuard` (connector-runtime) there unless the profile is off. It asks the store once per bucket (`StoreVersioning`: S3 `GetBucketVersioning`, GCS bucket metadata) and refuses a table whose bucket doesn't keep versions, or whose store won't say, with a new check, `store-versioning`, waivable like the rest and audited once per table when waived. Azure's versioning is a setting of the storage account, which the data plane can't read, so Azure deployments waive it with the reason. A refusal names the table, never its bucket. On S3 each stage's role needs `s3:GetBucketVersioning` (DEPLOYMENT.md); the AWS PoC runs with the profile off, so its roles are unchanged until a reference deployment there (HIPAA.md §11.4, L5). The lifecycle rule for noncurrent versions isn't checked. Tested: `StoreVersioningTest`, `StoreVersioningGuardTest`, `IngestTablesTest`.

Revision 2026-11-24 (ff), built: [HIPAA.md](HIPAA.md) §11.1 P9, DS4P privacy segmentation, decided with the user once they had put the HL7 DS4P R1 guide (CDA R2 and Privacy Metadata Content Profile) to hand. **The mapping follows DS4P at all three levels, and replaces (fe)'s "more restrictive wins".** In `mapping` (us-core-6.1, `secondary/security.wstl`): a section's own `confidentialityCode` labels the resources made from it, up or down from the document's; a statement's Privacy Annotation (`entryRelationship` 2.16.840.1.113883.3.3251.1.11, organizer 2.16.840.1.113883.3.3251.1.4) labels the resource made from it, the innermost confidentiality winning, and adds its obligation and refrain codes (v3-ActCode) and purpose of use (v3-ActReason) to that resource's `meta.security`, each resource map passing the statements it reads (`r4::EntryMeta`); the Privacy Markings Section's annotations (2.16.840.1.113883.3.3251.1.5) put their obligation, refrain and purpose-of-use codes on every resource. The Bundle and the Composition take the high-water mark of the document's, the sections' and every annotation's confidentiality, so the gold row's `confidentiality` column, unchanged, holds it; handling codes go on resources only, never on the Bundle or the row. Codes are carried as sent (the guide itself spells a refrain code two ways); none is invented. Warnings: an annotation's code outside the binding, an annotation or section above the document's code, and an annotation without a confidentiality. The "entries not mapped" check reads annotations as taken. DS4P R1 for CDA has no sensitivity codes, so there are none to carry. The guide is licensed: it stays under `~/Projects/reference`, and its sample document (old CCD templates) is not a fixture; the fixture `ds4p-privacy-segmented` is made up in C-CDA 2.1 form. Tested: that fixture and six helper cases in the mapping, every other baseline unchanged; `MappingTransformTest` (17 Bundles).

Revision 2026-11-24 (fe), built: [HIPAA.md](HIPAA.md) §11.1 P9, security labels, decided with the user. **Confidentiality labels on every resource, and in plain on the gold row.** The C-CDA mapping (`mapping`, us-core-6.1, `secondary/security.wstl`) puts the document's `confidentialityCode` (v3 ConfidentialityClassification) in `meta.security` on every resource; a section with its own code applies it to the resources made from it, the more restrictive winning, and the Bundle, the Composition and notes take the most restrictive in the document (the high-water mark). No label is invented where the code is missing, a nullFlavor or outside the binding; a section's code outside it, or more restrictive than the document's, is a warning. The records table gains `confidentiality` (field 33, optional, added to existing tables at startup): the transform stage (`MappingTransform`) gives the most restrictive v3 confidentiality code in its output's `meta.security` (`RecordTransform.Result.Made`), and the record stage keeps it on the row (`RecordBatchWriter.confidentiality`, `CommittedRecords.Row.confidentiality`), so a reader can filter rows before decrypting them. Only that code: a sensitivity code (HIV, SUD) would say what the record holds, and HL7's FHIR DS4P guide keeps such tags out of a Bundle's high-water labels. Not built: DS4P sensitivity, obligation and refrain markings (the CDA DS4P guide isn't public, so its templates weren't confirmed); the label isn't on the `record.transformed` message. Tested: the mapping's `security-labels` fixture and helper cases, every sample's baseline (each now labelled, the eICR with a nullFlavor code not); `MappingTransformTest`; `RecordStageProcessorTest`.

Revision 2026-11-24 (fd), built: [HIPAA.md](HIPAA.md) §11.1 P10, asked for by the user. **A secret written into a send URI is refused, as on an input URI** (§5.3.16). The check moved from `ReceiveSettings` to `UriSecrets` (connector-broker), which both use: an option whose name holds `password`, `secret`, `jaas`, `accesskey`, `sessiontoken`, `token` or `connectionstring`, in any case, must be a `{{...}}` placeholder (in `RAW(...)` or not) or a `#bean` reference. `QueueType.effectiveUri`, which every publisher's URI passes through, now refuses one, naming the setting (`sdh.stage.output.uri`, `sdh.stage.reprocess.uri`, `sdh.results.queue.uri`, `sdh.queue.uri`) and the option, never the value; `StageProperties` checks the output and dead-letter URIs with the other worker settings, and the reprocess URI with its queue, so the dead-letter queue, which no stage opens yet, is checked too. A written value on a send URI used to pass to Camel. Tested: `QueueTypeTest`, `StagePropertiesTest`; the SQS, Service Bus and Event Hubs publisher ITs now give their credentials as placeholders. No URI in `deploy/reference/`, the sandbox, the AWS PoC or the harness had a written secret.

Revision 2026-11-24 (fc), built: §18, backup and restore, with the four proposals of §18.11 taken (the user: "Yes, build it"). Each stage keeps its purges, erasures, rotations, re-keys and retention changes as one object each under `<namespace>/_control/<scope>/` once the change is made (`ControlLog`). Three operations, on the control API and the CLI, each refused while a lease of the stage is live: `restore-check` (reports, changes nothing), `restore-repair` (four eyes, a ticket) and `restore-release` (four eyes, a ticket). A repair walks every file each table's metadata needs and brings back those deleted from the store's versions (`TableRestore`, S3 only: Iceberg's GCS and Azure FileIOs can't); points the landing node's tables at their newest metadata of the same table and raises its leases' epochs to theirs, so the next holder's commits aren't fenced out; marks each table `sdh.restore.keep-orphans`, which maintenance's orphan cleanup honours until `restore-release`; asks the purges again and marks the erasure again from the control log; and tries each KEK. Built otherwise than proposed: **messages are left on the broker, not dropped** (§18.4); pauses are reported, not replayed; the store-damaged walk (`--deep`) and the versioning compliance check are not built (§18.9). Tested: `TableRestoreTest`, `RestoreCommandsTest`, `ControlLogTest`, the maintenance orphan hold; the harness's `restore` scenario at the Testcontainers level (a `pg_dump` mid-load as the point). Its runs found four things, each fixed: the KEK test read every manifest, and failed on one deleted since T (it now falls back to the KEKs the settings and control state name, and reports the tables' own unread); Iceberg's S3 `getLength` throws on a missing object where `exists` answers false (the walk counts a manifest it can't read as missing); a store may list a key written with two slashes under one (compaction of an unpartitioned table writes `…/<hash>//compact-…`), so the walk compares keys with their slashes made one and asks the store before calling a file missing; and the audit journal goes back to T with the database, so the scenario checks only the calls after the restore. The split and convert reconcilers' defaults (10-minute grace, 15-minute interval, 15-minute backlog quiet) set how long the catch-up takes: the harness shortens them, and the procedure says so. An erasure leaves the control log, by design (§18.6): the harness's store check leaves `_control/` out.

Revision 2026-11-24 (fb), proposed, then built as (fc): §18, backup and restore as a whole (HIPAA.md §11.1 P7), asked for by the user. The catalog and registries are one database, so its point-in-time restore is to the pipeline a crash of every pod at that time, which it recovers from exactly once; the object store is kept, not rolled back, and repaired from its versions; the landing tables are brought forward so nothing landed is lost; messages are dropped and rebuilt by the reconcilers; control changes after the point are kept in the store and replayed, so a purge stays purged; `restore-check` proves and repairs it. Four decisions open in §18.11.

Revision 2026-11-24 (fa), built: [STAGES.md](STAGES.md) §18, the split stage's registry work for many items at once, asked for by the user ("Yes, build it") after AWS runs K and L. **Part A:** a fresh, generation-1 item whose pieces all succeed starts with one `INSERT ... ON CONFLICT DO NOTHING RETURNING` instead of its reads and its `SPLITTING` write, leaves out the failure, now and correction reads (none can exist for an item this attempt made, as no path deletes a `split_item` row, which stays a rule of the design), sets its completion number with the `ARCHIVING` write and `announced_at` with `COMPLETED`; any other item, or one whose source can't be sized, takes the full path as before. **Part B:** `RegistryBatcher` gathers the checkpoint, landed, copy and lease statements of the items in flight into one statement of each kind, a group commit with no linger (a statement runs at once when none of its kind is running), one row of each item or lease, sorted by key, each row with its own fence through `RETURNING`; a failed statement fails every caller in it, each retrying as before. `sdh.split.registry-batch` (64; 1 turns it off). Measured locally, the registry's statements an item fell from 17 to 9, and to 6.3 at 64 at once; throughput unchanged locally, where statements rarely meet. On AWS (runs M, N, O, [PERFORMANCE.md](PERFORMANCE.md) §13.3) split kept up with landing, 59.4 documents a second end to end against 46.0, its pool waits gone even at 2 connections; split is no longer the pace.

Revision 2026-11-24 (ez), built: a pod starting while others work no longer waits on them to make its tables (found on AWS run K, [PERFORMANCE.md](PERFORMANCE.md) §13.3; the user: "Yes, fix it"). Every process runs its tables' statements at startup, each with `IF NOT EXISTS`. Postgres locks the table for some before it looks whether there is anything to do: `CREATE INDEX IF NOT EXISTS` takes a SHARE lock, which waits for every open write, and `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` and `ALTER COLUMN` take an ACCESS EXCLUSIVE lock, which waits for every open read too; each holds up every statement on the table after it while it waits. In run K, 14 split pods scaled up while the append queue was busy waited past their query timeout and exited ("Could not create the append queue's tables"), so split ran on 1.3 pods of 6 on average. `SchemaChanges.apply` now looks each index or column up in the catalogs, which locks no table, and runs the statement only if its change is missing; other statements (`CREATE TABLE IF NOT EXISTS`, which looks first; `CREATE SCHEMA`; a `DO` block that looks itself) run as before. The append queue, checkpoints, releases, audit tables, stage registry, fail and correction stores, reprocess runs, control, purge and resubmit tables use it. Two pods starting at once on a new table may both run a statement, which its `IF NOT EXISTS` settles with nothing yet using the table. `SchemaChangesTest` checks each form, left out under a writer's lock and made when missing; `QueuedCommitsTest.aStartingPodDoesNotWaitOnTheQueuesWriters` timed out before the change. Not changed: the stage registry's startup `UPDATE ... SET reported = true` and its other data moves, which take row locks only.

Revision 2026-11-24 (ey), built: the lease database's pool sized by a setting, and its waits timed (asked for by the user, to find why split is slower than transform: [PERFORMANCE.md](PERFORMANCE.md) §13.3). Each process's pool for its registry, leases, checkpoints, failure and correction stores held 2 connections, fixed in `LeaseDatabase`; a split pod has 64 items at once, each making about ten short transactions on it. `sdh.lease.jdbc.pool-size` (default 2, so nothing changes unless it is set; at least 1) now sets it, and the split, convert, transform and landing pools time each wait for a connection as their stage's `pool_wait` step (`sdh.stage.phase_duration`, through Hikari's metrics tracker), which the load test's report lists. The audit journal's and the shared commit's pools keep their own sizes. `apply.sh` sets the split pods' from `SDH_SPLIT_POOL_SIZE`; `SplitFanOutPerf` from `-Dperf.fanout.pool-size`. `LeasePoolIT` checks the size and the timing. Two of a split item's four reads of its own checkpoint are gone: `ItemCheckpoints.save` returns the row's `ended_at` (`RETURNING`), which `SplitResult` carries to completion, and completion, holding the stored checkpoint under the item's lease, gives `announce` its generation for the whole-item correction check; every other caller reads them as before. `TestPostgres` loads `pg_stat_statements` when `sdh.test.pg.statements` is true, and `SplitFanOutPerf` then lists each statement's calls an item.

Revision 2026-11-23 (ex), built: the native JOSE providers' bundled code attributed (asked for by the user). Neither the Amazon Corretto Crypto Provider jars nor Conscrypt's ship a license file, so `THIRD-PARTY.txt` gave them only as Apache-2.0, without the licenses of AWS-LC and BoringSSL, from which their native libraries are built (OpenSSL and SSLeay terms, which require their notices kept). `src/license/bundled-native.properties` now names each one's LICENSE, kept in `src/license/bundled-native/` at the version built in (AWS-LC 1.47.0, from the library's strings; BoringSSL `427ec40cc8edc545253289232e885708c409e5ea`, from Conscrypt's manifest), and the attribution step adds it to the component's entry (§14.2). A new version of either component fails the build until the entry is checked again. `ThirdPartyAttributionIT` checks both entries in each application.

Revision 2026-11-23 (ew), built: landing's startup recovery took 26 minutes on AWS ([PERFORMANCE.md](PERFORMANCE.md) §13.1, run 64; the user: "Yes, fix it"). **The last group's copies are found in one scan of the ledger, not one an item.**
- Recovery announces the last group again (§15.5a), each item with the earlier item it is an exact copy of. It looked that up for each item with `LandingLedger.earliestCopy`, a scan of the whole ledger table filtered on the digest, which no data file's statistics can narrow (digests are random): about 3 s each against 30,000 items, so 26 minutes for a group of 500, longer as the ledger grows, with the intake landing nothing meanwhile.
- `LandingLedger.itemsWithDigests` reads the IDs of every entry with any of the group's digests in one scan, and `IntakeService.sameAsAll` picks each item's earliest copy from them with `LandingLedger.earliest`, the rule `earliestCopy` applies, so every announcement names the same item as before. Landing one item at a time still uses `earliestCopy`, behind the in-memory `LedgerIndex`.

Tested by `LandingLedgerTest` (one scan answers as a scan a digest) and `IntakeServiceTest.theLastGroupAnnouncedAgainKeepsItsCopies` (a copy in the last group, announced again after a crash, still names its original). On AWS (PERFORMANCE.md §13.1, run 68), a holder killed between a group's commit and its messages: its standby announced the 500 again in 0.44 s against a ledger of 73,000, landing 77 s after taking the lease (1,621 s before, against 30,000).

Revision 2026-11-23 (ev), built: message sealing's cost, asked for by the user after [PERFORMANCE.md](PERFORMANCE.md) §13 found it 72% of split's CPU ("give the customer the option of using a native crypto provider … and where one doesn't exist, then what we have"; the other two choices left to me "as long as we don't compromise on HIPAA obligations"). **A stage chooses the JCA provider for its messages' elliptic-curve work, and seals many messages under one key agreement.**
- `sdh.crypto.jose.provider` (`CommonSettings.Jose`, `JoseCrypto`): `jdk` (the default, any platform), `accp` (Amazon Corretto Crypto Provider 2.5.0, AWS-LC, native: AWS, any Linux x86_64 or arm64) or `conscrypt` (Conscrypt 2.9.0, BoringSSL, native: Google Cloud, and Azure, which has no Java provider of its own). It does key generation, ECDH and ES256 (signing in `PodSigner` and with a local key, verifying in `MessageOpener`); AES key wrap and AES-GCM stay with the JDK. A native provider that can't load stops the stage at startup (`crypto.jose` logs what is in force). The natives are in every image's `/app/native` (`container.options`: `java.library.path`, ACCP's `useExternalLib`), as zstd's are, so `/tmp` stays noexec. Neither build is FIPS 140 validated (DEPLOYMENT.md "FIPS 140").
- `sdh.crypto.jose.agreement-messages` (10,000) and `agreement-lifetime` (60s): `SharedAgreementEncrypter` keeps one ephemeral key, and its ECDH secret with the recipient, for that many messages or that long, whichever ends first, in memory only. Every message is still a standard ECDH-ES+A256KW JWE, with its own random content key wrapped under the agreement's key, its own IV and tag, and the ephemeral key in its header; any reader of the algorithm opens it. `SharedAgreementDecrypter` (one per inbox key, in `MessageOpener`) agrees once per sender's ephemeral key, checking a new one is on the curve, keeps up to 4,096, and still unwraps and authenticates each message on its own. No contract change: readers of the older kind open the new and the reverse.
- Not done, as recommended: one sealed message for a batch. Each message keeps its own ES256 signature, so each record's announcement is proved on its own.
- **HIPAA:** encryption is unchanged in strength (P-256, AES-256 key wrap, AES-256-GCM); what changes is forward secrecy's unit, from a message to an agreement: a stolen ephemeral private key (which lives only in the sending pod's heap, as before) would open that agreement's messages, at most 10,000 or a minute's. The recipient's inbox key still opens everything, as before. Signatures, audit and the records' own encryption are unchanged.
- Measured on one core here: sealing 886 µs a message (JDK, an agreement each) → 231 (JDK, shared) → 50 (ACCP or Conscrypt, shared); opening 975 → 395 → 69. Tested: `SharedAgreementTest` (the library's decrypter opens shared messages and the reverse, a content key and IV each, an agreement ends after its messages and its lifetime, an off-curve key and a mixed message are refused, all three providers through `MessageSealer` and `MessageOpener`).

Tested by `TestIssuerTest`, `SandboxTargetTest`, and the sandbox's first run: all ten scenarios pass, with no product change needed. The control pods used 250–340 MiB of their 768. Not done: the AWS target (H3), the transform stage, the `hipaa` profile and per-stage Kafka rights in the sandbox.

Revision 2026-11-22 (er), built: [CONTROL-API-DESIGN.md](CONTROL-API-DESIGN.md) §15.10, step H1 of the control API, asked for by the user ("Build H1"). **The control API's scenarios run against a real pipeline on Testcontainers, and pass.**
- New module `control-harness`: a client of the contract that checks every answer against the stage's own OpenAPI, a test token issuer, test operators with sealing keys, an unsealer, synthetic C-CDA samples, and nine scenarios (support, access, load, failures, break-glass, pause and drain, keys, outages, retention and erasure).
- After each scenario the harness checks that every authenticated call is in the stage's audit journal with its principal, refusals as denied, and that `audit-verify` finds nothing changed.
- The Testcontainers target starts TLS Postgres, SASL_SSL Kafka, SeaweedFS's S3, Vault and a collector, then the landing, split and convert stages from their jars, each as a worker and in control mode; faults pause a container. `scripts/harness.sh testcontainers [scenario,…]` runs it on the sdh-it VM.
- It found three faults, fixed: the landing node's control mode didn't start (its journal wanted a records KEK; it now loads a landing node's keys and wraps break-glass results with the `landed_items` KEK); a drain of the split stage never ended (it counted the stage's duties lease as a claim); a `401` had no request ID (now in the header and its audit event).

Tested by `ContractTest`, `UnsealerTest`, `IdentityTest`, `SamplesTest`, `AuditTargetTest`, `JdbcLeaseStoreTest` and `ControlServerTest`, and the harness's own first run: all nine scenarios pass. Not done: the sandbox and AWS targets (H2, H3), the transform stage (added by healthcare-data-transformer), per-stage database and Kafka grants in the harness, the `hipaa` profile in it.

Revision 2026-11-21 (eq), built: [CONTROL-API-DESIGN.md](CONTROL-API-DESIGN.md) §15.9, step C9 of the control API, asked for by the user ("Build C9"). **Every stage answers support's questions without PHI, through the API or the CLI.**
- `health`, `settings`, `compliance` and `support-bundle` are common commands on every stage (`SupportCommands`), `pipeline.view`, at `GET /health`, `/settings`, `/compliance` and `/support-bundle`.
- `settings` shows the settings in force with each secret `<redacted>` (`SettingsView`, connector-runtime): by name, by a PEM private key in the value, and in URIs (user information, secret parameters).
- `health` checks the database, the store and KMS (stages holding keys), each broker and the collector at once, 10 seconds each, a failure named by its class.
- `support-bundle` is one JSON document: build, health, settings, compliance outcome, control state, `status` and the last 50 operations without parameters or reasons.

Tested by `SettingsViewTest`, `StageAdminTest` and `ControlServerTest`; customer steps in HIPAA-OPERATIONS §9. Not done: a zip (JSON is what a DLP check reads), metrics (sent over OTLP), each worker's own view (the bundle is the control pod's).

Revision 2026-11-21 (ep), built: [CONTROL-API-DESIGN.md](CONTROL-API-DESIGN.md) §15.8, step C8 of the control API, asked for by the user ("Build C8"). **A stage's retention can be set, an item purged and a stage erased, through the API.**
- `retention-set --days | --forever` records the scope's retention in `sdh_control_state`, within the new `sdh.maintenance.retention-bounds` and the stage's floor. Maintenance reads it at each run (`RetentionPolicy`); one it can't read keeps every row that run.
- `purge --item-id --ticket` needs a second person's approval. The duties pod's maintenance carries it out (`PurgePass`, `ItemPurge`): per table, the files whose `item_id` bounds may hold the item copied without its rows, up to 4 GiB a run, replaced in one rewrite and expired; then its corrections deleted. Done only once no table holds a row of it. The request is kept in `sdh_control_purges`. The ledger is never purged.
- `erase --ticket` needs a second person's approval and a paused, settled stage. It marks the scope erased (its pods refuse to start), drops its tables with their files and prefixes, deletes its rows with wrapped keys, and answers a certificate signed with the stage's key naming the KEKs to destroy and the journal's heads.

Tested by `DataLifecycleTest` and `MaintenanceSchedulerTest`; customer steps in HIPAA-OPERATIONS §8. Not done: pipeline-wide approval; retention of the failure tables; the registry's rows on erase; the journal exported by the erase itself.

Revision 2026-11-21 (eo), built: [CONTROL-API-DESIGN.md](CONTROL-API-DESIGN.md) §15.7, step C7 of the control API, asked for by the user ("Build C7"). **A stage's KEK can be rotated, and what it stores re-keyed, through the API or the CLI.**
- `rotate --kek` records the KEK for a scope's new data in `sdh_control_state`, after checking the stage can wrap and unwrap with it. Each pod reads it every 5 s (`KekWatch`), probes it, and wraps each batch it starts after with it; one it can't use is refused and audited, and the old KEK kept.
- `rekey --from --to` needs a second person's approval. The duties pod's maintenance carries it out (`RekeyPass`, `Rekey`): per table, up to 4 GiB of files a run, each file's rows' data keys re-wrapped and the file replaced in one rewrite, the old files expired; then the database rows with wrapped keys (`WrappedRows`) and the ID keys. It is done only once nothing is left under the old KEK.
- `keys` shows the KEK in use and the rows under each KEK, table by table. A local provider unwraps the KEKs listed in the new `sdh.crypto.keys.other-keks`.

Tested by `RekeyTest` and `KeyRotationTest`; customer steps in HIPAA-OPERATIONS §6.1. Not done: pipeline-wide approval; a sample-decrypt check; the control API's held results (an hour at most); a rotation end to end on a running stage.

Revision 2026-11-21 (en), built: [CONTROL-API-DESIGN.md](CONTROL-API-DESIGN.md) §15.6, step C6 of the control API, asked for by the user ("Build C6"). **A stage can be paused, resumed and drained, through the API or the CLI.**
- `pause` (with a reason), `resume` and `control-state` are on every stage. The pause is a row of `sdh_control_state`, beside the audit journal, under the scope the stage's audit chains are of. It outlasts every pod.
- Each pod reads it as it starts, before taking work, and every 5 s after (`PauseWatch`). A pause suspends the input route, stops reprocess queueing and corrections, and on the landing node stops listing, queue batches, pushes (`503`) and resubmissions. Work taken finishes, and claims and leases are still renewed.
- `drain` (split, convert, transform) pauses, then is done once the pause has settled for 15 s and no pod holds a live claim. Through the API it is followed as an operation; the CLI waits up to `--wait`.

Tested by `ControlApprovalTest`, `ControlResultsTest`, `ControlStoreTest`, `ComplianceRulesTest`, `StageAdminTest` and `AdminCommandsTest`; customer steps in HIPAA-OPERATIONS §3.3 and §5. Not done: a break-glass result fetched end to end on a stage with keys; pipeline-wide approvals (C7, C8); the control Deployments.

Revision 2026-11-21 (el), built: [CONTROL-API-DESIGN.md](CONTROL-API-DESIGN.md) §15.4, step C4 of the control API, asked for by the user ("Let's tackle C4"). **PHI results are served over the control API, sealed to a key registered in advance for the caller by someone else.** `sdh_operator_keys` in the pipeline's database holds the principals' sealing keys (EC P-256 or P-384, or RSA of at least 3072 bits, expiring within a year); `/operator-keys` lists, registers and revokes them with `keys.admin`, and nobody registers a key for themselves. `export`, the patient lookup and `restore` are served as sealed routes: the request names `sealTo`, one of the caller's own keys, unexpired and not revoked, or it is `403 sealing-key-not-yours`; the answer is JSON lines, a header, a line per sealed part and a trailer with the parts' count and SHA-256, so a cut-off stream is known by its missing trailer. `restore` streams 1 MiB parts to the caller (`AdminArgs.withOutputToCaller`). A command's usage refusal at run time is now `400`, and a request is audited before its answer is sent. Tested by `ControlSealedTest` and `AdminCommandsTest`. Not done: four eyes and plaintext break-glass (C5), the control Deployments.

Revision 2026-11-14 (dj), built: from measuring split's steps on AWS ([PERFORMANCE.md](PERFORMANCE.md) §10). **An item of one chunk is read with its summary row, in one open of its file.** Timed step by step, split spent 1.6 s of an item's 4.7 s before the first record: a second open of the landed data file (footer, offset index, pages: several S3 GETs) for the chunk, after the first for the summary row. `LandedItemSource.summary` now reads, by position, the row before the summary row as well; when it is the item's last chunk (`Summary.lastChunk`) the source decrypts it from there, so an item of one chunk (8 MB, nearly every document) reads its file once. An item of more chunks reads the others as before. **Also:** a split pod keeps the landing data keys it has unwrapped (`UnwrapCache`, 64, by KEK and wrapped key; callers get copies; one dropped is wiped), since a landing group's items share one key; the split timers name each step (`lookup_table`, `lookup_row`, `refs`, `resume`, `start`, `first_record`, `records`, `write`, `publish_wait`, `prepare`, `append`, `commit_queue`, `commit_group`, `save`, `send_wait`, `archive`); and each pod reports what it gets of the machine (`ProcessMetrics`: `sdh.process.cpu_time` from its cgroup's `cpu.stat`, `sdh.process.cpu_wait` from `cpu.pressure`, `sdh.process.gc_time` from the JVM), which `measure.sh` shows by service and quarter of the run. Tested: `LandedItemSourceTest.readsAOneChunkItemWithItsSummary` (with the file deleted after the summary read, the item still reads), `UnwrapCacheTest`, `ItemProcessorTest.timesEachStepOfSplittingAnItem`, `ProcessMetricsTest`.

Revision 2026-11-03 (au): built retention and maintenance of the landing tables (§5.3.13). The landing node runs the same maintenance as the splitter on `landed_items` and `landing_ledger`, between items under the intake's writer lock. Retention of `landed_items` (`sdh.maintenance.retention.landed-items`, off by default, at least 7 days) purges whole days but never part of an item: the cutoff moves back to the start of any item that spans it. The ledger is never purged. `MaintenanceScheduler` moved from `file-connector` to `connector-runtime`, with the compaction and orphan settings (§8.4). Not built: removing the chunks of an item that was given up; retention removes them with their day.

Revision 2026-11-03 (at): built step 3b of landing: the landing node ships like the splitter, as a distribution kit and tarball (`landing-connector-<v>`), a customer image (`sdh/landing-connector`) and a service image (`sdh/landing-connector-service`), each with its SBOM, signature and scan (§14.1, §14.3–§14.5). The shared Docker files moved to the top-level `docker/`; `build-image.sh` takes the application; `sign-release.sh` signs both tarballs and all four images into `target/release/`. The splitter's images and kit lose the inbound directory, and `restore` in a container goes to `/tmp`, read out through `kubectl debug`. The splitter's Kafka consumer keeps automatic commits, one message per poll (§5.3.12). `ContainerImageItBase`, the Kubernetes run and the demo now run both stages: landing as an active node and a standby, with failover of each stage (§15).

Revision 2026-11-03 (as): built step 3a of landing (§5.3.10, §5.3.12): the splitter now reads only from landing. It takes `item.landed` messages into a durable inbox table, acknowledges each once it is committed, and splits the inbox's items in order, reading each from `landed_items` by chunk. Directory pickup, fingerprints, `InProgressLocator`, archiving to `source_files` and `failed_files`, the local fallback and the `completed/` and `failed/` records are gone from the splitter (§5, §8.2, §11). `restore` reads the landed item. The splitter has its own key pair for `item.landed`, and trusts the landing node's signing key (§7.4). New error code `MESSAGE_REJECTED`. The `-Pit` suite, the Kubernetes run, the images and the demo are rewritten for two stages in step 3b.

Revision 2026-11-03 (ar): built step 2 of landing (§5.3.10): `landing-connector`, a Spring Boot application with a local directory intake. It lists the directory with Camel's `file` component, lands each item once it has settled (or its `.done` marker is there), writes the ledger entry, sends `item.landed`, and on a read-write source deletes, moves or renames the item. It recovers from a crash at any step, and can run as a standby. What the two applications share moved from `file-connector` into a new library, `connector-runtime` (§3): the common settings, key loading, publishers, telemetry export, the directory claim, the lease database and the exit hook. New error codes `INTAKE_NOT_WRITABLE` and `INTAKE_UNREACHABLE`. Retention and maintenance of the landing tables, and an image for the node, are still to do.

Revision 2026-11-03 (aq): built step 1 of landing (§5.3.10), in `connector-core` `landing/`. `ItemLander` stores an item as a stream in encrypted chunks, resumably, with a summary row and the same keyed digest as archived files; `LandedItems` reads it back and checks it. `LandingLedger` and `LedgerIndex` record what has been landed, without PHI, and repair the last entry after a crash. `LandingCheckpoint` holds progress. `item.landed` is contract 2.2 (§10.1), and the item ID becomes the splitter's file ID (§5.3.6). `LeaseKeeper.acquireAsStandby` waits for the lease for as long as it takes (§5.3.5). Nothing runs these yet; the landing node is step 2.

Revision 2026-11-03 (ap): documentation only. Ingestion becomes two stages (§5.3, not built), replacing the source-endpoint plan of revision an. A landing node per intake, with a standby, takes data from directories, SFTP, SMB, HTTP push, the seven queues, buckets and Iceberg tables through a fixed list of Camel components, and stores it as received in its own namespace, `sdh_landing`. It then signals the splitter with an `item.landed` message. Read-only sources are tracked with a ledger, so nothing is landed twice. The landed copy replaces `source_files`, and the splitter reads only from landing. How producers find the source of a problem in their data is still open (§5.3.8).

Revision 2026-11-02 (ao): problems can be found by line and column, for remediation.
- **C-CDA JSON is `ccda/2` (§6.4):** every element written as an object starts with `"#line"` and `"#col"`, where its start tag begins in the record. A mapping reports its issues there (the Whistle runtime's `check::at`), so an operator can go straight to the element, or to its nearest present parent when it is missing. The JSON is about 39% larger; the C-CDA memory factor goes from 5 to 6.
- **The converter always uses Woodstox (§6.4),** chosen by name, so the connector and the command-line tools (`ccda-quickrun`) read a document the same way and report the same positions. Malformed XML is now reported at a byte position; it was a character count.
- **Records carry an origin (§6.1, §8.2, §10.1):** where their text starts in the record and in the file, as lines and columns, so a position in a record becomes one in the file (`RecordOrigin.toFile`, in `connector-contract`). A failed record also gives where in the file conversion failed.
- **Contract 2.1 (§10.1):** `record.stored` and `record.failed` gain `origin`, and `record.failed` gains `errorLine` and `errorColumn`. Six optional `records` columns, added to existing tables at startup (§8.2).

Revision 2026-11-01 (an): documentation only. A plan for source endpoints chosen by configuration (§5.3, not built): local, S3-compatible, SFTP and Iceberg/Parquet sources as plugins behind a `SourceEndpoint` SPI, with splitting and conversion unaware of where files come from. One pipeline per pod, defined in a configuration file shipped with the pod; operator-defined pipelines are deferred to pipeline monitoring and management (§17).

Revision 2026-11-01 (am): documentation only. The performance test was run against the C-CDA tree of revision al (§13.1): throughput is unchanged, allocation is 8% lower and GC pauses about 40% shorter. A comparison is only fair from the same filesystem; the project folder's encrypted home directory made the same code look 10% slower.

Revision 2026-10-31 (al): C-CDA documents of structured entries need about 60% less memory to convert.
- **C-CDA tree (§6.4):** each element is held in plain arrays instead of lists and maps, and with nothing at all for what it doesn't have. Grouping children by name moved to when the JSON is written. The text run being read is kept once by the reader, not in every element. Whitespace runs, and attribute values of up to 64 characters, are kept once per distinct value and shared (at most 1,024 and 16,384 per document, so a hostile document can't grow the tables without end). A 64 MB document of structured entries needs 231 MiB instead of 566; the memory factor goes from 10 to 5, which still covers a document whose values don't repeat at all (5.0 times its size). Conversion is about 5% faster. The JSON is byte-for-byte the same (680 documents: the test, mapping and Google Synthea samples, 650 mutated ones among them, and the 16 and 64 MB documents).

Revision 2026-10-31 (ak): the conversion budget reserves enough for C-CDA documents of structured entries.
- **C-CDA memory factor (§6.4):** 3.5 → 10. The 3.5 was measured on a document that was mostly a base64 PDF. A 64 MB document of structured entries needs 566 MiB, 8.8 times its size (9.6 at 16 MB), so the budget reserved 224 MiB for it and let other conversions use the rest. Several large structured records at once could then run the heap out of memory, which the budget is there to prevent.

Revision 2026-10-31 (aj): the other converters need far less memory, conversions share a memory budget, and two gaps that a hostile or broken file could use are closed.
- **Converter memory (§6.4):** X12, EDIFACT and CSV no longer decode a record into a string or build a tree; they write the JSON from the record's bytes. Large records are written twice, counting first, so the JSON is held once at exactly its size. For a 64 MB record: EDIFACT about 2 GiB → 256 MiB, X12 512 → 224 MiB, CSV 384 → 160 MiB, C-CDA 224 → 208 MiB. Before, an EDIFACT record of about 30 MB ran a 1 GiB heap out of memory. The JSON is byte-for-byte unchanged (1,257 test inputs, 400 mutated ones per format among them).
- **Conversion budget (§6.4):** conversions running at once share `split.convert-memory`, 40% of the heap by default. Each converter states its peak as a multiple of the record's size, and a record that doesn't fit waits.
- **Converter bugs (§6.4):** an unexpected exception from a converter fails that record with `CONVERT_FAILED`. Before, it failed the whole file as `STORAGE_FAILED`.
- **XML nesting (§6.3):** a boundary element may be nested at most 128 elements deep, and its ancestors' start tags may be at most 1 MiB (the most a resume re-reads). Before, there was no limit: 200,000 nested wrappers in a 600 KB file gave a 1.36 MB checkpoint, rewritten on every commit.
- **Error positions:** CSV and X12 now report exact byte offsets; they were character offsets, which differ after non-ASCII text. An X12 separator that isn't ASCII is now `CONVERT_X12_MALFORMED` at the ISA.

Revision 2026-10-31 (ai): a file that keeps stopping the connector no longer stops it forever, and C-CDA conversion needs less than half the memory.
- **Restarts without progress (§9.2):** the checkpoint counts how often splitting resumed without a batch committing since (`restarts`, §9.1). At 2, the uncommitted batch is stored unconverted (`CONVERT_SKIPPED`), in case a conversion is what stops the connector; at 3, the file fails with `RESUME_NO_PROGRESS` (§11). Before, a record that ran the connector out of memory was retried on every restart, and nothing else was ever processed. `sdh-admin status` shows the count.
- **C-CDA memory (§6.4):** the parser no longer joins text into one string (it took about five times the text's size), the JSON is written straight to UTF-8 bytes, and the tree is released before the output is trimmed. A 64 MB document needed 512 MiB of heap with Woodstox and 640 MiB with the JDK's parser; it now needs 224 MiB with either. The JSON is byte-for-byte the same.

Revision 2026-10-30 (ah): documentation only. The US Core 6.1 C-CDA mapping (the `mapping` repository) now reads `ccda/1` as stored, so no reshaping step sits between the connector and the mapping (§6.4). Its sample documents are the connector's conversions of the C-CDA test documents.

Revision 2026-10-30 (ag): a demonstration of the connector (§15.3).
- **Running it:** `-Pdemo`, or two NetBeans actions, in-process or against Postgres, SeaweedFS and Kafka in the minikube VM. Since revision (bk), the landing node and the splitter run as two processes.
- **What it shows:** C-CDA files delivered one at a time, with the connector's log, audit events, and OpenTelemetry traces and metrics on the console, through the production PHI filters. The files fail in three ways (unsupported encoding, a file cut off part-way, a document that can't be converted), and the converted documents are read back as a consumer would.
- **Bug found and fixed:** a C-CDA document with an undeclared entity such as `&nbsp;` failed its whole file with `STORAGE_FAILED`, instead of being stored unconverted. Woodstox reports that error as an unchecked exception, which the converter didn't catch (§6.4).

Revision 2026-10-30 (af): the container heap is half the memory limit instead of 75% (`MaxRAMPercentage=50`, §14.1). In the README's 2 GiB container, the heap is now 1 GiB instead of 1.5 GiB.
- **Why:** at a 1.5 GiB heap, process memory reached 2.0 GiB in the performance test alone, before Spring, Camel and an operator command's JVM, so a large file could get the pod killed (§13.1).
- **Cost:** under 10% throughput.
- **Perf test:** its default heap follows, at 1 GiB.
- **Tested:** both image tests pass. The Kubernetes run (§15.2) now checks the heap the JVM picks inside the pod from the README's 2Gi limit (1024 MiB), and all its checks pass, including an operator restore beside the running connector.

Revision 2026-10-30 (ae): performance tests for throughput and memory use as a Maven profile (§13.1).
- **Running them:** `-Pperf`, never in a normal build or with `-Pit`. Three NetBeans actions: the full run, a quick check, and a 512 MiB heap. C-CDA and X12 by default.
- **New memory measures:** heap still in use after each collection, direct buffers, process RSS and allocation.
- **Results:** printed at the end, and in a per-run report plus a `history.csv` that collects every run.
- **Finding:** the README's Kubernetes sizing (2 GiB container, 1.5 GiB heap) leaves too little room. This test's JVM alone reaches 2.0 GiB, before Spring, Camel and `sdh-admin`. A 1 GiB heap costs under 10%; changed in revision af.

Revision 2026-10-29 (ad): the remaining performance runs (§13.1).
- **Runs:** P-256 on the current dependencies (no change), RSA and S3 with JSON conversion, and a heap-sizing trial from 1536 down to 384 MiB.
- **Two fixes found by the heap trial:**
  - The Parquet writers buffered up to 100 rows before checking the row-group size, and archive rows are 8 MiB. That meant about 800 MiB in memory, which caused out-of-memory errors at 768 MiB and full collections even at 1.5 GiB. They now check after every row. Every heap down to 384 MiB completes, and 512 MiB costs about 8–14%.
  - The cleanup after a failed Parquet write replaced the real error (the out-of-memory) with "Cannot return unfinished footer". It no longer throws.
- **Perf test:** reports GC pause time and full collections, and takes `-Dperf.heap`.

Revision 2026-10-29 (ac): two upgrade guards.
- **Iceberg:** `IcebergUpgradeGuardTest` fails when Iceberg or Parquet changes version, and prints the review the fencing and other Iceberg-dependent code need (§9.3). It also checks that transactions are still `BaseTransaction`s on both catalog types.
- **Azure HTTP client:** the Azure SDK now uses the JDK HTTP client instead of its Netty one, which was built for Netty 4.1 while the app runs 4.2 (§8.1). This removes the version-mismatch warning, reactor-netty, and the BoringSSL and QUIC native libraries. The enforcer bans the Netty client, and `AzureHttpClientTest` checks which client the SDK picks.
- **Tested:** all tests pass, including ADLS on a real account, Service Bus, Event Hubs and Key Vault, and a sign through the real Key Vault.

Revision 2026-10-29 (ab): fixed what the first vulnerability scan found (§14.5). Security overrides in the parent POM: Jackson 2.22.3, `amqp-client` 5.37.0, Guava 33.7.2, `lz4-java` 1.11.4 and `snappy-java` 1.1.10.12. The two bundled copies that can't be upgraded (Jackson inside `parquet-jackson`, Guava inside `hadoop-shaded-guava`) are accepted with reasons in `vuln-accepted.yaml`: our code reaches neither. The scan now passes, and a full release run signs and verifies. All unit tests and integration tests pass.

Revision 2026-10-29 (aa): vulnerability scanning and base image updates (§14.5). The three base images are pinned by digest in one file, `docker/base-images.env`, which the build script and both image tests read; the service image's Temurin bases were unpinned before. `scripts/base-images.sh` checks or updates the pins, Renovate opens a pull request when a pinned tag gets a new build, and `sign-release.sh` refuses to sign with a stale base. `scripts/vuln-scan.sh` scans the three SBOMs with grype, and `sign-release.sh` signs nothing unless it passes: no High or Critical vulnerability with a fix available, other than ones accepted with a reason. The first scan fails: 12 fixable High vulnerabilities in Java dependencies, two of them in copies bundled inside other jars. Fixing them is not done yet. The distroless pin was already behind; it now follows `nonroot`, and the image tests pass on the new bases.

Revision 2026-10-29 (z): SBOMs and signing (§14.4, `scripts/sign-release.sh`). A CycloneDX SBOM of the application jar is built at `package` and ships in the kit as `legal/sbom.cdx.json`. Each image gets its own SBOM, made by syft and attached as a signed attestation. The tarball gets a detached signature (verifiable with openssl alone), and both images are signed by digest. The release key is in Azure Key Vault. Tested end to end with a throwaway key and with the Key Vault key, both into a throwaway registry. The run also fixed `.dockerignore`, which had broken `build-image.sh service` since revision (u).

Revision 2026-10-29 (y): license election for dual-licensed components (§14.2): permissive licenses (MIT, Apache-2.0, BSD, ISC, Creative Commons) are elected over any GPL or similar license. `THIRD-PARTY.txt` names the elected license for each of the ten components offered under a choice, and the image tests fail if one is missing or a GNU license is elected. Five components have no permissive option and are distributed under EPL-2.0 or CDDL-1.1.

Revision 2026-10-29 (x): ran ADLS Gen2 orphan cleanup on a real Azure storage account (`AdlsAzureIT`, opt-in, §15.1). `ADLSFileIO.listPrefix` returns paths relative to the container, so every file of the `records` table looked orphaned; the size-based safety stop refused the run, but a table of 20 files or fewer wasn't protected by it. Listed paths are now resolved against the table location, and any listed path outside the table location refuses the whole run (§8.4). Everything, orphan cleanup included, now passes on real ADLS.

Revision 2026-10-29 (w): ran the customer image on Kubernetes (§15.2, `scripts/k8s-minikube.sh`), deployed from the README's manifest in a namespace that enforces the restricted Pod Security Standard. Everything passes. The run found and fixed:
- the README's Deployment, which passed only the lease password; all secrets now come through `envFrom`;
- operator commands, which now take `--operator` because `kubectl exec` can't set `SDH_OPERATOR` (§11.4);
- the README's `kubectl debug` command, refused in restricted namespaces; it now uses `--profile=restricted`;
- `kubectl cp` advice, which doesn't work without `tar` in the image;
- `application.yml.example`, which wasn't valid YAML.
The run also showed that after a crash the restarted connector exited with `LEASE_HELD` until the old lease lapsed, and Kubernetes' growing restart delays made takeover take 54–94 s, with the pod in `CrashLoopBackOff`. Startup now waits for a held lease, up to TTL + safety margin (70 s by default), before refusing (§9.3). Takeover after a crash is now 57 s with no restarts; a second live instance is refused after the wait instead of at once.

Revision 2026-10-29 (v): recorded two support positions (§7.4, §8.1, §15.1, §16, §17). MinIO is not supported unless a customer pays for its support, development and testing. GCP Cloud KMS stays untested against the real service until customer demand requires it.

Revision 2026-10-29 (u): three builds (§14.1, §14.3):
- the **service image**, for our own hosted service only, is the existing Ubuntu/Temurin image;
- the **customer image** is built on a distroless Java 25 base: 25 Debian packages, no shell or package tools, so far less GPL code is redistributed;
- the **distribution tarball** has no Java runtime, so customers can receive nothing from us under the GPL and build their own image.

The JVM options are split into shared files (`src/dist/`). Operator commands work without a shell (`java @/app/admin.args`). `ContainerImageIT` became `ServiceImageIT` and `CustomerImageIT`.

Revision 2026-10-29 (t): license attribution for customer distribution (§14.2). Every jar carries our `LICENSE` and `NOTICE` (proprietary, Smile Digital Health Inc., with the HL7 attribution). The application jar, and so the image and any future distribution archive, also carries `THIRD-PARTY.txt` and the license texts for everything it bundles, generated with `license-maven-plugin` and a `gmavenplus` step adapted from `healthcare-data-harmonization`. The image adds `/app/legal/` and an OS package inventory. Legal review items before the first customer release are listed in §14.2.

Revision 2026-10-29 (s): Google Cloud Storage and Azure Data Lake Storage Gen2 now work: §8.1 listed them, but their Iceberg modules weren't in the build. Added `iceberg-gcp` and `iceberg-azure` with client versions that match the KMS and Camel libraries (§2), and `GcsIT` and `AdlsIT` (§15.1). Orphan cleanup on ADLS remains unverified, because Azurite can't list Data Lake paths (§8.1). Also fixed §8.1, which named a `sdh.storage.io` setting that doesn't exist; storage is chosen with the catalog's `io-impl`.

Revision 2026-10-29 (r): built the directory claim (§9.5): a hidden `.sdh-owner` file ties the inbound directory to one connector, checked at startup and before every file, which closes the gap left by the lease when two connectors use different lease names.

Revision 2026-10-29 (q): documented why only one instance may watch an inbound directory, how the lease prevents it, and the gap when two connectors use different lease names on the same directory (§9.5).

Revision 2026-10-29 (p): measured throughput with JSON conversion (§13.1): 4–15% slower, most for C-CDA. The throughput test runs as a plain Maven profile (`-Pperf`) and as NetBeans custom actions (`nbactions.xml`).

---

## 1. Purpose

Ingest health information files (C-CDA, X12, FHIR, CSV, and proprietary formats) dropped into a directory, split each file into self-contained records at a run-time-defined boundary, store every record encrypted in Apache Iceberg tables (Parquet data files), and announce each stored record on a run-time-selected message queue with an encrypted, signed message.

The service must:

- Resume after any crash or restart from the exact record where it stopped, including part-way through a file of up to ~1 TB.
- Process every file already in the directory, then keep picking up new ones.
- Never expose PHI in file paths, object names, IDs, queue metadata, logs or telemetry.
- Run as exactly one instance.

`file-connector` is the first of several connectors. Everything that isn't specific to files lives in `connector-core` so later connectors reuse it.

## 2. Technology baseline

All versions were checked against Maven Central on 2026-10-28.

| Component | Version | Notes |
|---|---|---|
| Java | 25 (LTS) | Virtual threads for I/O-bound publishing and KMS calls. HKDF uses the Java 25 `javax.crypto.KDF` API |
| Spring Boot | 4.1.2 | Spring Framework 7.0.x. 4.1 OSS support runs to mid-2027. Only `file-connector` imports the Boot BOM |
| Apache Camel | 4.22.2 (LTS) | Camel pins Spring Boot 4.1.1; the spike confirmed 4.1.2 works (§16) |
| Apache Iceberg | 1.12.0 | No LTS concept; latest stable |
| Apache Parquet | 1.17.1 | The version Iceberg 1.12.0 is built against; pinned to match, not upgraded separately |
| Hadoop (classes only) | 3.4.3 | Six jars, transitive dependencies excluded: `hadoop-common`, `hadoop-mapreduce-client-core`, `hadoop-shaded-guava`, `woodstox-core`, `stax2-api`, `commons-collections4` (§16) |
| Jackson 2 | 2.22.3 | Used by Iceberg and the cloud clients (Spring uses Jackson 3). A security override in the parent POM (§14.5), imported again in `file-connector` ahead of Spring Boot, because Boot 4.1.2 would downgrade it to 2.21.x |
| Nimbus JOSE+JWT | 10.10 | JWS/JWE message encryption and signing |
| PostgreSQL | any supported | Lease store (§9.3). Can be the JDBC catalog's database. Driver 42.7.14, HikariCP (Boot-managed, pool of 2) |
| AWS SDK v2 | 2.50.2 | `s3`, `apache-client` and `kms` for Iceberg's `S3FileIO` (`iceberg-aws`). `kms` is needed even without SSE-KMS: `AwsProperties` loads KMS model classes on startup. Same line as Camel's SQS client, imported as a BOM in the parent POM |
| KMS clients | `google-cloud-kms` 2.98.0, `azure-security-keyvault-keys` 4.10.6, `azure-identity` 1.18.1 | `connector-kms` (§7.4). Chosen to match the versions Camel already brings (gax 2.83, gRPC 1.8x, azure-core 1.57), so nothing shared is upgraded underneath Camel. Vault Transit uses the JDK HTTP client |
| Object storage clients | `iceberg-gcp` + `google-cloud-storage` 2.71.0; `iceberg-azure` + `azure-storage-file-datalake` 12.25.0 + `azure-identity` | For `GCSFileIO` and `ADLSFileIO` (§8.1); Iceberg leaves these clients to the application. Azure's HTTP client is the JDK one (`azure-core-http-jdk-httpclient` 1.1.3, built on `azure-core` 1.57.1; §8.1). Chosen on the same cores as the KMS clients: `google-cloud-storage` 2.71.0 shares `google-cloud-jar-parent` 1.89.0 with KMS 2.98.0 (gax 2.83), and datalake 12.25.0 is built on the `azure-storage-blob` 12.32.0 that Camel's Event Hubs component already brings. `azure-core` is pinned at 1.57.1, because datalake alone would pull it back to 1.57.0 |
| Testcontainers | 2.0.5 | `-Pit` only, run by Failsafe 3.6.1 (§15) |
| OpenTelemetry | 1.62.0 (Boot-managed) | `connector-core` uses the API only; `file-connector` gets the SDK from `spring-boot-starter-opentelemetry` and exports over OTLP/HTTP with its own filtered exporters (§12) |
| Maven | 3.9.16 via Maven Wrapper | The local install is 3.8.7 |
| Spark | **Not used** | Considered and not chosen: [ALTERNATIVES-CONSIDERED.md](ALTERNATIVES-CONSIDERED.md) §1 |

Where a component has no LTS line (Iceberg, Parquet, Nimbus), we use the latest stable release, with versions managed in the parent POM.

## 3. Project layout

```
healthcare-source-connectors/            groupId com.sdh.healthcare
├── pom.xml                              parent: dependency/plugin management, Java 25, enforcer
├── .gitignore                           excludes build output, IDE files, *.pem, *.key, *.p12, .env
├── mvnw, .mvn/wrapper/                  Maven 3.9.16
├── .mvn/jvm.config                      lets Maven's JVM use sun.misc.Unsafe without Java 25's warning (the local Maven 3.8.7 calls it)
├── scripts/                             it-minikube.sh (Docker suite), k8s-minikube.sh (Kubernetes run, §15.2), sign-release.sh (SBOMs and signing, §14.4), vuln-scan.sh and base-images.sh (§14.5), build-image.sh (service or customer image), perf.sh (performance, §13.1), minikube-env.sh (shared),
│                                        cda-model/ (generates the C-CDA converter's schema model, §6.4)
├── docs/DESIGN.md                       this document
├── LICENSE, NOTICE                      our proprietary notice and attributions (HL7), copied into every jar (§14.2)
├── src/license/                         third-party attribution: THIRD-PARTY.txt template, license corrections,
│                                        copyright lines for components that ship none (§14.2)
├── connector-build-kit/                 a zip of src/license/, docker/ and the image scripts, for a project with this pom as
│                                        its parent (§14.2; STAGES.md §17.10.10)
├── nbactions.xml                        NetBeans custom actions (throughput test, §13.1)
├── connector-contract/                  library jar: the wire contract shared by writers and readers
│   └── com.sdh.healthcare.connector.contract
│       ├── message/      message records, payload codec, contract version
│       ├── jose/         MessageSealer (sign + encrypt), MessageOpener (decrypt + verify)
│       ├── crypto/       KeyProvider SPI, record key derivation, chunk encryption
│       └── table/        records table schema, partition spec, sort order
├── connector-queue-reader/              library jar for consumers (§10.2); depends on contract only
├── connector-kms/                       library jar: KMS KeyProviders (§7.4); used by the applications, optional for readers
│   └── com.sdh.healthcare.connector.reader
├── connector-core/                      library jar (no main class)
│   └── com.sdh.healthcare.connector.core
│       ├── split/        RecordSplitter SPI + built-in splitters
│       ├── convert/      RecordConverter SPI + JSON converters (csv, ccda, x12, edifact), CDA schema model
│       ├── crypto/       KMS/local KeyProvider implementations, ID HMAC
│       ├── storage/      Iceberg catalog/FileIO setup, writers, compaction, retention
│       ├── checkpoint/   checkpoint model, lease store, lease keeper, fenced committer
│       ├── publish/      MessagePublisher SPI, OutboundMessage (broker adapters live in connector-broker, §10.3)
│       ├── telemetry/    Telemetry facade (spans, audit events, metrics), Attr allow-list, Fields, error codes
│       └── pipeline/     source-agnostic ingest pipeline (read → split → encrypt → write → commit → publish)
├── connector-broker/                    library jar: every broker both ways, chosen at run time (§10.3, §5.3.16);
│   │                                    shared with the stages and healthcare-data-transformer
│   └── com.sdh.healthcare.connector.broker
│       ├── receive/      ReceiveProperties, ReceiveSettings (checked), CamelReceiveRoute, ArtemisReceiveRoute,
│       │                 HeldBatches, BatchHandler, BrokerMessage, BrokerWatch, BrokerHealth, per-broker checks
│       └── send/         QueueType (broker adapters), Publishers, CamelMessagePublisher, ServiceBusPublisher
├── connector-stage/                     library jar: a pipeline stage's worker (STAGES.md §7); shared with
│   │                                    healthcare-data-transformer
│   └── com.sdh.healthcare.connector.stage
│                         StageProcessor (a stage's own work), StageWorker (claims, commit, send, item complete,
│                         dead-letter queue), StageRegistry (Postgres claims and item rows), StageProperties
├── connector-runtime/                   library jar: what the two applications share
│   └── com.sdh.healthcare.connector.runtime
│       ├── config/       CommonSettings (shared sdh.* records), ConnectorSettings, KeyMaterial, PEM reading
│       ├── publish/      ResultsChannel (item.result to producers)
│       ├── maintenance/  MaintenanceScheduler (§8.4, §5.3.13)
│       ├── telemetry/    OTLP exporters, AllowListSpanExporter, AuditOnlyLogRecordExporter
│       └── FatalExit, InboundDirectoryClaim (§9.5), LeaseDatabase
├── landing-connector/                   Spring Boot application: the landing node (§5.3)
│   └── com.sdh.healthcare.connector.landing
│       ├── LandingConnectorApplication
│       ├── config/       LandingProperties (sdh.*), SourceSettings (checked source settings)
│       ├── runtime/      LandingRuntime (startup order), LandingConfiguration (Spring wiring, gauges)
│       ├── route/        IntakeRoute (directory listing)
│       ├── intake/       IntakeService (land, record, announce, finish; recovery), Readiness, Announcer,
│       │                 IntakeSource, LocalDirectorySource
│       └── admin/        operator commands: LandingAdmin (resubmit) on connector-stage's AdminCli, §11.4
└── file-connector/                      Spring Boot application; service image (Dockerfile, §14.1); distribution kit
    │                                    (src/dist, src/assembly) and customer image (§14.3)
    └── com.sdh.healthcare.connector.file
        ├── FileConnectorApplication
        ├── config/       ConnectorProperties (sdh.*; the shared records are in connector-runtime)
        ├── runtime/      ConnectorRuntime (startup order), ConnectorConfiguration (Spring wiring)
        ├── route/        InboundRoute (directory discovery)
        ├── ingest/       InboundService (per-file handling, in-progress recovery, backoff)
        ├── telemetry/    InboundGauge (inbound age gauge)
        ├── source/       LocalSourceFile, DirectoryOutcomeRecorder (completed/ and failed/ records, local fallback)
        └── admin/        operator commands: SplitAdmin (restore, status) on connector-stage's AdminCli, §11.4
```

Each module has its own `.gitignore` for module-specific output.

**Why `connector-contract` exists:** the message format, chunk encryption and table layout are written by `connector-core` and read by `connector-queue-reader`. Keeping them in one small module means both sides use the same code, and the reader doesn't pull in Camel, splitters or the pipeline. Consumers depend on `connector-queue-reader` only. They treat `connector-contract` as internal, apart from the message records it defines.

## 4. End-to-end flow

*Before the stages.* Since step 4 ([STAGES.md](STAGES.md) §3), the split stage (`file-connector`) splits landed items into `split_records`, and the convert stage (`convert-stage`) converts and stores each record in `records`, with records worked on in parallel across pods. This section and §4.1 describe the single splitter before landing, and are kept as background.

```mermaid
flowchart LR
  A[Inbound dir] -->|Camel file consumer<br/>oldest first, one at a time| B[Fingerprint + file ID]
  B --> C[Resumable reader<br/>seek to checkpoint offset]
  C --> D[Format splitter<br/>byte-offset aware]
  D --> E[Encrypt workers<br/>zstd → AES-256-GCM]
  E --> F[Iceberg writer<br/>records table]
  F -->|every N records / T sec / B bytes| G[Fenced atomic commit<br/>data + checkpoint]
  G --> H[Publish record messages<br/>JWS inside JWE]
  H --> I[Published seq recorded<br/>in the next commit]
  D -->|end of file| J[Archive original<br/>source_files table]
  J --> K[file.completed message<br/>delete original<br/>write completed/&lt;itemId&gt;.json]
  D -. error .-> L[Archive to failed_files<br/>or encrypted local fallback]
  L --> M[OTel failure event<br/>write failed/&lt;itemId&gt;.json]
```

### 4.1 File lifecycle (state machine)

```
DISCOVERED → SPLITTING → ARCHIVING → COMPLETED
                │            │
                └────────────┴──→ FAILING → FAILED
   (source gone while SPLITTING, or ARCHIVING with the archive unfinished) → ABANDONED
```

The state lives in the `records` checkpoint (§9.1). `FileProcessor` (`connector-core` `pipeline/`) runs the whole lifecycle.

| State | Durable record | Restart behaviour |
|---|---|---|
| DISCOVERED | none | The file is still in the inbound directory, so it is simply picked up again |
| SPLITTING | `records` checkpoint | Resume at `resumeAt` and continue at `nextSeq`. Republish any committed-but-unpublished records first |
| ARCHIVING | `records` checkpoint + archive checkpoint on `source_files` | Continue archiving from the last archived block. If the archive is already done, finish without the source (§11.1) |
| COMPLETED | `completed/<itemId>.json`; original deleted | Nothing to do |
| FAILING | `records` checkpoint with stage, error code and offset; archive checkpoint on `failed_files` | Finish failing the file; never retry splitting it |
| FAILED | `failed/<itemId>.json` (+ `failed/<itemId>.enc` if fallback was used) | Nothing to do; operators take over |
| ABANDONED | `records` checkpoint | Nothing to do; `file.abandoned` was logged |

**Startup (for the file connector):** if `FileProcessor.inProgress()` returns a checkpoint, fingerprint the inbound files and `process()` the match first. If there is no match, call `recoverWithoutSource()`.

Files are processed **one at a time, oldest first**. This keeps ordering predictable and resume logic simple, and the work within a single file is already parallelised (§7).

**That order ends at landing.** Since the stages, landing is the only serial step. Split, convert and transform run as parallel pods, each taking several messages at once, so records reach gold in no promised order: an item's records in any order and mixed with other items', a later item before an earlier one, and a retry, correction, reprocess, replay, outage recovery or restore repair whenever an operator acts, possibly days after records landed later, as a newer revision of what gold holds. Gold's commit order, its `ingested_at` and the order readers' messages arrive in say nothing about landing order. Readers order by what each row and record message names (`item_id`, `seq`, `generation`, `line`, and `landed_at` / `landedAt`, the item's landing time, since revision (hp)) or by the source's own fields, never by arrival ([STAGES.md](STAGES.md) §1, revision (ho)).

## 5. Directory handling (Camel)

**Since step 3a (§5.3.12) the splitter no longer picks up files.** This section describes how it did, which is now the landing node's job (§5.3.11). The checkpoint, digest and lifecycle parts still apply to the splitter, with the item ID as the file ID.

- **Consumer:** `camel-file` watches `sdh.file.inbound-dir`, non-recursive, with `sortBy=file:modified`, `maxMessagesPerPoll=1` and **`eagerMaxMessagesPerPoll=false`**. Without the last option Camel applies the one-file limit while scanning, before sorting, so "oldest first" depended on directory order. The spike route had this bug; the application test caught it.
- **Re-offering:** `noop=true` and `idempotent=false`, so a file that couldn't be handled (for example, storage was down) is offered again on the next poll. Successful files are deleted by the processor, so they aren't seen twice.
- **Partially written files:** a configurable read lock (`changed` by default) waits until the file size and modification time stay unchanged for `min-age`. With `read-lock: marker` the route waits for `<name>.done`, and the marker is deleted together with the original. `include` is an Ant-style pattern; hidden files are never picked up.
- **Subdirectories:** `completed/` and `failed/` sit inside the inbound directory and are excluded from pickup.
- **One connector per directory:** pickup takes no lock that another process would see, so the directory is claimed by one connector through a hidden `.sdh-owner` file, checked at startup and before every file (§9.5).
- **Startup:** if a checkpoint records an in-progress file, that file is processed before anything else. It is matched by fingerprint, not name (size first, so only same-size files are hashed). If the file has disappeared, `FileProcessor.recoverWithoutSource()` finishes it if its archive is complete, or else raises `file.abandoned` and closes the checkpoint. The route is defined with `autoStartup(false)` and is started only after this recovery. The same check runs before every file, so a file left in progress by an earlier error is always finished first.
- **Completion:** Camel's own move/delete options are switched off. The pipeline moves and deletes files itself, because a file is only finished once archiving has been committed.
- **Finished-file records:** `completed/<itemId>.json` and `failed/<itemId>.json` contain no PHI: file ID, timestamps, record count, byte count, keyed file digest, and for failures the stage, offset and error code. The original filename never appears in either directory.

### 5.1 File identity

| Identifier | Definition | Purpose |
|---|---|---|
| `itemId` | UUIDv7, assigned at pickup and saved in the checkpoint | Correlates queue messages, telemetry and tables |
| fingerprint | size + `HMAC(idKey, "sdh-fingerprint" ‖ 0 ‖ first 1 MiB ‖ last 1 MiB)` | Recognises the same file after a restart without reading all of it |
| `itemDigest` | `base32` of a chained HMAC-SHA-256 over fixed 64 MiB blocks, computed during archiving | Integrity value sent in `item.landed` and `item.split` |

The digest is chained, `H_i = HMAC(idKey, "sdh-file-digest" ‖ 0 ‖ H_{i-1} ‖ block_i)` with `H_{-1}` = 32 zero bytes, so a restart only needs the last `H` value and the block number, both of which are saved in the archive checkpoint. An empty file is one empty block. The digest depends only on content, not on `itemId` or how the archive was committed.

### 5.2 Process lifecycle

`ConnectorRuntime` starts in a fixed order:
1. **Validate configuration:** splitter options, queue type and URI, and key material, before touching storage.
2. **Acquire the lease:** if another instance holds it, startup waits for it to lapse, up to TTL + safety margin (70 s by default). If it is still held after that, the other instance is alive, and startup fails with `LEASE_HELD` and a non-zero exit (§9.3).
3. **Claim the inbound directory** (§9.5): if another connector owns it, startup fails with `INBOUND_DIR_CLAIMED`, the lease is released, and the process exits non-zero.
4. **Open storage:** open the catalog and create or load the three tables.
5. **Fence:** fence every table with this instance's epoch.
6. **Load keys:** unwrap or create the ID key.
7. **Build the pipeline:** pipeline, archivers and `FileProcessor`.
8. **Start pickup:** run in-progress recovery (§5), then start the route.

Shutdown runs in reverse. The route is stopped first, so no file is in flight when the lease is released.

**Errors per file** (`InboundService`):
- **Fatal errors** (lease loss, unknown commit outcome, tampered checkpoint, broken invariant, the directory claimed by another connector, any `Error`): `FatalExit` logs a PHI-free reason and the process exits with status 70. An `IllegalStateException` a service being down caused (`Outage`) isn't a broken invariant, and is retried instead (revision (ca)).
- **Anything else:** the file is left in place and the route thread sleeps with exponential backoff (from `retry.initial-backoff`, capped at 5 min), which pauses the pipeline. The next poll tries again.

Nothing in this path logs a path or filename.

### 5.3 Landing: two-stage ingestion (steps 1 to 8 built)

Decided 2026-11-03. Steps 1 to 8 of §5.3.10 are built. Step 1: the landing tables, the item writer and reader, the ledger, the landing checkpoint, `item.landed` and the lease's standby mode, in `connector-core` `landing/`. Step 2: the landing node, `landing-connector`, with a local directory intake (§5.3.11). Step 3a: the splitter reads only from landing (§5.3.12); step 3b: the deployment and integration tests for two stages. Step 4: SFTP and SMB intakes (§5.3.14). Step 5: HTTP push (§5.3.15). Step 6: queue intakes for the seven brokers (§5.3.16). Step 7a: bucket intakes for S3, Azure Blob and GCS (§5.3.17). Step 7b: Iceberg tables (§5.3.18). Step 8: producer feedback (§5.3.8). Decided this replaces the 2026-11-01 plan of a `SourceEndpoint` plugin for each kind of endpoint. We can't predict how customers will send data, so intake is built on Apache Camel's components instead of adapters of our own, except where a library gives us more control (SFTP and SMB, §5.3.14; buckets, §5.3.17) or Camel has no component (Iceberg tables, §5.3.18).

Ingestion becomes two stages:
1. **Landing.** A landing node picks data up wherever it is, stores it exactly as received, encrypted, in landing tables, and sends an `item.landed` message saying where to find it. It lands anything; it never parses or judges content.
2. **Splitting.** The connector as it is today (§4 onwards), but reading only from landing. It consumes `item.landed` messages, splits, converts and stores records as now, and flags problems in the data. It no longer picks up files itself, and no longer archives originals: the landed copy is the archive.

```mermaid
flowchart LR
  P1[SFTP / SMB / local dir<br/>read-only or read-write] --> L
  P2[HTTP push<br/>OAuth2 or mTLS] --> L
  P3[Queues<br/>batched] --> L
  P4[Buckets / Iceberg tables] --> L
  L[Landing node<br/>one per intake, plus standby] -->|chunks + summary row| T[(sdh_landing<br/>landed_items, landing_ledger)]
  L -->|item.landed| Q[Landing queue]
  Q --> S[Split stage<br/>items in parallel]
  T -->|reads by chunk| S
  S --> V[(sdh_ingest<br/>split_records)]
  S -->|record.split, item.split| C[Convert stage<br/>records in parallel]
  V --> C
  C --> U[(sdh_ingest<br/>records)]
  C -->|record.stored, item.converted| D[Downstream queue]
```

As built since step 4 ([STAGES.md](STAGES.md)): the second stage below is two, the split stage and the convert stage, each a set of pods that work in parallel. The decisions below are as they were taken.

**Decisions (2026-11-03):**
- **Two stages,** signalled by queue, as above. Push and queue senders need an answer in seconds, which they couldn't get while a large file was being split.
- **One landing node per intake,** with a standby that takes over cleanly (below). An *intake* is one configured source: a directory, a share, a bucket prefix, an HTTP endpoint, a queue or a table.
- **One type of content per pipeline** (decided 2026-11-05 with the user). A pipeline is an intake, its landing node and its splitter, and it carries one type of content in one format, such as C-CDA documents or X12 837 claims. Types of content are never mixed in the same landing storage or in the same split storage: each pipeline has its own landing namespace and its own splitter namespace. A producer that sends two types of content gets two pipelines, each with its own intake, namespaces and queues. Landing never parses content (above), so nothing checks this: an item of another type is split as the pipeline's format, and normally fails with that format's errors.
- **Landing storage is its own namespace,** `sdh_landing` by default, with its own catalog settings, KEK and access policy. Customers can keep it in the same catalog and bucket as the other stages, or in separate ones, depending on budget. Iceberg for every stage keeps one storage architecture across the medallion layers: landing is bronze.
- **The landed copy replaces `source_files`.** Each original is stored once.
- **Landed items never change.** If a producer's data has a problem, the producer fixes it at their end and sends it again; we never edit landed data.
- **Retention of landed data is set by the customer,** possibly up to the legal limit for keeping records, which can be many years.
- **No guarantees about producers:** sizes, rates, naming, clean-up and timing are all unknown. Files may stay on a source indefinitely. Producers never append to a file they have dropped.
- **Camel components from a fixed list.** SFTP, SMB, buckets, HTTP push and Artemis are the exceptions. SFTP and SMB (decided 2026-11-03, §5.3.14) use JSch and smbj directly, polled by a Camel timer, so that timeouts, encryption, host keys and logging are under our control and the settings are explicit rather than a URI. HTTP push (decided 2026-11-04, §5.3.15) is a Spring MVC controller, because Camel's `platform-http` can't stream a request body. Artemis (decided 2026-11-04, §5.3.16) uses the JMS client, polled by a Camel timer, because Camel's JMS components acknowledge a message before it can be landed. Buckets (decided 2026-11-04, §5.3.17) use each store's SDK, polled by a Camel timer, for the same reasons as SFTP and SMB. Iceberg tables (§5.3.18) use the Iceberg API, polled by a Camel timer, since Camel has no component for them. More are added at a customer's request, after a security review: TLS and authentication options, what the component logs (paths, filenames and URIs can hold PHI), and how it behaves when the network fails.
- **Dropped:** FHIR push (the end of the pipeline is a FHIR repository, so pushing FHIR through this ingestion adds little beyond MDM) and NFS (Camel has no NFS component, and a mount moves failure handling outside the application).

#### 5.3.1 Intakes

| Intake | Camel component | Ready to land | Already landed? | Resume a large item |
|---|---|---|---|---|
| Local or mounted directory | `file` | unchanged for `settle` | ledger: path, size, mtime | yes |
| SFTP | JSch, polled by a Camel timer (built) | unchanged for `settle` | ledger: path, size, mtime | yes, by offset |
| SMB share | smbj, SMB 3 with encryption required, polled by a Camel timer (built) | unchanged for `settle` | ledger: path, size, mtime | yes, by offset |
| Object bucket | the S3, Azure Blob and GCS SDKs, polled by a Camel timer (built, §5.3.17) | present (objects appear whole); `settle` optional | ledger: key, size, time and ETag (GCS: generation) | yes, by ranged reads |
| HTTP push | Spring MVC and Spring Security, not `platform-http` (built, §5.3.15) | the whole request body received | `Idempotency-Key` header, if sent | no: the sender retries |
| Queue | `kafka`, `aws2-sqs`, `spring-rabbitmq`, `google-pubsub`, `azure-servicebus`, `azure-eventhubs`; the JMS client for Artemis (built, §5.3.16) | a batch is full or its time is up | broker message ID, within `dedup-window` | no: unacknowledged messages are redelivered |
| Iceberg table | the Iceberg API, polled by a Camel timer (built, §5.3.18) | a committed `append` snapshot | ledger: data file path, size and `0:<table UUID>` | yes, by offset |

**Readiness (`settle`).** A file or object is ready once its size and modification time have stayed the same for `settle` (configurable per intake; default 2 minutes). The time is measured by the landing node's own observations across polls, not by comparing the file's timestamp with our clock, because a share's or server's clock may be wrong. An intake whose producer writes a `<name>.done` marker can wait for the marker instead (`ready: marker`).

**Permissions (`access`).**
- `read-only`: the source is never changed. Items are recognised as already landed by the ledger (§5.3.3).
- `read-write`: after an item is landed, `after` says what happens to it: `delete`, `move` to a directory, or `rename` with a suffix. The ledger is still written, so an item is not landed twice if the action fails or is interrupted.
- **Startup check:** a `read-write` intake creates and removes a hidden probe file. If that fails, startup fails with `INTAKE_NOT_WRITABLE` instead of landing items it can't then clear. Every intake checks it can list and read.

**HTTP push.**
- Each intake chooses OAuth2 (a bearer JWT checked against the issuer's keys, audience and a required scope) or mTLS (the client certificate checked against the intake's trusted CAs and an allow-list of subjects). For mTLS, TLS ends at the pod (the ingress passes TLS through), so the certificate the node checks is the sender's own.
- `POST /intakes/<intake>/items`. The body is streamed straight into landing chunks, never held whole in memory or written to disk in plaintext. There is no size limit unless the intake sets `max-item-bytes`.
- The answer is `202 Accepted` with a receipt (§5.3.8), sent only after the item's commit. A sender that loses the connection before then doesn't know the outcome and sends again; an `Idempotency-Key` header makes that safe (the same key returns the first receipt).
- While no node holds the intake's lease (a failover), there is no ready pod behind the Service and senders get a connection error. A push that waits too long for the one before it gets `503` with `Retry-After`.

**Queues.**
- Messages are landed in batches, so a stream of small messages doesn't become a stream of commits and `item.landed` messages. A batch closes at `batch.max-messages`, `batch.max-bytes` or `batch.max-wait`, whichever comes first (defaults 1,000, 64 MiB, 5 s).
- A batch is one item. It keeps each message's offset, and the keyed hash of its broker message ID, in a message index, so the splitter can treat every message as its own unit, whatever the format.
- Messages are acknowledged (or, for Kafka and Event Hubs, their offsets committed) only after the batch's commit. A crash before then means redelivery; redelivered messages already landed are recognised by message ID, if they come within `dedup-window` (1 hour) of the last landed batch, and acknowledged without landing them again.

**Iceberg tables.** For each new snapshot that only adds data, each added data file becomes one item: its Parquet bytes, landed as they are. Data files never change, so the table UUID and file path identify them for good. A snapshot that deletes or overwrites rows can't be expressed as new items: it raises `intake.table_rewrite` and nothing is landed for it. A compaction (`replace`) only rewrites rows already landed and is passed over. Plain Parquet files in a bucket are bucket items. The splitter's `parquet` format splits either into one JSON record per row (§6.2).

#### 5.3.2 Landing storage

Namespace `sdh_landing` (configurable), with its own catalog properties, so it can be on another catalog, bucket or storage account.

**`landed_items`** (`LandingTables`, written by `ItemLander`, read by `LandedItems`) is encrypted like `source_files` (§8.2): the item in 8 MiB chunks, one row per chunk, then a summary row (`chunk_index = -1`) written in the item's final commit. A summary row means the item is fully landed.
- **Read as a stream,** because a push's size isn't known in advance. A chunk is known to be the last by reading one chunk ahead.
- **Chunk rows** carry only `item_id`, `chunk_index`, `ciphertext`, `bdk_wrapped`, `kek_ref`, `batch_id` and `landed_at` (the partition). The chunk key is HKDF(BDK, itemId, seq 0) as for records. The chunk count in the AAD is 0, because it isn't known when a chunk is written; the summary row's count and the digest catch a missing, extra or moved chunk instead.
- **The summary row** holds `intake`, `kind` (`file`, `object`, `push`, `message-batch`, `table-file`), `item_size`, `chunk_count`, `chunk_size`, `item_digest` with `digest_block_size`, `started_at`, the source reference (`source_ref_hash`, `source_size`, `source_version`), the encrypted original name or path (`original_name_enc`, seq −1 as for archives), `replaces_item_id`, and `item_sha256`, the SHA-256 of the content (built in step 5; none for an item resumed after a restart, §5.3.15).
- **`item_digest`** is the keyed chained digest of §5.1, with the same label and blocks, so a file's item digest equals the file digest the splitter reports for it. Tested.
- **Size check:** when the source gave a size, the bytes read must match it exactly, or the landing stops with `ItemChangedException` and nothing is finished.
- **Record index** (step 6a): a message batch's summary row also has `message_offsets` (where each message starts) and `message_keys` (the keyed hash of each message's broker ID, null for a message without one). `LandedItems.messageIndex` reads them, and `LandedItems.messageKeys` the keys landed since a time.
- **The producer's references** (step 8, §5.3.8): the producer's own reference is `original_name_enc` (a file's path, a push's `X-Correlation-Id`); a message batch's broker message IDs are `message_refs_enc`, a JSON array in message order (null for a message without one), encrypted like the original name but at seq −2, read by `LandedItems.messageRefs`; the earlier message each replaces is `message_replaces_enc`, a JSON array the same way at seq −3, set only if one does, read by `LandedItems.messageReplaces`. `replaces_item_id` is set from a push's `Replaces` header, a `.sdh-replaces` marker or a table append's `sdh.replaces`. `IngestTables.create` adds optional columns to existing tables, so adding them later is safe.

Chunks committed without a summary row belong to an item that wasn't finished (a push that broke off, an item that changed while being read). Nothing reads them. For now they are removed only by retention, with the rest of their day (§5.3.13); removing them sooner needs their files rewritten, and isn't built.

**`landing_ledger`** records what has been landed, with no PHI: hashes, sizes and times only.
- **Key:** `HMAC(idKey, "sdh-source-ref" ‖ 0 ‖ intake ‖ path or key)`, plus size and modification time (or version ID or ETag; for a queue, one entry per batch, keyed by its item ID, with the message IDs' hashes in the message index), and the item's content digest.
- **Size and SHA-256:** each entry also has `item_size` and `item_sha256` (step 5), so a push's receipt can be given again from the ledger alone.
- **Kept longer than the data.** Retention purges `landed_items`, but a file that stays on a read-only source would then be landed again. The ledger has its own retention, by default forever.
- **Written straight after the item's commit.** Iceberg has no multi-table commit (§8.2), so a crash in between leaves the last item without a ledger row. Each commit's items are recorded before the next commit, so only the last commit's can be missing: at startup `LandingLedger.repair` adds them from the done checkpoint, and for a group commit from its `sdh.landing-batch.<intake>` record (revision (de)). An item is never landed twice for that reason. Tested.
- **In memory (`LedgerIndex`):** the node keeps each sighting's 128-bit key in a compact set (`PairSet`, 16 bytes a slot), and 60 bits of each item's digest in another (`LongSet`, 8 bytes a slot). A set is at most two-thirds full and doubles when it would be fuller, so an item takes 36 to 72 bytes: 10 million items take 384 MiB, and the index doubles at 2.8, 5.6, 11.2, 22.4 and 44.7 million items. The digest set only says an earlier item *may* have the same content; `LandingLedger.itemsWithDigest` gives the exact items. The keys stay 128 bits: with 64, two files' keys could match, and the second would never be landed. `sdh.landing.ledger_items` reports the index's size.
- **Its share of the heap** (decided 2026-11-04 with the user, after measuring it): the index may take half the heap, leaving the rest for landing. At startup, the ledger's entries are counted from the table's metadata (`LandingLedger.count`), and the sets are made at the size they need, so loading never grows them. If that size is more than half the heap, startup fails with `LEDGER_TOO_LARGE` (`ledger.too_large`, with the entries and the heap needed) before anything is loaded, rather than running out of memory part way. When the index's next doubling would take it past its half, `ledger.memory_low` is logged once, with the entries and the bytes it would then take, so an operator can raise the memory before a restart fails. Loading takes about 8 seconds per 10 million entries from a table in memory, more from a bucket, and a standby pays it before it takes over.
- **Why not a modification-time watermark:** copies made with `cp -p` or `rsync -t` keep old times, so a watermark would miss them.

**Checkpoint.** `sdh.landing.<intake>` on `landed_items` (`LandingCheckpoint`), MAC'd like §9.1: the item in progress, its kind, its source reference (the keyed hash, size and version: no PHI, and the intake finds the item again by hashing what it lists), the next block and the chain hash; once done, the size, digest and landing time. Resuming checks that the source reference is unchanged, or fails with `ItemChangedException`. An unfinished item must be finished or cleared (`ItemLander.clear`) before another starts. Large items are committed every `commit-bytes`, as archives are today, so a 1 TB file isn't read again from the start after a restart.

**Retention:** `maintenance.retention.landed-items`, set by the customer (unset keeps items forever), at least 7 days. Purging uses the existing retention run (§8.4), and never takes part of an item (§5.3.13). The landing node can't see the splitter's progress, so the retention must be longer than the splitter can fall behind; an item purged before it is read fails in the splitter with `SOURCE_READ_FAILED`.

#### 5.3.2a Sizing basis for retention (decided 2026-11-20, with the user)

Not built: the basis for sizing storage, and what retention means for the pipeline's own state. To be revisited
with each buyer's figures.

**Retention.** C-CDA kept for legal purposes at least **5 years**, and possibly for the **patient's or payer's
lifetime**. What must be kept is the original as received (bronze, `landed_items`) and the FHIR record (gold);
silver (`split_records`, `records`) can be rebuilt from bronze, so it can be kept for less.

**Populations.** As large as a smaller nation (Australia about 27 million, Saudi Arabia about 35 million, Canada
about 41 million). For the USA, a state at a time: California about 39 million, Texas about 31 million, a
mid-sized state about 5 million.

**Documents.** The examples (CCDAtoFHIRSamples, about 119 KB each) are a never-before-seen patient's documents,
the shape of the initial load. Once the FHIR repository is loaded, a known patient's later documents are mostly
incremental updates, smaller; large C-CDAs come mainly with new patients. The rate assumed here is 4 C-CDA
documents a person a year (about one an encounter), the least certain figure: 2 to 10 is plausible.

**Measured per document** (run 54, PERFORMANCE.md §10: 90,000 documents of 30 samples, so compression may
differ on real data): bronze about 11 KB, silver at least 23 KB (`split_records`) plus 13 KB (`records`), gold
about 12 KB, the stage registries in Postgres about 9.6 KB. Kept for the legal term, bronze and gold: about
**24 KB a document**; all layers about 60 KB. Iceberg metadata is bounded by snapshot retention (24 hours), not
by history.

| Population | Documents a year | Bronze + gold a year | 5 years | Lifetime (about 80 years) | Average rate |
|---|---|---|---|---|---|
| 5 million (a mid-sized state) | 20 million | 0.5 TB | 2.4 TB | 38 TB | 0.6/s |
| 30 million (Australia, Texas) | 120 million | 2.9 TB | 14 TB | 230 TB | 3.8/s |
| 40 million (Canada, California, Saudi Arabia) | 160 million | 3.8 TB | 19 TB | 300 TB | 5.1/s |

S3 is not the limit: 19 TB in S3 Standard costs about $450 a month, 300 TB about $6,500 (a colder class for old
years, about a fifth of that), and the daily flow reads by location, so a larger table doesn't slow it. Even a
40-million population averages about 5 documents a second (perhaps 15 to 25 at a weekday peak); one pipeline
sustains about 60 to 70 (PERFORMANCE.md §1). The initial load of a population's history is the large flow: 10
years for 40 million is about 1.6 billion documents, several pipelines or intake shards (§5.3.5, PERFORMANCE.md
§3.4) at once. What all of it costs a buyer, Postgres included (on Multi-AZ storage it overtakes S3 within the
first year), is in [COST-OF-OWNERSHIP.md](COST-OF-OWNERSHIP.md).

**What grows with retention, and must not stay as it is** (open, to decide before such a term):
- **The stage registries** keep a row per record per stage as long as the records (it is how duplicates are
  recognised, STAGES.md §6): about 7.7 TB in Postgres for 40 million people over 5 years, and their indexes
  outgrow memory long before, slowing every claim. Proposed: duplicates recognised within a window (months, the
  buyer's choice), and older registry rows archived out of Postgres. A design change.
- **The landing ledger and its index** are kept forever, and the index is held in memory, 36 to 72 bytes an item
  (§5.3.2): 800 million items for 40 million people over 5 years is 29 to 58 GB of heap, past which startup fails
  with `LEDGER_TOO_LARGE`. Sharded intakes divide it (16 shards: 2 to 4 GB each); loading it at startup also
  lengthens a failover.
- **Hot tables holding years:** the daily path doesn't plan, but the reconcilers (a first run looks at every
  landed item, §5.3.12), compaction and orphan clean-up grow with the table. Proposed: aged data moved to archive
  tables, in the same buckets on a colder class, out of the daily path.
- **Kafka and Postgres volumes** are sized for the PoC (10 GiB each): enough for about 500,000 and 1 million
  documents (PERFORMANCE.md §11.1).

#### 5.3.3 Already landed, and duplicates

- **The key** is the source reference plus size and modification time (§5.3.2). An item seen with the same key is skipped.
- **Changed in place:** the same path with a new size or time is landed as a new item. Producers don't append, so this means a file was rewritten. An item that changes *while* it is being landed is given up (`item.changed`, with its item ID) and landed afresh once it settles again. *Planned:* logging the earlier item's ID with a rewrite.
- **Same content, new name:** the item is landed again, as agreed, and `item.duplicate_content` is logged with the new item's ID, the number of earlier items with the same content, and the earliest of them, because their content digests match. Every stage processes it in full, as an item of its own, since a stage may have changed since the earlier item went through (STAGES.md §15.5a, decided 2026-11-10). Landing names that earlier item as `sameAs` on the copy's `item.landed` and `item.received` and in a push's receipt: the earliest item of the intake with the same digest still in the ledger, not counting the item the copy replaces. It is chosen from items landed before the copy only, so a message sent again after a crash names the same item while it is kept. Each stage flags the earlier item's open failures `resent`, with when and an event naming the copy, and `failures` shows it, so an operator sees the producer sent it again; a declined failure is left alone.
- **Lots of old files:** every poll lists the whole source, and on a read-only source that list only grows. Listing time and size are reported (`sdh.intake.list_duration`, `sdh.intake.listed_items`) so an operator sees it before it hurts. Producers can help by writing into dated subdirectories, which the intake can be told to scan (`recursive`, `max-depth`).

#### 5.3.4 Network shares and remote sources

SFTP, SMB, buckets and queues fail in ways a local disk doesn't. The landing node handles each case, and reports it without names or paths:

| Problem | Handling | Reported as |
|---|---|---|
| Server unreachable, or a connection that drops | connect and read timeouts (`connect-timeout`, `read-timeout`; SFTP keep-alives are derived from the read timeout), so nothing hangs; retried at the next poll | `intake.unreachable` (reason `NETWORK`); `intake.reachable` when it is back |
| Drops in the middle of an item | committed chunks are kept; on reconnect the item resumes at the next block, if its size and modification time haven't changed. If they have, the partial item is dropped and landed again once it settles | `item.resumed` (built) when it resumes; `item.changed` if it changed; *planned:* `item.restarted` |
| Item deleted or renamed while being read | the partial item is given up when a full listing doesn't find it; if it reappears it is landed then | `item.abandoned` (*planned:* `item.vanished`) |
| Credentials rejected, or permission removed | no fast retries, which could lock the account; retry at `auth-retry-interval` (default 5 min) | `intake.unreachable` (reason `AUTH` or `PERMISSION`) |
| SFTP host key changed or not pinned | never accepted automatically; retried at `auth-retry-interval` until an operator updates the pinned key | `intake.unreachable` (reason `HOST_KEY`) |
| SMB share that doesn't encrypt, or a guest login | refused, as for credentials | `intake.unreachable` (reason `ENCRYPTION`, or `AUTH` for a guest) |
| Share, directory or bucket no longer exists | as for credentials | `intake.unreachable` (reason `NOT_FOUND`) |
| `after` action fails on a read-write intake | the item is already landed and in the ledger, so it isn't landed again; the action is retried each poll | `intake.retry`; *planned:* `item.after_failed` |

Each reason is reported once, until the source is reachable again or the reason changes; the event carries `ERROR_CODE INTAKE_UNREACHABLE` and no names or paths. The gauges `sdh.intake.up` (1 or 0), `sdh.intake.last_poll_age` (seconds since the source last answered) and `sdh.intake.outage_seconds` (0 when up) are built for every intake but HTTP (`IntakeHealth`; for queues, §5.3.16), alongside the landing metrics (§5.3.7). JSch's and smbj's own logging is switched off, because their messages hold paths; their exceptions are classified and dropped, never kept as a cause (§5.3.14).

#### 5.3.5 One node per intake, and a standby

- **The lease** is the one in §9.3, named `landing/<intake>` (`sdh.lease.name` isn't used), so two nodes for one intake always share it. Fencing on the landing tables rejects any commit from an old holder.
- **Standby:** a second pod for the same intake waits for the lease for as long as it takes, instead of failing after TTL + margin as a connector does now (`sdh.landing.standby: true`, `LeaseKeeper.acquireAsStandby`, built). Its readiness probe stays false, so a Service sends HTTP pushes only to the holder. When the holder stops renewing, the standby takes over within one TTL (60 s by default); after a clean shutdown, at once.
- **Recovering cleanly:** the new holder fences the tables, then:
  - finishes the item in progress, from its checkpoint, if the source still has it unchanged. Built for directories: until the first full listing ends, only that item can land; if the listing doesn't find it, it is given up (`item.abandoned`) and its checkpoint cleared;
  - adds ledger rows for any summary row without one (§5.3.2);
  - sends `item.landed` again for items whose message may not have been acknowledged (message IDs make this safe, §10.1);
  - starts the intake.
  Queue messages that weren't acknowledged are redelivered by the broker, and push senders retry, so nothing is lost and, thanks to the ledger, nothing is landed twice.
- **Claims** (§9.5) are made on every read-write source, local or remote, so two intakes with different names can't land the same source. A read-only source can't hold a claim; there, unique intake names are the only guard, and it is a deployment rule.

#### 5.3.6 Signalling the splitter, and what changes in it

**`item.landed`** (`ConnectorMessage.ItemLanded`, built) goes on the intake's landing queue, read only by its splitter, never by downstream consumers. It is sealed like every other message (§10.1). Payload: the item ID (in `itemId`), intake, kind, size, item digest, `landedAt`, and the storage reference (catalog, namespace, table, the day of the summary row, a snapshot that holds the item, KEK ref; and the data file of the item's final commit, its size and the summary row's position in it, revision (db)). Message ID `il-<itemId>`. `replaces_item_id` will be added as an optional field when its step needs it. The message index isn't in the message: the splitter reads it from the summary row (§5.3.16).

**The item ID is the file ID.** The splitter processes an item under its item ID, so every record, and every message about it (`record.split`, `record.stored`, the item-complete messages), carries the item ID as its `itemId`, and downstream can go from any record back to the landed original with no extra field.

**The splitter:**
- records each `item.landed` in a durable inbox table and acknowledges the message once that commit is done, then splits the inbox's items one at a time, in order (decided 2026-11-03 over holding the message until the item is finished, which would tie a long split to the broker's redelivery timeout);
- reads the item from `landed_items` by chunk, with random access, so splitting works as today;
- records the item ID in its checkpoint, so after a restart it finds its item directly. Fingerprints, `InProgressLocator`, the directory claim and deleting originals all go from the splitter;
- has no archive step: `source_files` and `failed_files` are retired. A failed item stays in landing, and `restore` reads it from there;
- doesn't need the local encrypted fallback (§11.3) any more, because a landed item is already in storage. The landing node doesn't need one either: until an item is committed, the source still has it, the push sender retries, or the broker redelivers. `decrypt-fallback` stays for fallback files that already exist.

**Contract 2.2** adds `item.landed`. Downstream readers never receive it, so it is a minor version (§10.2).

#### 5.3.7 Telemetry

Everything goes through `Telemetry` and the allow-list (§12). No path, filename, object key or producer reference appears in telemetry; `Attr` gains `sdh.intake`, `sdh.item_id` and `sdh.kind`.
- **Traces:** `land.item` (root, one per item) contains `read` blocks, `storage.commit` and `publish.batch`.
- **Audit events:** built: `item.landed` (bytes), `item.changed`, `item.duplicate_content`, `item.resumed`, `item.abandoned`, `item.finished_at_source` (its `sdh.source_ref` and `sdh.sighting`, and `sdh.reason` `landed` or `in_ledger`: revision (ef)), `item.left_at_source` (an object store's item found changed or gone, `sdh.reason`), `intake.unreachable` (with a reason) and `intake.reachable`, `intake.table_rewrite`, `intake.table_history_lost`, `intake.table_file_skipped` and `intake.table_file_missing` (§5.3.18), plus the lease events of §12. *Planned:* `item.discovered`, `item.skipped` (already landed; to be counted, not logged one by one), `item.restarted`, `item.vanished` and `item.after_failed`.
- **Metrics:** `sdh.landing.items` and `sdh.landing.bytes` (by intake and kind), `sdh.landing.duplicates`, `sdh.landing.backlog` (items seen but not yet landed) and `sdh.landing.oldest_waiting_age`, `sdh.landing.ledger_items`, `sdh.landing.batch_size` for queues, `sdh.intake.list_duration` and `sdh.intake.listed_items` for listings (§5.3.3), `sdh.push.requests` (by result) and `sdh.push.wait_duration` for push, and the intake health metrics of §5.3.4. All built (revision (bc)), each by `sdh.intake`. `sdh.landing.duplicates` counts queue messages and pushes already landed; a listing's ledger hits aren't counted, since every poll would count them again. A push intake's backlog is the requests waiting for the writer lock; a queue intake has no backlog or oldest-wait gauge, since the broker reports its own depth.

#### 5.3.8 Producer feedback as built (step 8)

When the splitter flags a problem, the producer has to find it in their own data and send a fix. Telemetry can't tell them: it carries no names, and it goes to our operators, not to them. So each intake can send its producer messages of its own, on a results queue.

**Decided 2026-11-04:**
- **Producers are outside organisations,** and each sees only its own items. Results are sealed (§10.1) to the producer's own public key, `sdh.results.recipient`, pinned by SHA-256 like the downstream recipient, and signed with the node's key. They go to a queue of their own, `sdh.results.queue`, never the downstream queue.
- **Not guaranteed** (decided 2026-11-06). Problems in a producer's data are found by our operators, from what the pipeline records, and resolved with the producer by steps both organisations agree. Results help a producer find its own data, but may have gaps:
  - a failed record that reached the convert stage by reconciling (STAGES.md §9), not by its message, names no queue message (audited `stage.placement_unknown`, item and record number);
  - no operator action sends a result again (STAGES.md §15.8.7; replay, which could, went with §15.8.10 step 5);
  - an item lost between stages has no result until it is recovered.
  The operator's problem report (`sdh-admin problems`, planned) works out a record's message from landing on request.
- **One channel: the results queue.** A status endpoint, result files and a report are left for later (see **Not built**, below).
- **Two messages per item:** `item.received` when it lands, and one `item.result` when the splitter has finished it, completed or failed. An abandoned item (§9.1) has no result: it wasn't finished.
- **Resubmission is a link only.** A producer can say an item replaces an earlier one; we record the link (`replaces_item_id`) and keep both items in full. Nothing is suppressed, merged or overwritten: landed data is PHI, and nothing may be lost or replaced automatically. What to do with the link is for downstream, and downstream is the buyer's: acting on a replacement in its FHIR server, patient index or claims (DATA-FAULT-RUNBOOK.md §11) is the buyer's responsibility, not the product's. This is the `replaces_file_id` of §11.4.
- **One sender per HTTP intake** when results are on, so a producer only gets results for its own pushes: `oauth2.subject` (tokens for any other subject are refused) or exactly one `mtls.subjects` entry. The node won't start otherwise.

**`item.received`** (`Announcer`, landing node) carries the item ID, intake, kind, size, SHA-256 of the content as received, `landedAt`, the producer's reference, the item it replaces, and for a message batch the broker message IDs, in order, and the earlier message each replaces, if any does; for an exact copy, `sameAs`, the earlier item with the same content (§5.3.3). With the SHA-256 the producer can find the exact file or message on their side. It is sent after `item.landed`, in the same retry and recovery path: if the results broker is down, landing waits, and the receipt is sent again after a restart (the last landed item is announced again, §5.3.11). Message ID `rc-<itemId>`.

**`item.result`** (`ResultReporter`, the convert stage, STAGES.md §9) carries the item ID, intake, `status` (`completed` or `failed`), the record and failed-record counts, the failure for a failed item (code, stage, byte offset), the problem count, and the problems: one per failed record, with its error code, stage (`convert`, or `split` for a piece the splitter couldn't parse), record number, byte offset, line and column (§6.1, §6.4), and for a message batch the message's index, broker ID and the earlier message it replaces. It also repeats the producer's reference and the item it replaces, and `finishedAt`. It is sent after `item.converted` and before the convert stage marks the item complete, so a crash means it is sent again. Message IDs `rs-<itemId>-<part>`.
- **Parts:** problems are sent in parts of at most 1,000, and at most 96 KiB of them, so a sealed part stays under 256 KB (SQS and Service Bus) even with long broker IDs. Every part carries the totals and `part` and `partCount`, so any one of them says how the item ended.
- **Which message:** the last message of the batch that starts at or before the problem's byte offset, from the message index (§5.3.16).

**The producer's reference:**
- **Files and objects:** the path or key, as listed.
- **Push:** the `X-Correlation-Id` header, 1 to 255 visible ASCII characters (`400` otherwise).
- **Queues:** the broker message IDs, in `message_refs_enc`.
- **Tables:** none.

It is stored encrypted (§5.3.2), because a path can hold PHI, and only ever leaves the node sealed to the producer.

**Naming the item replaced:**
- **Push:** a `Replaces: <itemId>` header, or `Replaces: <itemId>:<seq>` naming the one earlier document the push's document corrects (STAGES.md §15.9, (iq)). A malformed ID is `400`; an item this intake never landed is `400` with `{"error":"unknown-replaces"}` and `push.unknown_replaces`, and nothing is landed, so the producer can correct it and resend.
- **Directory, SFTP, SMB and buckets:** a marker file `<name>.sdh-replaces` beside the item, holding the earlier item's ID, or the earlier document its one document corrects (`<itemId>:<seq>`), or a line per document (`<n> <itemId>:<seq>`) for a file of several (STAGES.md §15.9, (iq)). It is never landed itself, and must be in place before the item is ready. A marker that is malformed, too long (over 1 MiB) or names an item this intake never landed is ignored with `item.replaces_ignored` (`reason` `MALFORMED` or `UNKNOWN`), and the item is landed without the link: a file can't be refused back to its producer. A marker written after its item landed is ignored. On a read-write intake the marker is deleted after the item is landed, whatever `after` does to the item.
- **Queues:** a message names the earlier message it replaces in an `sdh_replaces` header, attribute or property, as `<itemId>/<messageId>` (or the earlier document, `<itemId>:<seq>`, STAGES.md §15.9, (iq)): the item the earlier message landed in, as `item.received` gave it, and that message's broker ID (§5.3.16). Where it goes: a Kafka record header (UTF-8), an SQS message attribute (the node asks for it, §5.3.16), a RabbitMQ header, a Pub/Sub attribute, a Service Bus application property, an Event Hubs event property, or an Artemis JMS string property. The name has an underscore, not a hyphen, because a JMS property name can't hold one. The link is kept per message, encrypted in `message_replaces_enc` on the summary row (§5.3.2), since a broker ID can hold PHI. One whose item this intake never landed (`UNKNOWN`), or that isn't an item ID, a `/` and 1 to 255 visible ASCII characters (`MALFORMED`), is ignored with `item.replaces_ignored`, and the message is landed without it. The message ID isn't checked against the earlier item: it is the producer's word, passed on. Decided 2026-11-04 with the user: per message, item and message, since a batch is the node's grouping, not the producer's.
- **Tables:** an `append` snapshot's summary property `sdh.replaces`, holding the earlier item's ID, names it for every data file the append added (§5.3.18). It is checked as a marker is. A backfill names none: the files of the snapshot it lands were added by many snapshots. Decided 2026-11-04 with the user.

**Configuration** (`sdh.results`, both nodes): `enabled` (false), `queue` (`type`, `uri`, and `artemis` for an Artemis queue, which shares the node's JMS connection when `sdh.queue` is also Artemis on the same broker; a different broker is refused), and `recipient` (`kid`, `pem`, `sha256`). The landing node and the splitter of an intake use the same results queue and producer key.

**No PHI in logs:** `results.sent` has the item ID and message type only.

**Not built:** result files and a report. A status endpoint is left until a producer needs one (decided 2026-11-04 with the user): it would need a durable store of results, and a web service for producers, with its own authentication, on every kind of node, while the results queue already carries everything it would show.

**Tests:**
- `ContractRoundTripTest`: both messages, with optional fields left out.
- `ItemLanderTest`: broker IDs kept encrypted, and the item replaced.
- `PushServiceTest`: a receipt with the producer's references; an unknown `Replaces`.
- `IntakeServiceTest`: a marker's link; `BucketSourceTest`: markers not listed, and deleted after landing.
- `PushMtlsApplicationTest`: receipts through the whole node; `PushWebConfigurationTest`: one sender.
- `ResultReporterTest`: parts by count and bytes, each sealed part under 256 KB, problems placed in their messages, a failed item.
- `FileConnectorApplicationTest`: results for two completed items and a failed one through the whole splitter, with the producer's references.
- `IngestPipelineTest`: the failed records, with their places.

#### 5.3.9 Configuration

One intake per landing node:

```yaml
sdh:
  connector-id: landing-claims-sftp
  landing:
    intake: claims-sftp                    # names the lease, checkpoint, ledger keys and metrics
    source:
      type: sftp                           # directory | sftp | smb | s3 | azure-blob | gcs | iceberg | http | queue
      path: /outbound/claims
      sftp: { host: dropzone.example.org, user: sdh, private-key: /run/secrets/sftp_key, known-hosts: /run/secrets/known_hosts }
      # bucket: { name: claims-drop, region: eu-west-1 }   # s3 | azure-blob | gcs (§5.3.17); path is then a key prefix
      # table: { catalog: { type: rest, uri: "https://producer-catalog:8181/api/catalog" }, identifier: ehr.claims, start: earliest }   # iceberg (§5.3.18)
      access: read-only                    # read-only | read-write
      after: { mode: move, to: processed/ }   # read-write only: delete | move | rename
      ready: { mode: stable, settle: 2m }     # stable | marker
      recursive: false
      max-item-bytes: 0                    # 0 = no limit
      auth-retry-interval: 5m
    broker:                                # queue intakes (§5.3.16)
      type: kafka                          # kafka | sqs | rabbitmq | artemis | pubsub | servicebus | eventhubs
      uri: "kafka:hl7.adt?brokers=kafka:9093&groupId=sdh-landing-adt&securityProtocol=SSL"
      batch: { max-messages: 1000, max-bytes: 64MB, max-wait: 5s }
      dedup-window: 1h
    http:                                  # http intakes (§5.3.15)
      port: 8443
      tls: { certificate: /run/secrets/tls.crt, private-key: /run/secrets/tls.key }
      auth: oauth2                         # oauth2 | mtls
      oauth2: { issuer: "https://idp.example.org", audience: sdh-landing, scope: sdh.push, subject: claims-producer }   # subject: the one sender, needed with results
      # mtls: { trusted-cas: /run/secrets/producer-ca.pem, subjects: ["CN=claims-producer"] }
    queue: { type: kafka, uri: "kafka:sdh.landing.claims?brokers=kafka:9093&securityProtocol=SSL" }   # where item.landed goes
  results:                                 # receipts and results for the producer (§5.3.8); the splitter has the same
    enabled: true
    queue: { type: kafka, uri: "kafka:sdh.results.claims?brokers=kafka:9093&securityProtocol=SSL" }
    recipient: { kid: claims-producer-2026, pem: /run/secrets/producer.pub.pem, sha256: "<hex>" }
  storage:                                 # as §14, for the landing namespace
    namespace: sdh_landing
  crypto:
    keys: { landed-items-kek: landed-items-kek/1 }
  lease: { name: landing-claims-sftp, standby: true }
  maintenance:
    retention: { landed-items: 3650d, given-up: 7d }   # the ledger is always kept
```

- **SFTP, SMB, buckets and tables have explicit settings,** not a URI (§5.3.14, §5.3.17, §5.3.18). Their passwords, key passphrase, secret keys and connection strings come from the environment.
- **A URI is checked** against the fixed list of components and against options that must be set or must not be. For a queue intake (built, §5.3.16), the options that hold a message until it is landed are added, a different value for one is refused, and so is a password, key or secret written in the URI rather than as a `{{...}}` placeholder. The same secret check applies to every URI a node sends to (revision (fd)). Credentials come from mounted secrets or the environment, never from the URI itself.
- **The splitter's configuration** loses `sdh.file.*` and gains the landing queue it reads from and the landing catalog it reads items from (read access only, with unwrap rights on `landed-items-kek`).

#### 5.3.10 Order of work

1. **Landing storage (built):** `landed_items` and `landing_ledger`, the landing checkpoint, `item.landed` in `connector-contract`, and the lease's standby mode.
2. **The landing node (built)** (`landing-connector`, a new Spring Boot module) with a local directory intake: readiness, both access modes, the ledger, recovery and telemetry (§5.3.11). The listing metrics of §5.3.3 came later (revision (bc)). The image and kit came in step 3b, retention and maintenance after it (§5.3.13).
3. **The splitter reads from landing.** 3a (built, §5.3.12): an `item.landed` consumer and inbox, a chunk-backed source, archiving and the fallback removed, `restore` reading landing. 3b (built, revision (at)): an image for the landing node, the build and Kubernetes scripts, and the `-Pit` suite, the Kubernetes run (§15.2) and the demo rewritten for two stages, with failover of both stages.
4. **SFTP and SMB (built),** with the failure cases of §5.3.4 tested against containers that are cut off, stalled, restarted and given wrong keys (§5.3.14). Left for later: Kerberos for SMB, and the planned events of §5.3.4. The intake metrics of §5.3.4 came later (revision (bc)), and claims on remote sources later still (revision (bf)).
5. **HTTP push (built),** with OAuth2 and mTLS (§5.3.15). Correlation IDs came in step 8. Left for later: the status endpoint of §5.3.8, and an HTTP readiness probe.
6. **Queue intakes (built, §5.3.16),** batched. 6a: Kafka, SQS, RabbitMQ and Artemis, the message index, and the splitter splitting a batch message by message. 6b: Pub/Sub, Service Bus and Event Hubs. Queue metrics and broker health came later (revisions (bc) and (bd)).
7. **Buckets and Iceberg tables.** 7a, buckets (built, §5.3.17): S3 and S3-compatible stores, Azure Blob and GCS, tested against SeaweedFS, Azurite and fake-gcs-server. Left for later: event notifications in place of listing, and conditional deletes on S3. 7b, Iceberg tables (built, §5.3.18), with the splitter's `parquet` format. Left for later: landing files that have row-level deletes, and rows from an overwrite.
8. **Producer feedback (built, §5.3.8):** receipts and results on a results queue per intake, the producer's references, and links to the item replaced. Left for later: a status endpoint. Naming the item replaced for queues and tables came later (revision (be)).

**Still to check before building:**
- **The splitter's inbox** holds every item ID it has received in a `PairSet`, 24 to 48 bytes an item, and isn't sized or checked against the heap the way the ledger is (§5.3.2). It is under half the ledger's size, and the splitter's heap is larger, but the same check may be wanted there.

#### 5.3.11 The landing node as built (step 2)

`landing-connector` is a Spring Boot application, one per intake. It shares `connector-runtime` with `file-connector`.

**Startup** (`LandingRuntime`), in order:
1. Check the settings and load the keys: only `landed-items-kek`, the signing key and the recipient's key. There is no recovery key: the node has no local fallback (§5.3.6).
2. Take the lease `landing/<intake>`: as a standby, waiting for as long as it takes; otherwise as §9.3, failing with `LEASE_HELD`.
3. On a read-write source, claim the directory (§9.5) and run the write probe: a hidden file is created and deleted in the source, and in the `move-to` directory for `move`. A failure is `INTAKE_NOT_WRITABLE` (`intake.not_writable`), and startup fails.
4. Open the landing catalog and both tables, fence them with the lease's epoch, and load the ID key from `landed_items`, creating it if it's new. The landing storage has its own ID key, because it may be in another catalog from the splitter's.
5. Count the ledger's entries for the intake, fail with `LEDGER_TOO_LARGE` if their index would take more than half the heap (§5.3.2), then load them into the `LedgerIndex`, and start the publisher.
6. Recover (`IntakeService.recoverAtStartup`): repair the ledger, note an unfinished item to resume, and send `item.landed` again for the last landed item. Then the route starts.

**Listing** (`IntakeRoute`): Camel's `file` component with `noop` and `idempotent=false`, so Camel never changes the source and every listing offers every file, oldest first. Hidden files, markers, renamed items and a `move-to` directory inside the source are left out. An empty listing still sends one empty message, so the node knows when each listing ends.

**Each item** (`IntakeService`), one at a time:
1. Hash its path with the ID key and look it up in the index with its size and modification time. If it's already landed, only its after-action is done (in case it was cut short), and nothing else.
2. Otherwise wait until it's ready (`Readiness`): the same size and time across listings for `settle`, by the node's own clock; or, with `ready: marker`, as soon as Camel sees its `.done` marker.
3. Land it under a new UUIDv7 item ID. If its size or time differs from the listing when it's opened, or the bytes read don't match, it is given up (`item.changed`) and forgotten until it settles again.
4. Write its ledger entry, and add it to the index. If the index says an earlier item may have the same content, the ledger confirms it and `item.duplicate_content` is logged.
5. Send `item.landed` and wait for the broker's acknowledgement (30 s, with the retry settings). Until it's acknowledged, nothing else is landed: the next listing sends it again first.
6. On a read-write source: delete it, move it to `move-to` keeping its relative path, or rename it with `rename-suffix`; and delete its marker. A target that is taken gets `.1`, `.2` and so on: nothing is overwritten. A file that has changed since it was listed is left for its turn.

A crash between any two steps is safe: between 3 and 4 the ledger is repaired; between 4 and 5 the message is sent again at startup; between 5 and 6 step 1 finishes the job. Message IDs (`il-<itemId>`) make a repeated message harmless.

**Errors.** Lease loss, an unknown commit outcome, a tampered checkpoint, a broken invariant and a lost claim stop the process (status 70). Anything else (storage or broker down, an unreadable file, a failed after-action) is retried at the next listing, after a backoff that doubles up to 5 minutes. A source that can't be listed (missing, unmounted, no permission) is reported once with `intake.unreachable` (`INTAKE_UNREACHABLE`), and again with `intake.reachable` when it's back.

**Telemetry.** Audit events: `connector.started`, `item.landed`, `item.announced`, `item.resumed`, `item.changed`, `item.abandoned`, `item.cleared`, `item.duplicate_content`, `ledger.repaired`, `ledger.memory_low`, `ledger.too_large`, `intake.unreachable`, `intake.reachable`, `intake.not_writable`, and the lease events. Metrics: those of §5.3.7. Camel's own message on a failed directory poll is replaced by `intake.list_failed` with the exception's class, since the message can name a path. No path or filename is logged; Camel logs the configured directory when the route starts, as the file connector does.

**Settings** for a directory intake:

```yaml
sdh:
  connector-id: landing-claims
  landing:
    intake: claims                 # names the lease, the checkpoint and the ledger entries
    standby: false                 # true: wait for the lease as a standby
    source:
      path: /data/claims
      access: read-write           # read-only (default) | read-write
      after: move                  # read-write: delete (default) | move | rename; read-only: none
      move-to: /data/claims-landed
      rename-suffix: .landed
      ready: settled               # settled (default) | marker
      settle: 2m
      include: "*"                 # Ant-style pattern
      recursive: false
      poll-interval: 10s
  storage:
    catalog: { type: jdbc, uri: ..., warehouse: ... }   # as §14
    catalog-name: sdh
    namespace: sdh_landing
    commit-bytes: 512MB
    group: { max-items: 500, max-bytes: 64MB, max-wait: 1s, max-item-bytes: 8MB }   # revision (de)
  crypto:
    keys: { landed-items-kek: landed-items-kek/1, signing: {...}, recipient: {...} }
  queue: { type: kafka, uri: "kafka:sdh.landing.claims?brokers=kafka:9093" }   # where item.landed goes
```

The broader shape in §5.3.9 (`type`, `uri`, `batch`, `http`) comes with the later steps.

**Tests:** `IntakeServiceTest` (settling, read-only and read-write sources, a rewritten file, duplicate content, a failed send, a failed after-action, resuming after a crash, giving up a vanished item, an unreachable source), `LocalDirectorySourceTest`, `ReadinessTest`, `SourceSettingsTest`, and `LandingConnectorApplicationTest`: the whole node on embedded Postgres, a JDBC catalog, key files and a SEDA queue.

#### 5.3.12 The splitter as built (step 3a)

*Superseded by step 4* ([STAGES.md](STAGES.md) §8, §11): the inbox, `InboxWorker` and `file.started`/`file.completed` are removed. The split stage takes each `item.landed` from its input route, splits the item under the item's lease with its checkpoint in `split_item`, and sends `record.split` and `item.split`; reading landed items and the keys are as below. Kept as the record of step 3a.

The splitter (`file-connector`) now reads only from landing.

```mermaid
flowchart LR
  Q[Landing queue] -->|item.landed| R[InboxRoute<br/>open, check, record]
  R -->|one commit per message, then ack| I[(sdh_ingest.inbox)]
  I -->|next by seq| W[InboxWorker<br/>one item at a time]
  T[(sdh_landing.landed_items)] -->|LandedItemSource, by chunk| W
  W --> P[ItemProcessor → IngestPipeline]
  P --> U[(sdh_ingest.records)]
  P -->|file.started, record.stored, file.completed| D[Downstream queue]
```

**Inbox** (`connector-core` `inbox/`):
- The `inbox` table sits in the splitter's namespace, beside `records`, and is fenced with the same lease. It has one row per item: `seq` (from 1), `item_id`, `intake`, `kind`, `item_size`, `item_digest`, `landed_at`, `received_at`. There is no PHI.
- **Receiving:** each message is opened with the splitter's own private key and verified against the landing node's public key. It must be `item.landed`, for the configured intake, and point at the configured landing catalog, namespace and `landed_items`. A message that fails a check is audited as `inbox.rejected` (`MESSAGE_REJECTED`, with a PHI-free reason) and dropped: delivering it again won't change it. The exception is a contract major version the splitter can't read (§10.2): that message is audited as `inbox.unreadable_version` and not acknowledged, so it is delivered again, with the route's growing pause, until the splitter is upgraded (`UnreadableVersionException`). The messages behind it wait; nothing is dropped, and the splitter keeps splitting what is already in its inbox.
- **Recording:** one commit per message, then the message is acknowledged. A repeat (the same item ID, found in an in-memory set loaded at startup) is acknowledged without a new row. If the commit fails after its retries, the route tries again in place with a growing pause, and doesn't take the next message until it succeeds.
- **Position:** a MAC'd table property `sdh.inbox.<connectorId>` holds the last finished `seq`. It is moved after each item is `COMPLETED` or `FAILED`. A tampered value stops startup.
- **Consumer URI:** `sdh.landing.queue-uri` is a Camel endpoint URI, used as it is. It must acknowledge a message only once the route has handled it, never on receipt. For Kafka: `groupId=<splitter>&autoOffsetReset=earliest&maxPollRecords=1&breakOnFirstError=true`, with automatic commits (the default). The route handles each record before the next poll, and the client's automatic commit, made at a poll, covers only records returned by earlier polls, so it never covers one not yet handled. One record per poll keeps that true at shutdown too, when the client commits the position of everything it has returned. `breakOnFirstError` makes a failed record be fetched again rather than skipped, and `earliest` makes a new group start at the first message. Turning automatic commits off (`autoCommitEnable=false`) without committing in the route would commit nothing. A repeat after a crash is harmless: the inbox recognises it.

**Worker** (`InboxWorker`): a single thread takes the next item after the position, waiting up to `sdh.landing.idle-wait` for one to arrive.
- If the checkpoint holds a different item in progress (a file from before landing, or the last item of an inbox that was replaced), it is marked `ABANDONED` first. Records already stored stay.
- The item is processed under its item ID (`ItemProcessor`): a new one is split; one in progress resumes from its checkpoint; one already finished is skipped without being read.
- Only a problem with the item itself fails it: a split or limit error, too many restarts without progress (§9.2), or landed chunks that are missing or altered (`SOURCE_READ_FAILED`, stage `landing`). Anything else (storage, the broker or the KMS down) is retried from the checkpoint with a growing pause, up to 1 minute (5 before revision (bz): a longer pause than Kafka's poll interval took the consumer out of its group), because the item is safe in landing. Lease loss, `CommitStateUnknownException`, a tampered checkpoint and broken invariants stop the process, as before.
- The writer lock is held while an item is processed, so maintenance (now on `records` and `inbox`) runs only between items. The inbox has no retention: its rows are how repeats are recognised.

**Reading items** (`LandedItemSource`): it implements `SeekableByteSource`, so the splitters work unchanged. Chunks are read four at a time and the last two windows are kept decrypted. Each chunk's GCM tag binds it to the item and its index, so a chunk that is missing, moved or altered is refused. The digest isn't worked out again here, because splitting needn't read in order; `file.completed` carries the digest recorded at landing, and `restore` checks it. `landed_items` is loaded when the first item needs it, never created by the splitter, and refreshed as each item is opened.

**Checkpoint states:** `ARCHIVING` keeps its name but now means "split, finishing": `file.completed` is published, then `COMPLETED` committed. `FAILING` → `FAILED` announces any unannounced records, as before (§11.2).

**Keys** (`sdh.crypto.keys`): `records-kek` (wrap and unwrap, probed at startup), `landed-items-kek` (unwrap only, not probed; reading the landing ID key checks it), `inbox` (the splitter's own EC private key: an encrypted PEM for now, a KMS later) and `landing-signer` (the landing node's public key). The landing node's `recipient` is the splitter's inbox public key. `source-files-kek`, `failed-files-kek` and `recovery-public` are gone.

**Reconciling** (`InboxReconciler`, built in revision (bl)): the landing node sends the last item's message again after a restart, which covers a crash between landing and announcing. It doesn't cover a broker that accepted a message and then lost it (a purged queue, a lost broker node, a retention limit passed while the splitter was down). So the worker, at startup and then every `interval`, between items, looks in `landed_items` for the intake's fully landed items (those with a summary row) landed more than `grace` ago and not in the inbox, and adds them in the order they were landed, each with an `inbox.recovered` warning (reason `MESSAGE_MISSING`). The first run looks at every landed item; later runs at those landed since the previous cutoff, less the grace again, in case the two nodes' clocks differ. A recovered item is split after those already in the inbox; if its message turns up later, it is a repeat. If a run fails, splitting carries on and the next run tries again from the same point. A new splitter against existing landing data therefore splits everything already landed for its intake.

**Settings:** `sdh.landing.intake`, `sdh.landing.queue-uri`, `sdh.landing.idle-wait` (default 5 s), `sdh.landing.reconcile` (`enabled`, default true; `grace`, default 10 min; `interval`, default 15 min), and `sdh.landing.storage` (`catalog`, defaulting to `sdh.storage.catalog`; `catalog-name`; `namespace`, default `sdh_landing`). `sdh.file.*`, `sdh.storage.archive` and the source and failed retention settings are gone.

**Telemetry:** the `sdh.inbox.backlog` gauge, and the `inbox.added`, `inbox.repeat`, `inbox.rejected`, `inbox.unreadable_version` and `inbox.recovered` audit events; `inbox.reconciled` in the log for each run. The `ingest.item` span replaces `ingest.file`.

**Tests:** `ItemProcessorTest`, `LandedItemSourceTest`, `InboxTest`, and the Spring tests `FileConnectorApplicationTest` and `AdminCommandsTest`. In those, `TestLanding` plays the landing node: it lands items in the same catalog and sends sealed `item.landed` messages over SEDA. The splitter takes items in order, records a repeat once, refuses another intake, another catalog and an unknown signer, and fails a bad item. The integration tests that drive the splitter (`FullStackIT`, `PolarisIT`, the object-store tests) use `TestLanding` too. The image tests and the demo still assume directory pickup until step 3b. Since revision (bl), `FileConnectorApplicationTest` also recovers landed items whose messages were lost, and takes `item.landed` of other minor versions while waiting on another major.

#### 5.3.13 Landing maintenance and retention (built)

The landing node runs the maintenance of §8.4 on `landed_items` and `landing_ledger`, through the shared `MaintenanceScheduler` (`connector-runtime` `maintenance/`). The splitter uses the same scheduler on `records` and `inbox`.

- **Between items:** `IntakeService` holds its writer lock while it recovers, while it handles each listed item and at the end of each listing, so a tick runs only between items. A busy tick is skipped.
- **Errors,** fencing and the steps of each run are as §8.4: lease loss, an unknown commit outcome and a tampered checkpoint stop the process (status 70).
- **The ledger** has compaction, snapshot expiry and orphan cleanup, but no retention: a read-only source keeps its files, and without their entries they would be landed again.

**Retention of `landed_items`** (`sdh.maintenance.retention.landed-items`, off by default, at least 7 days so the splitter has time to read each item) deletes whole UTC days by `landed_at`. An item's batches each carry their own `landed_at`, so an item landed across midnight has rows on both sides of a day boundary, and a plain day cutoff would purge its first chunks and leave the rest. `LandedItems.keepFrom` moves the cutoff back to the earliest `started_at` of:
- any finished item whose summary row is at or after the cutoff but which started before it;
- the item still being landed, from the checkpoint.

The cutoff is then rounded down to a whole day, so the delete still matches whole partitions. The cost is keeping a little more: at most the day an item started, for items that span the cutoff. The scan reads only files from the cutoff on, and only their summary rows.

After a purge, recovery still works: the last landed item is rebuilt from the checkpoint alone, and the splitter sees its `item.landed` again as a repeat.

**Items given up** (`GivenUpItems`; decided 2026-11-04 with the user). An item given up part way (`item.abandoned`, `item.changed`, a broken push, a batch that failed) leaves committed chunks with no summary row, which nothing reads. Retention would only remove them with their day, and it is off by default. They are removed after a grace period instead, `sdh.maintenance.retention.given-up` (7 days by default, at least 1), so an operator has time to look into a give-up first: for a file the producer deleted while it was read, the chunks are the only copy left, incomplete as it is. In other cases the data still exists elsewhere: a changed file lands again as its new version, a broken push is answered with an error and sent again, a batch's messages come again, and a missing table file can't be landed anyway.
- **Recorded as it is given up,** in the commit that clears the checkpoint, so the record can't be lost: the `landed_items` property `sdh.given-up.<intake>`, holding each item ID and when it was given up, MAC'd with the ID key and bound to the intake like a checkpoint, so nobody without the key can name an item to remove. A tampered record stops the node.
- **Removed by maintenance,** before compaction and expiry, once the grace period has passed: files holding only the item's rows are dropped, and files it shares with other items, after compaction, are rewritten without its rows (the others' ciphertext copied unchanged). The item comes off the record in the same commit, validated against concurrent changes. A marker commit then lets the removed files be expired and deleted from storage in the same run, as retention's are. Each item is audited as `item.purged`, by ID.
- **A landed item is never removed:** one the record names that has a summary row is taken off the record and reported (`item.purge_refused`, reason `LANDED`), and a summary row met while rewriting stops the purge.
- Maintenance must be on (`sdh.maintenance.enabled`, the default) for items given up to be removed.
- Found while testing: Iceberg's filtered reads (1.12.0) can miss rows in a Parquet file holding UUIDs on both sides of the sign bit. Item IDs are UUIDv7, all starting `01` for millennia, so landing never meets it; tests use UUIDv7 IDs.

**Settings:** as §14's `sdh.maintenance`, with `retention.landed-items` in place of `retention.records`, and `retention.given-up` (above).

**Tests:** `LandingRetentionTest` lands an item a minute before midnight in 40-second batches. Retention keeps all of it and reads it back whole, and purges an older item completely. Without the guard, the same purge takes the item's first day. A checkpoint of an unfinished item keeps rows from its start. `MaintenanceSchedulerTest` checks the minimum. `LandingConnectorApplicationTest` runs a pass over both tables with retention set. `GivenUpItemsTest`: an item given up is recorded as its checkpoint is cleared, kept through the grace period, then removed with its files, which leave storage in the same run; a file shared with a landed item after compaction is rewritten without its rows; a landed item named in the record is never removed; a tampered record, or one copied from another intake, is refused.

#### 5.3.14 SFTP and SMB as built (step 4)

`sdh.landing.source.type` is `directory` (the default), `sftp` or `smb`. Both remote sources implement `RemoteSource` (`list`, `open` at an offset, `afterLanding`, `checkWritable`, `reachable`, `close`) and share `RemoteListing`, which applies the same rules as the directory intake: hidden names and the `move-to` directory are skipped, `recursive` is honoured, and markers, the rename suffix and `include` are applied. Items are listed oldest first. Paths are absolute: on the server for SFTP, within the share for SMB.

**Decided 2026-11-03: the libraries directly, not Camel's components.** Camel's `sftp` and `smb` endpoints are configured by URI, poll and download in their own way, and log paths. Calling JSch and smbj directly lets the node read at an offset to resume, set every timeout, check encryption after login, and classify errors without keeping their messages. `RemoteIntakeRoute` is a Camel timer (`poll-interval`) that lists the source and hands each item to `IntakeService`, as `IntakeRoute` does for a directory.

**Polling** (`RemoteIntakeRoute.poll`):
- A failed listing goes to `IntakeService.onListingFailed` with its reason. After a reason that retries slowly (all but `NETWORK`), polls are skipped for `auth-retry-interval`.
- If the connection breaks while items are offered, the listing stops without being reported done, so the unfinished item isn't given up because the rest of the listing went missing.
- After a read fails part way, `IntakeService` reloads the checkpoint, so the next listing resumes the item. Before, the next item would have stopped the node with "Another item is still being landed".

**SFTP** (`SftpSource`, JSch 2.28 from `com.github.mwiede`):
- **Host keys** come from a required `known-hosts` file, with `StrictHostKeyChecking=yes`; an unknown or changed key is `HOST_KEY`.
- **Login** with a private key (OpenSSH format, with an optional passphrase) or a password.
- **Timeouts:** `connect-timeout` and `read-timeout`. JSch's keep-alive also sets the socket timeout, and notices a stall only after interval × (count + 1), so the node sets the interval to `read-timeout` / 4, with a count of 3.
- **Versions** are the modification time, in whole seconds as SFTP gives it. A read checks it with `lstat` first, and a failed read drops the session and reports `NETWORK`.
- **`after`:** delete, move (creating directories, and adding `.1`, `.2` … to a name already taken) or rename; markers are removed with their item. The write probe puts and removes a hidden file.

**SMB** (`SmbSource`, smbj 0.15 with Bouncy Castle for NTLM's MD4):
- **SMB 3 only** (3.1.1, 3.0.2, 3.0), with encryption asked for. smbj treats that as a preference, so after login the node requires the session to encrypt, or reports `ENCRYPTION`. Guest and anonymous sessions are `AUTH`; DFS is off.
- **Login:** NTLMv2, with `domain`, `user` and a password. Kerberos is left for later.
- **Timeouts:** smbj has no connect timeout of its own, so the node gives it a socket factory with `connect-timeout`; `read-timeout` is smbj's request timeout.
- **Reads** are at an offset, in pieces of up to 1 MiB. Reparse points are skipped. A share that isn't a disk share is `NOT_FOUND`.
- **`after`** uses rename, as for SFTP. The probe creates a hidden file and removes it.
- **Errors:** NT status codes map to a reason; anything else is `NETWORK`.

**No PHI in logs:** both libraries' logging is off (`JSch.setLogger(null)`, `com.hierynomus: off` in `application.yml`), and `IntakeUnavailableException` keeps only the reason and the cause's class name, never the cause, whose message may hold a path.

**Settings** (`sdh.landing.source`, checked by `SftpSettings` and `SmbSettings`, whose `toString` hides secrets):
- `type`, `auth-retry-interval` (5m).
- `sftp`: `host`, `port` (22), `user`, `private-key`, `private-key-passphrase`, `password`, `known-hosts`, `connect-timeout` (15s), `read-timeout` (60s). Known hosts and a key or password are required.
- `smb`: `host`, `port` (445), `share` (a name, no slashes), `domain`, `user`, `password`, `connect-timeout` (15s), `read-timeout` (60s).
- Secrets from the environment: `SDH_LANDING_SOURCE_SFTP_PASSWORD`, `SDH_LANDING_SOURCE_SFTP_PRIVATE_KEY_PASSPHRASE`, `SDH_LANDING_SOURCE_SMB_PASSWORD`.

**Claims** (§9.5): a read-write SFTP or SMB source is claimed like a local directory, through the source's own connection. SMB creates the claim with `FILE_CREATE`, which fails if it exists. SFTP has no exclusive create, and JSch's rename overwrites on OpenSSH (`posix-rename`), so the claim is written to a hidden staging file and hard-linked into place (`hardlink@openssh.com`), which fails if the claim exists; on a server without that extension it is renamed into place once no claim is found, so two nodes starting at the same moment could both think they won, and the loser stops at its next check.

**Not built:** Kerberos, and the planned events of §5.3.4.

**Tests:**
- `SftpSourceTest` (embedded Apache SSHD): ordering and offset reads, password login, an unpinned host key, rejected credentials, a missing or unreadable directory, a server that drops part way, an item that changed, moves with markers, rename and delete, and the probe on a directory it can't write.
- `RemoteIntakeRouteTest`: offering items, a listing cut short, the wait after refused credentials, and an immediate retry after a network failure. `IntakeServiceTest` adds resuming an item whose read broke, and reporting a failed listing by reason.
- `SftpLandingApplicationTest`: the whole node on embedded SSHD, through an outage (reason `NETWORK`) and back, with no filenames in the logs.
- `SftpIntakeIT` (OpenSSH container behind Toxiproxy): list, read and move; a cut connection, then resume; a stalled connection dropped within 20 s; a server restart; a wrong key against a changed host key; the source claimed by a hard link, a second create refused, another node refused, and neither the claim nor its staging file listed.
- `SmbIntakeIT` (two Samba containers, one requiring encryption and one with it off, behind Toxiproxy): an encrypted share works end to end; the unencrypted one is `ENCRYPTION`; a wrong password is `AUTH` and a missing share `NOT_FOUND`; a cut, a stall and a restart; the share claimed, a second create refused, another node refused, and the claim not listed.

#### 5.3.15 HTTP push as built (step 5)

`sdh.landing.source.type: http` makes the node a push intake. `WebServerSwitch`, an `EnvironmentPostProcessor`, sets `spring.main.web-application-type` to `servlet` for it and to `none` for every other type, so the other intakes still start no web server and no Spring Security defaults. A push intake has no listing, no `path` and no Camel route of its own; the rest of the node (lease, storage, ledger, `item.landed`, maintenance) is as in §5.3.11.

**Decided 2026-11-04: Spring MVC, not Camel's `platform-http`.** The plan was `platform-http` on Spring Boot's server, so that HTTP sits among the other Camel intakes. It can't stream: its binding reads the whole body before the route runs, into a byte array, or with streaming on into a cache that spills to a plaintext temporary file, and the Spring Boot consumer has no setting to stop it. Either breaks the rule that a body is never held whole or written in plaintext. So `PushController` is a plain `@RestController`, on the same Tomcat, with Spring Security. The intake type is still chosen at run time, like the others.

**The request.** `POST /intakes/<intake>/items`, over TLS only:
- The body is read from the request's own stream, in landing's chunks, through `PushService`. Multipart is off (`spring.servlet.multipart.enabled: false`) and Tomcat's `maxPostSize` is 0, so neither spools a body to disk; a form or multipart content type gets `415`.
- `Content-Length` is checked if sent: a body shorter or longer than stated is `400`. Chunked bodies are fine.
- `max-item-bytes` (0 = no limit) is checked as the body arrives: `413`.
- `Idempotency-Key`, if sent, is 1 to 255 visible ASCII characters, or `400`.
- `X-Correlation-Id`, if sent, is the producer's own reference (§5.3.8), stored encrypted as the item's original name: 1 to 255 visible ASCII characters, or `400`.
- `Replaces`, if sent, is the ID of an item this intake landed (§5.3.8): `400` if it isn't a UUID, or names an item the ledger doesn't have.
- Every answer has `Cache-Control: no-store`. Any other path or method is refused.

**Authentication** (`PushWebConfiguration`), one of:
- **`oauth2`:** a bearer JWT. Its keys come from `jwk-set-uri`, or from the issuer's metadata if that isn't set, fetched on the first push. Signatures: RS, PS and ES at 256, 384 and 512; never HS or unsigned. The issuer, the audience, a non-blank `sub` and the scope are all required, and with `subject` set (step 8), `sub` must be it. No token is `401`; a valid token without the scope is `403`.
- **`mtls`:** TLS requires a client certificate from `trusted-cas`; a certificate from another CA, or none, fails the handshake. Its subject must be in `subjects`, compared in RFC 2253 canonical form, so case and spacing don't matter; an unlisted subject is `403`. TLS must end at the pod for this (the ingress passes TLS through).

**The sender** is the token's issuer and subject, or the certificate's canonical subject. It is used only to scope the idempotency key, and is hashed with it; it is never stored in plain or logged.

**`PushService`** lands one push at a time, under the writer lock that maintenance also takes:
- **Waiting:** a push waits up to `max-wait` (30s) for the one before it, then gets `503` with `Retry-After` (`retry-after`, 30s) and `push.busy`.
- **Replays:** with an `Idempotency-Key`, the source reference is the hash of the sender and key. A reference already in the ledger gets the first push's receipt again (`push.replayed`) and lands nothing; the same key from another sender is a new push. Without a key, every push is new.
- **Receipt** (`Receipt`): `itemId`, `intake`, `size`, `sha256` and `landedAt`, as JSON, sent only after the item's commit. `landedAt` is to the microsecond, as stored, so a replay gives exactly the same receipt.
- **A push can't resume.** If its body breaks off, is the wrong length or is too large, or storage fails, its checkpoint is cleared at once (`item.abandoned`); the committed chunks stay, without a summary row, until maintenance removes them after `retention.given-up` (§5.3.13). The answer is `400`, `413` or `503`, and `push.broken` or `push.too_large` says which.
- **After the commit,** the ledger entry and the `item.landed` message are written. If either fails, the receipt still holds (the item is committed), and they are finished before the next push lands (`push.finish_deferred`); until they are, pushes get `503`. So an item is never announced behind a newer one.
- **Startup** repairs the ledger, clears an unfinished push and announces the last landed item again, as for the other intakes. A push that arrives before that has run does it first.
- Fatal errors stop the node, as in §5.3.11.

**SHA-256** (decided 2026-11-04, for the receipt of §5.3.8): `ItemLander` hashes every item as it lands it, for every intake, and stores the hex in `landed_items.item_sha256` on the summary row and in `landing_ledger.item_sha256`, beside the new `item_size`. An item resumed after a restart has none, since its first chunks weren't read again; for a push, which never resumes, it is always there. `LandingLedger.find` gives the entry for a source reference.

**Readiness.** The port opens only once the node holds the lease, so a standby isn't sent pushes. There is no HTTP health endpoint yet: use a TCP probe on the push port.

**Settings** (`sdh.landing.http`, checked by `HttpSettings`, whose `toString` hides the key's password):
- `port` (8443), `auth` (`oauth2` or `mtls`), `max-item-bytes` (0), `max-wait` (30s), `retry-after` (30s), `read-timeout` (60s; also the connection timeout), `max-connections` (100), `accept-count` (20), `pushes-per-minute` (600 a sender, `429` past it; 0 for none; revision (gg)).
- `tls`: `certificate` (PEM, with its chain), `private-key` (PEM) and `private-key-password`. Required.
- `oauth2`: `issuer` and `jwk-set-uri` (both `https`), `audience` and `scope`, all but `jwk-set-uri` required; `subject`, the one sender, required with `sdh.results` (§5.3.8).
- `mtls`: `trusted-cas` (PEM) and `subjects` (at least one).
- Secret from the environment: `SDH_LANDING_HTTP_TLS_PRIVATE_KEY_PASSWORD`.

**No PHI in logs:** no body, sender, key or header is logged; events carry the item ID, the intake and byte counts only.

**Not built:** the status endpoint of §5.3.8, and a health endpoint (the TCP probe is enough, since the port opens only on the lease holder).

**Tests:**
- `PushServiceTest`: a landed push and its replays, scoped by sender and across a restart; a body that breaks off after chunks were committed; bodies too large, short or long; a broker outage, during which nothing more lands; an unfinished push cleared at startup; a fatal error.
- `PushOAuth2ApplicationTest` (the whole node, with a JWKS served by the test): a 1.5 MB body streamed in chunks, with its receipt, its `item.landed` and no PHI in the logs; replays scoped by sender; no token, and tokens signed by another key, from another issuer, for another audience, expired or without the scope; too large, cut off, form and bad-key requests; a busy intake.
- `PushMtlsApplicationTest`: a listed client whose subject is written differently, and its replay; an unlisted subject; a certificate from another CA; no certificate.
- `ItemLanderTest` and `LandingLedgerTest`: the SHA-256 (none after a resume) and `find`.

#### 5.3.16 Queue intakes as built (step 6)

`sdh.landing.source.type: queue` makes the node a queue intake, consuming one queue or topic, set in `sdh.landing.broker`. Like a push intake it has no listing and no `path`; the rest of the node is as in §5.3.11. Step 6a built Kafka, Amazon SQS, RabbitMQ and ActiveMQ Artemis; 6b, Google Pub/Sub, Azure Service Bus and Azure Event Hubs.

**Decided 2026-11-04: Camel consumers, with one exception.** Camel is how the other intakes are routed and how the intake type is chosen at run time, so queues use it too, as long as a message can be held until its batch is committed. A throwaway spike against each of the first four brokers settled how; for the other three, the components' source did, and the integration tests check it:

| Broker | Consumer | How a message is held until its batch is landed |
|---|---|---|
| Kafka | `kafka`, with `batching=true`, `allowManualCommit=true`, `autoCommitEnable=false` | each poll is one exchange; it is landed, in batches, and then its offsets are committed with `KafkaManualCommit` |
| SQS | `aws2-sqs`, with `deleteAfterRead=true`, `extendMessageVisibility=true` | each exchange is held open, and completes only when its batch is landed: the message is deleted then, or comes back after its visibility timeout if the exchange fails |
| RabbitMQ | `spring-rabbitmq`, with `acknowledgeMode=MANUAL`, `asyncConsumer=true` | each exchange is held open; once its batch is landed, `basicAck` on the message's channel, or `basicNack` with requeue if not |
| Artemis | the JMS client, `CLIENT_ACKNOWLEDGE`, polled by a Camel timer | once a batch is landed, acknowledging its last message acknowledges them all |
| Pub/Sub | `google-pubsub`, with `ackMode=NONE`, streaming pull | each exchange completes at once, carrying an acknowledgement (`GooglePubsubAcknowledge`) that is used once its batch is landed; the client extends the message's deadline meanwhile, up to `maxAckExtensionPeriod` (1 h) |
| Service Bus | `azure-servicebus`, with `serviceBusReceiveMode=PEEK_LOCK`, `enableDeadLettering=false`, `sessionEnabled=false` | each exchange is held open; Camel completes the message when it completes, and renews its lock every 10 s meanwhile, up to `maxAutoLockRenewDuration` (5 min). Camel turns off the client's own auto-complete |
| Event Hubs | `azure-eventhubs`, with the node's `checkpointStore` and `eventPosition` | each exchange is held open; the checkpoint moves only past completed events |

Artemis is the exception: both of Camel's JMS components acknowledge a message as soon as their listener returns, before it could be landed. `camel-jms` runs on Spring's listener container, which (in Spring 7) treats any acknowledge mode but auto, transacted and dups-ok as client acknowledge, and acknowledges when the listener returns; `camel-sjms` does the same, and has no other mode. Holding the exchange open doesn't help with either. The plain JMS client does what is needed.

**Batches** (in `connector-broker`: `HeldBatches` for the Camel consumers but Kafka, the Kafka processor in `CamelReceiveRoute`, `ArtemisReceiveRoute`; each hands a closed batch to a `BatchHandler`, here `BatchService`):
- A batch closes at `max-messages` (1,000), `max-bytes` (64 MB) or `max-wait` (5 s) after its first message, whichever comes first. A single message larger than `max-bytes` is a batch of its own. Artemis learns a message's size only once it has received it, so its batches can pass `max-bytes` by one message.
- Batches are landed one at a time. While one is landed, a consumer offering more than another batch's worth is held back.
- **A batch that can't be landed** (storage or the landing queue down) is tried again in place, with the backoff of `sdh.retry`, keeping its messages; the consumer is held back meanwhile. Decided 2026-11-04 (step 6b), replacing handing the batch back: each redelivery raises a message's delivery count, and Service Bus and Artemis (10 by default), RabbitMQ 4 quorum queues (20) and Pub/Sub and SQS with a dead-letter policy move a message aside at their limit, so a long outage would have dead-lettered messages. Event Hubs and Kafka need it anyway: a checkpoint or offset can't go back for one batch. On Kafka the batch isn't held: after its pause it is left for the next poll, which brings it again, so the consumer keeps polling and stays in its group (revision (bz); a consumer held longer than `max.poll.interval.ms` leaves its group and its commit fails). A held Service Bus message keeps its lock for `maxAutoLockRenewDuration`; after that it comes again, and is recognised too.
- **When the route stops,** held messages are handed back: as soon as Camel prepares the route for shutdown (`ShutdownPrepared`), so the shutdown doesn't wait out its timeout for exchanges that are only being held. A Kafka or Artemis batch being tried again gives up at the same point: the Kafka poll's offsets aren't committed, and the Artemis connection is dropped, so their messages come again. Service Bus is the exception: Camel closes its receiver first, so its messages can't be abandoned, and come back once their lock expires (`LockDuration`, 1 minute by default).
- **A fatal error** (§5.3.11) stops the node: nothing more is landed, settled or handed back, and the consumer is held back until the node stops, rather than taking and handing back messages until it exits.

**Landing a batch** (`BatchService`, under the writer lock that maintenance also takes):
- The batch is one item of kind `message-batch`: the message bodies one after another, with the message index (§5.3.2) on its summary row. A batch can't resume: a batch that fails part-way has its checkpoint cleared (`item.abandoned`), and its messages come again.
- **One ledger entry per batch,** keyed by `"batch" ‖ 0 ‖ itemId`. A message's ID isn't stored: only its keyed hash, `HMAC(idKey, "sdh-source-ref" ‖ 0 ‖ intake ‖ "message" ‖ 0 ‖ messageId)`, in the message index.
- **Duplicates.** A message whose ID is already in the batch, or was landed within `dedup-window` (1 hour) of the last landed batch, is skipped. The window is measured from the last batch, not from the clock, so a node that was down for a day still recognises what it landed just before. At startup the keys are read back from the summary rows landed in the window before the last batch (`LandedItems.messageKeys`), and are then held in memory, dropping those that fall out of the window. A batch of nothing but duplicates is acknowledged and lands nothing (`batch.skipped`). A redelivery later than the window is landed again.
- **Message IDs:** Kafka, `topic/partition/offset`; SQS and Pub/Sub, the message ID; Service Bus, the sequence number (a producer's `messageId` is optional); Event Hubs, `partition/sequenceNumber`; RabbitMQ, the producer's `message_id`, if set (without one, a message can't be recognised, and is landed again if it comes again); Artemis, `JMSMessageID`. All stay the same when a message is delivered again.
- **After the commit,** the ledger entry and `item.landed` are written. If either fails, the batch is still acknowledged (it is committed), and they are finished before the next batch lands (`batch.finish_deferred` in the log), so no item is announced behind a newer one. Startup repairs the ledger, clears an unfinished batch and announces the last landed item again, as for the other intakes.
- **Artemis message types:** text is landed as UTF-8, bytes as they are. Other types have no byte form: they are landed empty and reported (`message.unsupported_type`); object messages are never deserialised.
- **Broker outages:** Camel's consumers reconnect on their own, except Pub/Sub's on an error it can't retry; how each is watched is under **Broker health** below. The Artemis route reports a lost or refused connection once, as `intake.unreachable` (`NETWORK` or `AUTH`), drops it, which returns any unacknowledged messages, and reconnects with backoff, then reports `intake.reachable`.

**Splitting a batch** (in `connector-core`). `LandedItemSource` carries the message index, and `IngestPipeline` opens such an item with `SplitterRegistry.openMessages`: a `MessageSession` runs the format's splitter over each message on its own, with offsets, resume points and line numbers moved to the message's place in the item. Empty messages are skipped. A message the splitter can't parse, or that holds a record over the size limit, becomes one failed record from that point to the message's end (`SplitRecord.Failure`, with the error code and its offset), stored raw and announced with `record.failed`; the rest of the batch is split as usual and the item completes. So one bad message fails only itself.

**Broker health** (`BrokerWatch` in `connector-broker`, telling the intake's `IntakeHealth` through `BrokerHealth`; decided 2026-11-04 with the user, after a spike). Each queue intake reports `intake.unreachable` once per reason, `intake.reachable` when its broker is back, and the gauges of §5.3.4. The spike cut each Camel consumer's broker off, stalled it, and broke it each broker's own way, through Toxiproxy: every consumer came back on its own, but Camel's health checks said UP throughout, and only SQS told Camel's exception handler. So each broker is watched its own way, preferring a Camel or Spring hook, and otherwise checking through the broker's own client (a fallback, agreed with the user), made from the consumer endpoint's own settings and credentials. No check receives, locks or settles a message.

| Broker | Outage seen by | Back seen by | Reasons |
|---|---|---|---|
| SQS | a poll strategy (`pollStrategy=#sdhIntakePolls`): each failed poll | each completed poll, even an empty one | `AUTH`, `PERMISSION`, `NOT_FOUND`, `NETWORK`; a stalled poll reports nothing, so shows only as a growing `last_poll_age` |
| RabbitMQ | a Spring AMQP connection listener on the node's factory: each failed connection, or one the broker dropped; and a passive declare of each queue, every `check-interval` | each new connection, and the queues found | `AUTH` (a refused login), `NOT_FOUND` (a deleted queue, which the consumer takes up again once it is back), `NETWORK` |
| Kafka | `describeTopics` (or `listTopics` for a pattern) with Kafka's admin client, every `check-interval`; it needs only the Describe permission the consumer has | the topics described | `AUTH`, `PERMISSION`, `NOT_FOUND`, `NETWORK` |
| Pub/Sub | the subscription looked up with the component's own admin client, every `check-interval`; and each subscriber watched (`WatchedPubsubComponent`), since Camel's consumer gives up for good on an error it can't retry, while its route still says it has started | the subscription found; a consumer that gave up is restarted then (`broker.consumer_restarted`) | `AUTH`, `PERMISSION`, `NOT_FOUND`, `NETWORK`. The account needs `pubsub.subscriptions.get`, which `roles/pubsub.subscriber` lacks; without it every check reports `PERMISSION` |
| Service Bus | a peek from the last possible sequence number, by a receiver made as Camel makes the consumer's, every `check-interval`: it needs only Listen, and takes, locks and reads no message | the peek answered | `AUTH`, `NOT_FOUND`, `NETWORK` |
| Event Hubs | the hub's properties, by a consumer client made as Camel makes the consumer's, and the checkpoint container's existence, every `check-interval` | both answered | `AUTH`, `PERMISSION`, `NOT_FOUND` (the hub or the container), `NETWORK` |

A check waits up to 20 s; the next starts `check-interval` after it ends. The Pub/Sub component replaces Camel's, and takes the same `camel.component.google-pubsub.*` settings. Restarting the route hands back held messages, which come again and are recognised by their IDs (§5.3.16), so nothing is lost or landed twice.

**Settings** (`sdh.landing.broker`, checked by `ReceiveSettings` in `connector-broker`, which names them by this prefix in its errors; `BrokerSettings` adds `dedup-window` and the `sdh_replaces` attribute):
- `type`: `kafka`, `sqs`, `rabbitmq`, `artemis`, `pubsub`, `servicebus` or `eventhubs`.
- `uri`: the Camel consumer URI, for all but Artemis. It must use the broker's component. The options above are added, and one set to anything else is refused, since it could acknowledge a message before it is landed. Also added if absent: Kafka `maxPollRecords` and `batchingIntervalMs` from the batch limits, `valueDeserializer` for bytes, and `autoOffsetReset=earliest`; SQS `visibilityTimeout=60`, `maxMessagesPerPoll=10`, `waitTimeSeconds=20`, and `sdh_replaces` in `messageAttributeNames` (added to any names given, unless they are `All`; §5.3.8) (and `pollStrategy=#sdhIntakePolls` is required); RabbitMQ `autoDeclare=false`, `prefetchCount` from `max-messages`, and the node's own connection factory. Kafka needs a `groupId`, and RabbitMQ `queues`. An option holding a password, key, secret, token or JAAS configuration must be a `{{...}}` placeholder; a value is refused. The URI is rebuilt without encoding, so placeholders reach Camel intact.
- `batch.max-messages`, `batch.max-bytes`, `batch.max-wait`, `dedup-window` (1h), and `check-interval` (30s), how often a broker is checked (above).
- `rabbitmq`: `addresses`, `virtual-host` (`/`), `username`, `password`, `ssl` (false; when on, the JVM's trust store and host name checking).
- `artemis`: `broker-url`, `username`, `password`, `queue`.
- **Pub/Sub** options required: `ackMode=NONE`, `synchronousPull=false`, `maxDeliveryAttempts=0` (above 0 Camel nacks at the limit itself, and logs the message ID); added if absent: `maxAckExtensionPeriod=3600`. Credentials: `serviceAccountKey`, or the default Google credentials. The Pub/Sub endpoint, for an emulator or a private endpoint, is a component setting, `camel.component.google-pubsub.endpoint`: the subscriber ignores the URI's `pubsubEndpoint`.
- **Service Bus** options required: `serviceBusReceiveMode=PEEK_LOCK`, `enableDeadLettering=false` (a batch handed back must come again, not be dead-lettered), `sessionEnabled=false` (Camel renews no session locks); `processorClient` is refused, since a client of one's own bypasses the route; `maxAutoLockRenewDuration` is added (300000) and must be positive. Credentials: `connectionString` as a placeholder, or `credentialType=AZURE_IDENTITY` with `fullyQualifiedNamespace`.
- **Event Hubs** options required: `checkpointStore=#sdhIntakeCheckpoints` and `eventPosition=#sdhIntakeEventPositions`, which the node binds; Camel's own `blob*` options are refused. `eventhubs`: `checkpoint-container` (which must exist), and `checkpoint-connection-string` or `checkpoint-endpoint` (with the default Azure credential). The positions are the earliest event for every partition, used only for a partition with no checkpoint, so a new consumer group takes what the hub still holds. The checkpoint is written every 500 events or 5 s, as Camel does by default; after a crash, the events since it come again and are recognised.
- **Secret options** (a name holding `password`, `secret`, `accessKey`, `token`, `jaas` or `connectionString`, in any case) must be a `{{...}}` placeholder or a `#bean` reference.
- Secrets from the environment: `SDH_LANDING_BROKER_RABBITMQ_PASSWORD`, `SDH_LANDING_BROKER_ARTEMIS_PASSWORD`, `SDH_LANDING_BROKER_EVENTHUBS_CHECKPOINT_CONNECTION_STRING`, and the variables the URI's placeholders name. The `toString` of each connection hides its password.

**No PHI in logs:** no body, message ID or key is logged. Events carry the item ID, the intake and counts; Camel's own warning for an exchange that wasn't landed names only Camel's exchange ID.

**Not built:** detecting a stalled SQS poll other than by `last_poll_age`.

**Tests:**
- `BatchServiceTest`: a batch landed as one item with its message index and content; duplicates within a batch, across batches and after a restart; keys forgotten outside the window; a landing queue outage; an unfinished batch cleared at startup; a fatal error; links to replaced messages kept, and malformed or unknown ones ignored.
- `HeldBatchesTest` (`connector-broker`): batches closed by count, bytes and time; a failed batch tried again in place; everything held after a fatal error until the stop; held exchanges released on stop; a broker that settles later (Pub/Sub).
- `ReceiveSettingsTest` (`connector-broker`): the options added for each broker; settings named by their prefix in errors; options that would acknowledge early, secrets written in the URI, Event Hubs `blob*` options, and missing settings, refused; placeholders and bean references kept. `BrokerSettingsTest`: the `sdh_replaces` attribute added, the landing prefix in errors, and a negative `dedup-window` refused.
- `MessageSessionTest`, `ItemLanderTest` and `ItemProcessorTest` (`connector-core`): splitting by message, a resume inside a message, the message index stored and read, and a batch in which one message fails alone.
- `QueueIntakeIT` (`-Pit`; Kafka, ElasticMQ for SQS, RabbitMQ, Artemis, and the Pub/Sub, Service Bus (with SQL Server) and Event Hubs (with Azurite) emulators): a node lands a batch and crashes before acknowledging it; a new node lands all 30 messages exactly once, recognising the redelivered batch, each with the link its `sdh_replaces` header gave. For Event Hubs, two partitions and the node's blob checkpoint store on Azurite.
- `RabbitLandingApplicationIT` (`-Pit`): the whole node on RabbitMQ, from settings to `item.landed`, leaving the queue empty.
- `BrokerWatchTest` and `BrokerChecksTest` (`connector-broker`): each check's answer told to the broker's health; a consumer that gave up restarted once, when its broker answers, and again if the restart fails; what each broker needs bound; each broker's failures read as their reasons.
- `BrokerHealthIT` (`connector-broker`, `-Pit`; the same brokers but Artemis, each behind Toxiproxy): the broker cut off is reported as `NETWORK`, and its return, after which messages arrive; a refused RabbitMQ login (`AUTH`), deleted RabbitMQ and SQS queues and a deleted Pub/Sub subscription (`NOT_FOUND`), each reported and recovered from, the Pub/Sub consumer by a restart.

#### 5.3.17 Buckets as built (step 7a)

`sdh.landing.source.type` `s3`, `azure-blob` or `gcs` makes the node a bucket intake. `S3Source`, `AzureBlobSource` and `GcsSource` share `BucketSource`, which implements `RemoteSource` (§5.3.14), so the node polls a bucket as it does an SFTP server: `RemoteIntakeRoute` on a Camel timer, `RemoteListing`'s rules, the same reasons in `intake.unreachable`, and the same wait after a slow-retry reason.

**Decided 2026-11-04: the SDKs directly, not Camel's components.** Camel's `aws2-s3`, `azure-storage-blob` and `google-storage` consumers download each object whole, can't resume one at an offset, and move or delete it as soon as the exchange completes. Calling the SDKs lets the node resume with a ranged read, set every timeout, make reads and moves conditional on the version listed, and keep keys out of the log. **Decided the same day: listing, not notifications.** The prefix is listed every `poll-interval`. Event notifications (S3 events, Event Grid, Pub/Sub notifications) need more infrastructure on the customer's side and a listing anyway to catch up after an outage; they may be added later as an option.

**Keys and the listing rules.** `path` and `move-to` are absolute and are key prefixes, `/` being the bucket's root: `path: /inbound` reads keys under `inbound/`. `/` in a key separates the names the listing rules see. Without `recursive`, a delimiter listing returns only the keys directly under the prefix. With it, every key under the prefix is listed, and those under a hidden name or the `move-to` prefix are left out, as a walk would leave them. Keys ending in `/` (folder placeholders) are skipped. Markers, the rename suffix and `include` apply as for files (§5.3.14).

**Versions.** An item's version is its modification time in milliseconds and its tag, recorded in the ledger as `<millis>:<tag>` (`ListedItem.versionText`). The tag is the ETag for S3 and Azure, and the generation for GCS. S3 times are kept to the second, because some S3-compatible stores give milliseconds in a listing but seconds in a `HEAD`; Azure gives seconds. The GCS time is when the generation was written, so a change to an object's metadata alone isn't a new version. The tag makes an object written again with the same size in the same second a new version; the time makes one written again with the same bytes (the same ETag) a new version, as a file would be. `Readiness` compares the tag too.

**Ready.** Objects appear whole, so `settle: 0s` is enough unless the producer writes several objects that belong together; `ready: marker` works as for files.

**Reads** are ranged and conditional: S3 `GetObject` with `If-Match` and `Range`, Azure `openInputStream` with a range and `If-Match`, GCS a reader on the generation listed, seeked to the offset. GCS looks the object up first, since its reader fails only once read. A missing or changed object is `ItemChangedException`; a read that fails part way is `NETWORK`, and the item resumes from its checkpoint at the next poll. At an offset equal to the size, nothing is read; the object is only checked. An S3 read closed before its end is aborted, rather than read to the end to keep the connection.

**`after`** (read-write only; the object is checked against the version listed first, and left if it has gone or changed):
- `delete`: S3 deletes unconditionally, because not every S3-compatible store takes a conditional delete; Azure deletes with `If-Match` (and the blob's snapshots); GCS with the generation.
- `move` and `rename`: a copy, then the delete. The copy is conditional on the tag, and goes to the target key or the first of `.1`, `.2` … that is free. S3 copies objects over 5 GiB in 512 MiB parts, aborting the upload on failure. Azure copies within the account (`beginCopy`, `If-None-Match: *` on the target) and waits up to an hour. GCS copies the generation, with `doesNotExist` on the target.
- Markers are deleted with their item. The write probe puts and deletes an empty hidden object under `path`, and under `move-to` for `move`.

**Credentials:**
- **S3:** `access-key-id` with `secret-access-key`, or the SDK's default chain (environment, profile, web identity, container and instance roles), or none with `anonymous`. `region` defaults to the environment's, or `us-east-1` with an `endpoint`. `path-style-access` for most S3-compatible stores. With an `endpoint`, the SDK's request checksums are sent only when required, since some S3-compatible stores refuse them.
- **Azure:** `connection-string`, or `endpoint` (the account's blob endpoint) with the default Azure credential (environment, workload identity, managed identity, Azure CLI), or `endpoint` with `anonymous` for a public container.
- **GCS:** Google's application default credentials, or none with `anonymous`; `project-id` and `endpoint` (for an emulator) are optional.

**Timeouts:** `connect-timeout` (15s) and `read-timeout` (60s): the Apache client's connection and socket timeouts for S3, the JDK client's connect, response, read and write timeouts for Azure, and the HTTP transport's connect and read timeouts for GCS.

**Errors** map to reasons: HTTP 401, and S3 codes such as `InvalidAccessKeyId` and `SignatureDoesNotMatch`, and Azure `AuthenticationFailed` and credential failures, are `AUTH`; other 403s are `PERMISSION`; 404 (no bucket or container) is `NOT_FOUND`; anything else is `NETWORK`. Azurite answers a wrong key with `AuthorizationFailure`, which on Azure itself means a firewall or network rule, so it is `PERMISSION`.

**No PHI in logs:** keys are never logged or put in a message. Azure's HTTP logging is set to `NONE` in code, so `AZURE_HTTP_LOG_DETAIL_LEVEL` can't turn it on. `IntakeUnavailableException` keeps only the cause's class name.

**Settings** (`sdh.landing.source.bucket`, checked by `BucketSettings`, whose `toString` hides secrets): `name` (the bucket or container), `endpoint`, `region` (S3 only), `path-style-access` (false), `access-key-id` and `secret-access-key` (S3 only), `connection-string` (Azure only), `project-id` (GCS only), `anonymous` (false), `connect-timeout` (15s), `read-timeout` (60s). A setting for another store is refused. Secrets from the environment: `SDH_LANDING_SOURCE_BUCKET_SECRET_ACCESS_KEY`, `SDH_LANDING_SOURCE_BUCKET_CONNECTION_STRING`, or the SDKs' own variables.

**Claims** (§9.5): a read-write bucket is claimed by the object `.sdh-owner` under `path`, written only if there is none: S3 with `If-None-Match: *` (a 412 or 409 means another writer won), Azure with `overwrite=false` (409), GCS with `doesNotExist` (412). An S3-compatible store that ignores the condition overwrites instead, and the node that lost stops at its next check.

**Not built:** event notifications; conditional deletes on S3; S3 object versions (a versioned bucket is read at its latest versions, and a delete leaves a delete marker); Azure copies between accounts.

**Tests:**
- `BucketSourceTest` (a bucket in memory): the listing rules flat and deep; reads from an offset and at the end; a changed object refused; `move` to a free key with its marker, and left alone if changed; `rename` and `delete`; the probe, refused and unreachable; failures and broken reads; a claim made, refused to another node, made again once deleted, and none for a read-only bucket.
- `BucketSettingsTest`: each type, a relative path, a missing name, S3 key pairs, `anonymous` with a key, Azure's one-of rule, settings for another store refused, the endpoint checked, secrets hidden. `ReadinessTest`: a new tag starts the wait again.
- `BucketIntakeIT` (`-Pit`; SeaweedFS behind Toxiproxy, Azurite and fake-gcs-server): on each store, list, read from an offset and move, with the probe leaving nothing; rename to a free key; a changed object refused and left; a missing bucket `NOT_FOUND`; wrong credentials (S3 and Azure); the bucket claimed by a conditional write, a second write refused, another node refused, and the claim not listed. On S3, a cut connection then a resume, and a stall that fails within 20 s.
- `BucketLandingApplicationIT` (`-Pit`): the whole node on SeaweedFS: objects landed as kind `object`, announced and deleted, keys outside the prefix left, and the bucket claimed; the store paused, reported unreachable, and resumed; no key in the log.

#### 5.3.18 Iceberg tables as built (step 7b)

`sdh.landing.source.type: iceberg` makes the node a table intake. `IcebergTableSource` implements `RemoteSource` (§5.3.14), so it is polled every `poll-interval` by `RemoteIntakeRoute`, reports `intake.unreachable` with the same reasons, and waits `auth-retry-interval` after a slow-retry reason. The source is always `read-only`, with no `after`, `settle` or marker: a committed snapshot is complete, and a table's files are never changed.

**Decided 2026-11-04: land the files, split by row.** Each data file is landed as it is, so the landed copy is the original, and its digest matches the producer's file. The splitter's `parquet` format (§6.2) makes one JSON record per row, so a table's rows are mapped like any other record format. **Decided the same day: all current rows, then appends.** With `start: earliest` (the default), the first start lands every data file of the current snapshot (a backfill), then follows appends. With `start: latest`, the first start only notes the current snapshot. A table with no snapshot at the first start is followed from its first append, either way.

**Following the table.** The intake keeps a mark: the snapshot it has landed everything up to, and whether it is still in the backfill. At each poll it refreshes the table and walks the current snapshot's ancestry back to the mark. Each snapshot in between is a step, oldest first:
- `append`: its added data files are items, in location order; its summary property `sdh.replaces` names the item they replace (§5.3.8);
- `replace` (a compaction): passed over, as it only rewrites rows already landed;
- `overwrite` or `delete`: `intake.table_rewrite` (with the operation as `reason`), and nothing landed.

The mark moves past a step once all its items are landed (`afterLanding`, which the node also calls for an item the ledger already has), and is saved in the ledger table's property `sdh.landing.table.<intake>`: the snapshot ID and the backfill flag, MAC'd with the record-ID key like every checkpoint, committed through the lease's fence (`TableProgress`). A commit that changes only a property still makes a snapshot of the ledger. The mark matters because the ledger alone can't tell a compacted file from new data: after the snapshots before a compaction expire, its new files would look like appends.

**Ledger keys.** An item's reference is the data file's location, its size the file's, and its version `0:<table UUID>` (data files never change; the UUID tells a table recreated at the same location apart). Items are kind `table-file`. A file is read through the table's own `FileIO`, seeked to the item's checkpoint, so a broken read resumes where it stopped.

**History.**
- **Expired:** if the mark's snapshot has expired, or isn't an ancestor of the current one (the table was rolled back past it and written again), `intake.table_history_lost` is reported and every snapshot still in the ancestry is followed; the ledger keeps a file landed before from being landed again, but appends between the mark and the oldest snapshot kept are lost. A backfill whose snapshot has expired starts again from the current one. Producers should keep snapshots longer than the node can be down.
- **Rolled back** to a snapshot at or before the mark: nothing is landed until the table moves on.
- **A data file gone** before it is landed (deleted after its snapshot expired) is `intake.table_file_missing`, given up as `item.changed` (§5.3.11), and passed over, so the mark can move.

**Skipped files** (`intake.table_file_skipped`, `reason`): `FORMAT` (Avro or ORC data files, which the splitter can't read), `ENCRYPTED` (Iceberg's own encryption: the file isn't Parquet without its key), and, in a backfill, `DELETES` (a file with row-level deletes, whose bytes hold rows that are gone). Each event has `intake` and `snapshot_id`, and is reported once per snapshot and reason. No location, file name or row is logged.

**The catalog** is the source table's own (`sdh.landing.source.table.catalog`, passed to `CatalogUtil.buildIcebergCatalog` unchanged), loaded on first use and again after a failure, separate from the landing catalog. Its errors map to reasons: `NotAuthorizedException` is `AUTH`, `ForbiddenException` `PERMISSION`, a missing table or namespace `NOT_FOUND`, anything else `NETWORK`.

**Settings** (`sdh.landing.source.table`, checked by `TableSettings`, whose `toString` hides the catalog): `catalog` (required, with `type` or `catalog-impl`), `catalog-name` (`source`), `identifier` (required, `namespace.table`), `start` (`earliest` or `latest`). `access` must be `read-only`.

**Not built:** landing a file that has row-level deletes, and the rows an overwrite adds (both would need rows rather than files); branches other than `main`; Avro and ORC data files.

**Tests:**
- `IcebergTableSourceTest` (a JDBC catalog on embedded Postgres, files in memory): a backfill then appends, with the mark moving only once a snapshot's files are landed, and a compaction passed over; `latest`; an empty table followed from its first append; an overwrite reported and passed over; a restart carrying on from the mark; a rollback; a read from an offset; a missing file passed over; an Avro file skipped; a missing table `NOT_FOUND`; an append's `sdh.replaces` given for each of its files, and none for a backfill.
- `TableSettingsTest`: an iceberg source, read-only only, each setting checked, secrets hidden.
- `ParquetSplitterTest` (§6.2).
- `IcebergLandingApplicationTest`: the whole node on a table: the backfill, appends, an overwrite reported, the mark on the ledger, no file name in the log.

## 6. Splitting

### 6.1 SPI

Package `com.sdh.healthcare.connector.core.split`; built-ins in `split.builtin`.

```java
public interface RecordSplitter {
    String format();                                  // e.g. "ccda"
    default void validate(SplitConfig cfg) {}         // called at startup: bad config fails the service, not a file
    SplitSession open(SeekableByteSource src, ResumePoint from, SplitConfig cfg) throws IOException, SplitException;
}
public interface SplitSession extends AutoCloseable {
    Optional<SplitRecord> next() throws IOException, SplitException;
}
record SplitRecord(long sourceOffset, long sourceLength, List<Part> parts, ResumePoint resume, RecordOrigin origin)  // Part = Literal(bytes) | SourceRange(offset, length)
record ResumePoint(long offset, List<Long> context)
```

- **Byte ranges:** a record is a list of **parts**: source byte ranges plus small synthesised literals (a CSV header, an X12 envelope, an XML declaration or a rewritten root start tag) that make it self-contained. Splitters never hold record bytes in memory; `SplitRecord.open(src)` streams the plaintext. Records are capped by `max-record-bytes`.
- **Resume:** every record carries the `ResumePoint` after it, and `open` must accept `ResumePoint.START` or any of these and produce exactly the records that followed. `context` holds **source offsets only** of structures the splitter re-reads on resume: the enclosing ISA and GS segments for X12, and the open ancestor start tags for XML (for in-scope namespaces). Offsets carry no PHI, so the resume point can live in the checkpoint (§9.1). File-start context (CSV header, XML declaration, FHIR array-or-stream) is re-read from offset 0.
- **Order:** each resume point must be after the one before: a later offset, or the same offset with a later context (`ResumePoint.isAfter`), so the Parquet splitter's rows within a row group share its offset.
- **Limits:** `SplitterRegistry.open(format, src, from, nextSeq, cfg)` wraps the session and enforces §6.3, counting records from `nextSeq` so the per-file count survives a resume. Splitters also stop scanning early once a record passes `max-record-bytes`.
- **Errors:** `SplitException` carries only an `ErrorCode` and a byte offset. Codes: `PARSE_UNTERMINATED_QUOTE`, `PARSE_CSV_COLUMNS`, `PARSE_UNBALANCED_ELEMENT`, `PARSE_XML_MALFORMED`, `PARSE_XML_UNSUPPORTED_ENCODING`, `PARSE_X12_INVALID_ENVELOPE`, `PARSE_X12_UNBALANCED`, `PARSE_X12_CONTROL_MISMATCH`, `PARSE_X12_UNEXPECTED_SEGMENT`, `PARSE_JSON_MALFORMED`, `PARSE_FHIR_UNEXPECTED_RESOURCE`, `PARSE_PARQUET_MALFORMED`, `PARSE_PARQUET_UNSUPPORTED_TYPE`, `RESUME_INVALID`, `LIMIT_*`, and for an item without records `SPLIT_EMPTY` and `SPLIT_NO_RECORDS` ([STAGES.md](STAGES.md) §16).
- **Plug-ins:** new formats are discovered via `ServiceLoader` (proprietary formats can be dropped in as a jar).
- **Origin (lines and columns):** splitters deal in bytes. The pipeline gives each record its `RecordOrigin` as it comes from the splitter (`RecordOrigins`): where its first source range starts in the record (after any literal the splitter added, such as the XML declaration: usually line 2) and where it starts in the file. It counts the file's lines once, on from the last record, a 64 KiB block at a time; a background thread (`sdh-lines`) counts ahead and leaves a mark every block, so the split thread counts only from the last mark before a record (§13.1). Lines end at LF, CRLF or CR and columns are UTF-8 characters, as XML counts them (`LineCounter`); in a single-byte character set other than ASCII, a column after a byte from 0x80 to 0xBF can be early. A splitter of a binary format sets the origin itself and `RecordOrigins` keeps it (Parquet: line = the row's number in the file, from 1; column 1); lines are counted only if a record comes without one.

### 6.2 Built-in splitters

The format and boundary are both set at run time.

| `format` | Default boundary | Behaviour |
|---|---|---|
| `ccda` / `xml` | `ccda`: element `ClinicalDocument`, ns `urn:hl7-org:v3`. `xml`: boundary required, `namespace` defaults to `*` (any) | Byte-level streaming XML tokenizer that ignores comments, CDATA, processing instructions and DOCTYPE. A record runs from the boundary start tag to its matching end tag; a nested boundary element stays inside the outer record. Namespace declarations in scope from ancestor elements are copied onto the record's root element, and the file's XML declaration is prepended, so every record is a valid standalone document. End tags are checked against start tags. Input must be ASCII-compatible (UTF-8, ISO-8859-x); UTF-16 fails with `PARSE_XML_UNSUPPORTED_ENCODING`. Entities from a DOCTYPE internal subset are not carried into records. |
| `x12` | segment `ST` (also `GS` or `ISA`) | Delimiters are read from each ISA segment. `ST`: each record is `ISA + GS + ST…SE + GE + IEA`, with GE01 and IEA01 rewritten to 1. `GS`: `ISA + GS…GE + IEA`, IEA01 = 1. `ISA`: the interchange unchanged. A TA1 between ISA and GS becomes `ISA + TA1 + IEA` (IEA01 = 0), so nothing is dropped. Control numbers ST02/SE02, GS06/GE02 and ISA13/IEA02 are checked. BIN segments are not supported. |
| `fhir` | `Bundle` (`*` = any `resourceType`) | Byte-level structural JSON scanner (strings, escapes, bracket nesting) that checks each top-level object's `resourceType`. Jackson was dropped because it can't restart mid-array at a byte offset; full JSON validation is left downstream. Accepts a single resource, a JSON array, or NDJSON / whitespace-separated objects. Optional `fhir.ndjson-group-size` = N groups N resources per record (boundary then defaults to `*`); grouped array records are wrapped in `[ ]`. |
| `edifact` | message `UNH` (also `UNG` or `UNB`) | Delimiters come from each interchange's `UNA` service string advice, or the ISO 9735 defaults; the release character is honoured. `UNH`: each record is `[UNA] UNB [UNG] UNH…UNT [UNE] UNZ`, with the UNE and UNZ counts rewritten to 1. `UNG`: one functional group per record; messages outside a group are one record each. `UNB`: the interchange unchanged. Control references UNH/UNT, UNG/UNE and UNB/UNZ are checked; segment counts aren't. |
| `csv` | record | RFC 4180 record boundary (newlines inside quotes are respected). `csv.header=true` prepends the first record to every record; `csv.delimiter` (default `,`). `csv.columns` refuses a file with any other header, whole (`PARSE_CSV_COLUMNS`; (ls)). Blank lines (only spaces, tabs and CR) are skipped, unless they hold the delimiter. Content is otherwise not interpreted. |
| `parquet` | row | One record per row: the row as JSON (`parquet-row/1`, §6.4), made by the splitter with Iceberg's Parquet reader, so `sourceOffset` is the row group's start and `sourceLength` is 0. The schema comes from the file's footer; a file without Iceberg field IDs is given them by position. A resume point is the row group's start and the rows done in it. Rows are read a row group at a time, so memory is about one row group's column chunks. A file that can't be read is `PARSE_PARQUET_MALFORMED`; a variant, geometry or geography column anywhere in the schema is `PARSE_PARQUET_UNSUPPORTED_TYPE`, checked before any row. |
| `delimited` | regex (`delimited.pattern`, or `delimited.literal=true`) | Generic fallback for proprietary formats. `mode = START \| END \| SEPARATOR` controls whether a matching line begins a record, ends one, or is dropped. Each line is decoded (`delimited.charset`, default UTF-8) and tested with `find()` on its first `delimited.match-window` bytes (default 4096). Blank lines never start a record. In START mode, lines before the first match form their own record. |

### 6.3 Limits

These are configurable per format. A violation fails the file with error code `LIMIT_*`.

| Limit | Default |
|---|---|
| `max-item-bytes` | csv 10 GiB; others 1 TiB |
| `max-record-bytes` | 512 MiB (well under Parquet's 2 GiB value limit) |
| `max-records-per-item` | unlimited |

**Nesting (XML formats):** a boundary element may be nested at most 128 elements deep (`XmlSplitter.MAX_DEPTH`), and each ancestor's start tag may be at most 1 MiB. Every open ancestor is held in memory and its offset saved in each resume point, so a file of nested wrappers would otherwise grow both without limit. Deeper nesting is `PARSE_XML_MALFORMED`; a larger ancestor tag is `LIMIT_RECORD_SIZE`, since a resume couldn't re-read it. Real documents nest their boundary one to three deep. FHIR is limited to 4,096 levels of JSON nesting in the same way.

An item over `max-item-bytes` fails as a whole before any record is split (`item.failing`, `LIMIT_ITEM_SIZE`, stage `intake`): no split checkpoint is started and nothing is written to `split_records`. It stays in landing as it landed. (Before landing, the file connector moved such a file to an encrypted local `failed/` directory; that is gone.)

**A large CSV against as many C-CDA documents** (revision (hq), from reading the code and the measurements; no large file has been run). A CSV row is a record, as a C-CDA document is, so the question is whether a file of N rows costs more than N documents. Mostly it costs the same or less; three things differ.

**The same or cheaper, record for record:**

- **Landing:** one item, against N. N documents are N ledger entries, summary rows and `item.landed` messages; the file is one of each, streamed in 8 MiB encrypted chunks, committed every 512 MB, its memory flat.
- **Split:** cheaper. A document pays an item's own steps (about 20 Postgres transactions and an Iceberg commit); a file pays them once. Locally, items of one record split at about 470 records a second, items of 1,000 rows and more at 17,000 to 23,000 (PERFORMANCE.md §13). Split reads in constant memory (at most 64 MiB of chunks) and resumes at its last committed row.
- **Convert and transform:** record messages are keyed by record ID, so a file's records spread over the partitions and pods as documents do (STAGES.md §4). On AWS, CSV rows went through at 120 to 130 records a second, against C-CDA's 46 to 57 documents (PERFORMANCE.md §13.2); a row is smaller to convert. Transform kept the rows as they came there (no CSV map), so a mapped CSV is not yet measured.
- **Kafka and storage:** a message per record per stage either way, and no item messages per row. Storage follows the bytes, a copy a layer; with `csv.header` every record holds the header again before its row, so a header as long as a row about doubles `split_records`.

**What differs:**

1. **One pod splits the whole file.** N documents are split by every split pod at once; a file, by one, at about 1,800 records a second a core (sealing each message, PERFORMANCE.md §13; a split pod has 1.1 cores). That is still faster than the stages after take records, so it doesn't slow the file overall. But the split consumer's `maxPollIntervalMs` is 30 minutes: an item taking longer is moved to another pod, which waits for its lease, and its partition waits with it (STAGES.md §10). Nothing is lost or split twice. **So an item should split within 30 minutes: about 3 million rows (about 600 MB at 200-byte rows) at today's pod size.** This is the one limit that N documents don't have.
2. **The item is the unit of completion.** The file completes, and its producer gets a result, only when every row has; one failed row leaves the whole file open for an operator. A reprocess or correction of the item as a whole is of the whole file. N documents complete and fail one by one.
3. **A push can't resume** (§5.3.15). One that breaks off is sent again from its start, so a push of gigabytes is fragile where N small pushes aren't; file, SFTP, SMB and bucket intakes resume. The sandbox and AWS deployments set `max-item-bytes` to 100 MiB on push and the S3 intake (0, no limit, in the code); the splitter's CSV default is 10 GiB.

A file also arrives as a burst, its records reaching convert at split's pace rather than as documents are sent; that is as many documents sent at once, which KEDA scales for. What would remove the differences, none built: a Kafka consumer of split's own that keeps polling while an item is split (1); several rows a record, N rows or `group-by` (EVENTS-AND-GROUPING-FUTURE-WORK.md §5.1), which also divides every per-record cost; then a larger `max-item-bytes` on file and bucket intakes. To be measured: a CSV of millions of rows on AWS, with a CSV map in transform (the largest run had 10,000 rows an item, PERFORMANCE.md §13.2), and Postgres under it (KNOWN-GAPS.md §5).

**Large files should be sent in chunks** (the user, 2026-12-04). A failure after landing doesn't land the file again: an interrupted split resumes at its last committed row, a failed row is corrected or retried as a record of its own (STAGES.md §15.4, §15.6c), and file, SFTP, SMB and bucket intakes resume an interrupted landing. Only a push that breaks off is sent again whole. So what a large file meets is the three differences above, and a producer who cuts it into chunks removes all three, with no change here: each chunk is an item, split by any pod and within the poll interval, completing and failing on its own, and a broken push sends one chunk again. What the producer is told:

- **Every chunk repeats the header row**, with `csv.header` on, since each is split alone.
- **Cut only between rows,** never inside a quoted field that holds a newline (§6.2: the splitter respects them, so a cut there leaves both chunks with a broken row).
- **Size chunks well under both limits:** about 100,000 to 1 million rows, far within split's 30 minutes and, at usual row widths, under 100 MiB for push.
- **Keep a group in one chunk,** if `group-by` is built (EVENTS-AND-GROUPING-FUTURE-WORK.md §5.1).
- **Tie the chunks together in their names** (`feed-20261204-0003-of-0040.csv`, say). Nothing here links an item to others or says when all of a file's chunks are done; the producer follows each chunk's own result.
- **Send a chunk again only if it is to be processed again.** An intake skips a file it has seen with the same reference, size and time (§5.3.3), but one sent again under a new name, or pushed again, is processed in full at every stage, named `sameAs` the earlier item (STAGES.md §15.5a): gold holds its rows twice, flagged, and readers skip the copy. A resend costs one chunk, not the file.

### 6.4 Conversion to JSON (built)

After splitting, each record is converted to JSON and the JSON is what is stored, encrypted and announced. Converters are found by format (`RecordConverter`, loaded with `ServiceLoader` like the splitters) and run on the encrypt worker pool. `sdh.split.convert: false` turns conversion off.

| Format | Mapping | JSON |
|---|---|---|
| `csv` | `csv-row/2` | The record's fields by position, and where each starts in the record: `{"fields":["1","Doe, Jane","","two\nlines"],"#line":[1,1,1,1],"#col":[1,3,14,15]}`. RFC 4180 quoting; values kept exactly (no trimming, no type inference, empty is `""`). With `csv.header=true` the header is dropped from the fields and counted in the lines. `csv-row/1`, the fields alone as an array, was made until revision (io) |
| `ccda` | `ccda/2` | Google Healthcare Data Harmonization XmlToJson style, with element positions (below) |
| `x12` | `x12/1` | `{"format":"X12","segments":[{"segment_id":"NM1","elements":["41","2","SAMPLE CLINIC","","",…]}]}`. Every segment, envelopes too; empty elements and spaces kept so positions are stable; composites stay one string (`"HC:99213:25"`) |
| `edifact` | `edifact/1` | `{"format":"EDIFACT","segments":[{"segment_id":"DTM","elements":[["137","20261028","102"]]}]}`. Each element is its list of components; release characters applied; empty elements and components kept. The character set comes from UNB S001 (UNOA/UNOB ASCII, UNOC–UNOK ISO 8859, UNOW/UNOY UTF-8) |
| `parquet` | `parquet-row/1` | `{"id":1,"name":"Doe","tags":["a"]}`: an object of the row's columns by name, in schema order, nulls kept. Booleans and whole numbers are JSON literals; floats are literals, with `NaN` and the infinities as strings; decimals strings (`toPlainString`); dates, times and timestamps ISO-8601 strings, a timestamp with zone in UTC (`Z`); UUIDs strings; binary base64; structs objects; lists arrays; maps with string keys objects, other maps arrays of `{"key","value"}`. The splitter writes it, so the converter passes it on (`ParquetConverter`) |
| `fhir`, `xml`, `delimited` | — | Stored as split: FHIR is already JSON; the others have no agreed mapping |

The X12 and EDIFACT shape follows common EDI-to-JSON converters (hub.actionedi.com). Those converters drop empty elements, delete spaces inside values and mishandle the EDIFACT release character, which would break mapping by position, so we don't follow them there.

**C-CDA, following Google's XmlToJson.** Google's tool binds the document to the CDA schema and writes it as nested JSON. Ours follows the same rules with a model generated from HL7's CDA R2 + SDTC schemas (`scripts/cda-model/generate_cda_model.py`, pinned to HL7/CDA-core-2.0 at `e922fc3`; output `cda-r2-sdtc.model`, with 234 types and 1,098 child elements):
- **Keys:** `{"ClinicalDocument": {…}}`; each element becomes a key with its local name, and each attribute a key with its name.
- **Arrays come from the schema:** an element the schema lets repeat (`id`, `name`, `given`, `entry`, `tr`, `td`…) is always an array, even with one occurrence; others are single values.
- **`xsi:type`** becomes `"type"` and selects the type used for the children.
- **Text:** an element with only text becomes a string, kept exactly. With attributes or child elements, the text goes under `"value"`: an array of text parts for mixed types (narrative, ED, names), otherwise a string. Whitespace-only text between child elements is dropped.
- **Typed attributes:** schema boolean attributes (`negationInd`, `inversionInd`, BL `value`) are JSON booleans, and integer ones (INT `value`, `qty`) JSON numbers. Everything else is a string; a value that isn't valid for its type stays a string.

**Where we deliberately differ from Google's tool**, so nothing is lost:
- **`nullFlavor` is kept.** Google deletes it.
- **Empty elements are kept.** An empty `<td/>` is `""`, so table cell positions stay stable; Google drops it.
- **Unknown elements and attributes are kept**, unknown elements as arrays. Google's schema binding drops them.
- **SDTC extensions keep their prefix** (`"sdtc:raceCode"`), as they sit beside CDA elements of the same name.
- **Keys come in document order**, so the output is deterministic.
- **Not data, so left out:** `xmlns` declarations and `xsi:schemaLocation`.
- **Element positions (`ccda/2`):** every element written as an object starts with `"#line"` and `"#col"`: the line and column (from 1, in characters) of its start tag's `<` in the record. No XML name starts with `#`, so they never clash with an attribute or child. An element written as a string, or as an empty `{}` (which a mapping reads as absent), has none; its parent's is the nearest. They add about 39% to the JSON. Positions are in the record, so the same record gives the same JSON in any file; the record's origin (§6.1) turns them into file positions.

As in Google's output, mixed content loses the interleaving of text and child elements: text parts are listed under `"value"`, child elements under their own keys.

**Who reads it.** The US Core 6.1 C-CDA mapping (`ccda-us-core-6.1` in the `mapping` repository) reads `ccda/2` as stored; it is not reshaped for the mapping, since the stored records are the durable record, read by other consumers and used for remediation. It passes elements to the Whistle runtime's `check::at`, so each issue it reports gives the element's line and column, or its nearest present parent's. Google's own Whistle C-CDA mappings read the same style and ignore the position keys. The keys make two copies of the same element differ, so a consumer that compares or hashes elements by content must leave them out: the mapping makes ids for elements with no identifier from `check::withoutLocations(element)`, so its resources and their ids are the same as from `ccda/1`. The mapping also reads `ccda/1` records stored before this change; their issues have no line and column. A change to the converter's output is a change to the mapping's input: it needs a new mapping version (§8.2, §10.1).

**The parser is always Woodstox,** chosen by name (`WstxInputFactory`), not found on the class path. The command-line tools bundle the converter without the connector's other dependencies, and found the JDK's parser instead, which reports where a start tag ends rather than where it starts; with Woodstox everywhere, a document gives the same JSON and the same positions in the connector and in `ccda-quickrun`. A parse error's line and column are turned into the byte position a `ConversionException` gives (they were a character count, wrong after non-ASCII text).

**Checks:**
- `CcdaConverterTest` converts Google's published Synthea inputs and compares the result with Google's expected JSON, after applying Google's two deletions. One pair always runs; all 13 run with `-Dccda.google.dir`, and all match.
- `CcdaSamplesTest` converts four real-world documents (USCDI v3 samples, a master CCD, and a de-identified Epic inpatient CCD) and checks that every attribute value and every piece of text in the XML appears in the JSON.
- DTDs and external entities are refused.
- An undeclared entity (such as `&nbsp;`) is `CONVERT_XML_MALFORMED`. Woodstox reports some errors only when the text is read, as an unchecked `WstxLazyException`; the converter treats that like any other XML error. Before this fix, found by the demo (§15.3), such a document failed its whole file with `STORAGE_FAILED` instead of being stored unconverted (`CcdaConverterTest.undeclaredEntityIsAConversionFailure`).

**Failures stay with the record, not the file.** A record that can't be converted is stored in its original form (as split), in the same `records` table and commit, with `error_code` set. It is announced with `record.failed` (§10.1), and the file carries on and completes. Codes:
- `CONVERT_CSV_FIELD_COUNT`: the record's field count differs from the header's;
- `CONVERT_CSV_MALFORMED`: text after a closing quote;
- `CONVERT_INVALID_ENCODING`: bytes that aren't valid UTF-8, or not valid in the declared EDIFACT character set;
- `CONVERT_EDIFACT_CHARSET`: an unsupported syntax identifier;
- `CONVERT_X12_MALFORMED`, `CONVERT_EDIFACT_MALFORMED`, `CONVERT_XML_MALFORMED`;
- `CONVERT_TOO_LARGE`: over `split.convert-max-bytes`, 64 MiB by default; converting needs the whole record in memory (see below);
- `CONVERT_SKIPPED`: the connector stopped twice in a row while the record's batch was uncommitted, so the whole batch was stored unconverted (§9.2);
- `CONVERT_FAILED`: the converter threw an exception it doesn't use for problems with the record, which means a bug in the converter. Only the exception's class name is logged (`convert.unexpected`), as its message could quote the record.

Each failure gets a `sdh.audit.record.failed` event (file ID, seq, source offset, byte position within the record, code), emitted once its batch commits, and the `sdh.records.failed` metric. Its place in the file, as a line and column, is stored (`error_line`, `error_column`) and sent with `record.failed` (`errorLine`, `errorColumn`): the byte position's line and column in the record, moved by the record's origin. A record stored unconverted for its size or a restart (`CONVERT_TOO_LARGE`, `CONVERT_SKIPPED`), or after a converter bug (`CONVERT_FAILED`), has none. Errors in splitting itself, such as an unterminated quote or broken XML, still fail the whole file (§11), because the file can't be divided into records.

**Lineage:** `source_offset`/`source_length` (and the message's `sourceOffset`/`sourceLength`) always locate the record in the original, unsplit file, converted or not, and its origin (§6.1) does so in lines and columns. Remediation (review, correction, resubmission) is a later piece of work with its own console; failed records can already be found with `error_code IS NOT NULL` and read with `connector-queue-reader`.

**Memory and speed:**
- Single-chunk records (up to 8 MiB) are converted on the worker pool.
- Larger ones are converted on the writer thread, one at a time, and JSON over one chunk is chunked as usual.
- **Peak heap per conversion,** measured on 64 MB records, the record included:

  | Converter | Heap | × record | JSON size |
  |---|---|---|---|
  | C-CDA, structured entries | 169–229 MiB | 2.8–3.7 (4.0 at 16 MB) | 0.55–0.9 × |
  | C-CDA, mostly a base64 file | 247 MiB | 3.8 | about the same |
  | X12 | 224 MiB | 3.5 | 2.4 × |
  | EDIFACT | 256 MiB | 4 | 2.6 × |
  | CSV | 160 MiB | 2.5 | about the same |

  C-CDA's figure depends on how many elements a document has, not only its size: it holds the document as a tree before writing the JSON, about 40 bytes per element plus its attributes and text (the structured rows are the master CCD and Epic inpatient test documents, their bodies repeated). Repeated attribute values are shared, and real documents repeat 72–82% of them; with none shared, the structured figure is at most about 5.5, which `memoryFactor` (6) covers. The element positions of `ccda/2` (revision ao) added 6–11% (the Epic document: 206 to 229 MiB). Writing the JSON while reading would bring a structured document down to about 110–150 MiB and a base64 one to about 200, but it isn't planned: large documents are usually embedded files, where it saves about 20%, and mapping a C-CDA document needs about 12 times its size anyway.

  None decodes a whole record into a string. CSV, X12 and EDIFACT write the JSON from the record's bytes (UTF-8 is copied as it is, escaping only what JSON requires; EDIFACT decodes one component at a time). C-CDA keeps long text in the pieces the parser delivers. From 1 MiB, the JSON is written twice, counting first, so it is held once, in an array of exactly its size (`JsonWriter.build`).
- **Conversion budget:** conversions running at once share `split.convert-memory` (default 40% of the maximum heap). Each converter states its peak as a multiple of the record's size (`RecordConverter.memoryFactor`: the figures above, rounded up), and a worker takes that much before reading and converting a record, and gives it back once the record is ready to write. A record that doesn't fit waits, first come, first served; one bigger than the whole budget runs alone. Small records need next to nothing, so only large ones ever wait.
- Conversion costs 4–15% of throughput: least for CSV, where message sealing dominates, most for C-CDA (§13.1).

## 7. Encryption and identifiers

### 7.1 Keys

| Key | Type | Held by | Used for |
|---|---|---|---|
| Records KEK | AES-256 or RSA/EC wrap key | KMS or local keystore | wrapping batch data keys for `records` |
| Source-files KEK | separate key | KMS or local keystore | `source_files` table |
| Failed-files KEK | separate key | KMS or local keystore | `failed_files` table |
| ID key | 256-bit HMAC secret | generated at first start, stored **wrapped** in a table property, unwrapped into memory at startup | record IDs, fingerprints, digests |
| Signing key | EC P-256 | KMS (sign API) or passphrase-protected PEM | signing queue messages (ES256) |
| Recipient public key(s) | EC P-256 / RSA | PEM files, SHA-256 fingerprint pinned in config | encrypting queue messages |
| Recovery public key | EC P-256 | PEM file | encrypting the local `failed/` fallback when storage or KMS is unreachable |

Using a separate KEK per table lets the retrieving system be given decrypt rights on `records` only.

### 7.2 Record encryption (envelope)

1. One random 256-bit **batch data key (BDK)** per commit batch, wrapped once by the KEK. This means one KMS call per batch, not per record, which matters for millions of CSV rows.
2. A per-record key is derived as `HKDF-SHA256(BDK, info = "sdh-record" ‖ itemId ‖ seq)`. Exposing one record's key exposes nothing else.
3. The record plaintext is cut into **8 MiB chunks**. The chunk count is known up front, because the splitter reports the record's byte length.
4. Each chunk is **zstd-compressed, then encrypted** with AES-256-GCM, using a random 96-bit nonce and AAD = `itemId ‖ seq ‖ chunkIndex ‖ chunkCount`. The AAD prevents chunks being reordered, swapped between records, or truncated.
   - The record ID is not part of the AAD, because it isn't known until the whole record has been hashed, yet every chunk row carries it. A single-chunk record (the common case) is read once into memory, hashed and encrypted. A larger record is read **twice**: one pass computes the ID, the second encrypts and writes each chunk, and re-checks the hash so a source that changed in between fails the batch. Memory stays at one 8 MiB chunk per record in flight, whatever `max-record-bytes` is.
   - Compressing before encrypting is required, because ciphertext doesn't compress. It is safe here because no attacker-controlled input is mixed into the plaintext.

### 7.3 Record ID

`recordId = base32(HMAC-SHA-256(idKey, storedBytes))`: the JSON for a converted record, or the record as split (including prefix/suffix bytes) for one stored in its original form (§6.4). Converters are deterministic, so the same record always gets the same ID. For CSV the header is no longer part of what is hashed, so identical records in files with different headers get the same ID.

- The ID is deterministic from content, so a repaired file resubmitted later produces the same IDs for unchanged records. This is what downstream dedup relies on.
- It is keyed, so it cannot be used to guess low-entropy PHI such as a CSV row.
- Identical content in different files gets the same ID and is treated by downstream as a duplicate. This is accepted, and documented for CSV providers.
- The `idKey` is never rotated: rotating it would break dedup. Losing it breaks dedup only, not decryption.

### 7.4 KeyProvider SPI (built)

```java
public interface KeyProvider {
    WrappedKey wrap(String keyRef, byte[] dataKey);
    byte[] unwrap(WrappedKey wrapped);
    byte[] sign(String keyRef, byte[] digest);        // ES256, raw r‖s
    PublicKey publicKey(String keyRef);
}
```

Wrapping (the three KEKs) and signing are configured independently (`sdh.crypto.wrap-provider`, `sign-provider`), each one of the following. The KMS providers live in `connector-kms`, so downstream readers can use the same class to unwrap (§10.2).

| Provider | Wrap / unwrap | Sign (ES256) | Key ref | Recorded `kek_ref` |
|---|---|---|---|---|
| `local` | AES key wrap with AES-256 keys from a PKCS#12 keystore | encrypted PKCS#8 PEM (EC P-256) | keystore alias | alias |
| `aws-kms` | `Encrypt`/`Decrypt`, symmetric key, encryption context `sdh:purpose=sdh-batch-data-key` | `Sign`, `ECC_NIST_P256`, digest; DER → raw | key ID, ARN or alias | the key ARN KMS used (resolves aliases) |
| `gcp-kms` | `Encrypt`/`Decrypt`, symmetric key, AAD `sdh-batch-data-key`; CRC32C checked both ways | `AsymmetricSign`, `EC_SIGN_P256_SHA256` key version; DER → raw | `projects/…/cryptoKeys/<k>` (sign: `…/cryptoKeyVersions/<n>`) | the key version that encrypted |
| `azure-keyvault` | `wrapKey`/`unwrapKey`, `RSA-OAEP-256` on an RSA key (Key Vault wraps only with RSA; AES on Managed HSM) | `sign` ES256 on an EC P-256 key (already raw) | key identifier URL, versioned or not | versioned key ID |
| `vault-transit` | `encrypt`/`decrypt` on `aes256-gcm96`, associated data `sdh-batch-data-key` | `sign/<k>/sha2-256`, `prehashed`, `marshaling_algorithm=jws` on `ecdsa-p256` | transit key name | key name (`vault:v<n>:` in the value keeps the version) |

**Credentials:**
- **AWS:** the default provider chain; optional `sdh.crypto.aws.region` and `endpoint` (e.g. a VPC endpoint).
- **GCP:** Application Default Credentials; optional `sdh.crypto.gcp.endpoint` (a regional endpoint).
- **Azure:** `DefaultAzureCredential` (managed or workload identity, environment).
- **Vault:** `sdh.crypto.vault.address`, `mount` (default `transit`), optional `namespace`, plus a token, either `token` (from the environment) or `token-file`. The file is re-read on every request, so a Vault Agent sidecar can rotate it. Other Vault auth methods (Kubernetes, AppRole) are expected to run through Vault Agent.

**GCP Cloud KMS: untested against the real service.** There is no emulator. `GcpKmsKeyProviderTest` runs the provider against an in-process fake of the Cloud KMS API, which checks our side of the protocol but not Google's service (§15.1). It stays untested until customer demand requires it; then it needs a run against a real Cloud KMS project (wrap, unwrap and ES256 signing, with a regional endpoint) before that customer relies on it. The other providers are tested against emulators or local servers (§15.1).

**Startup checks** (`KeyMaterial`):
- **KEKs:** every KEK is probed with a wrap and unwrap of a throwaway key, so a missing key or permission stops startup with a message naming the KEK.
- **Signing key:** a KMS signing key must be EC P-256. A probe JWS is signed through the KMS and verified with the key's public half. Its SHA-256 fingerprint is logged (`crypto.signing_key`) for configuring readers.
- **Separate KEKs:** the records KEK must differ from the archive KEKs.
- **Client lifecycle:** KMS clients are closed on shutdown.

**Signing through a KMS:** `KmsJwsSigner` (a Nimbus `JWSSigner`) sends the SHA-256 digest of the JWS signing input to `KeyProvider.sign`, so the private key never leaves the KMS. `MessageSealer` uses it like any other signer.

**Failures:** KMS errors carry the KMS's own message, which names keys and requests, never data. During ingest they count as storage failures (§11). If the failed-files KEK is unreachable, the file goes to the local fallback.

**Local mode:**
- **Keystore:** a PKCS#12 keystore whose entries are AES-256 secret keys, with entry aliases as the KEK refs. Plus PEM files for the signing key and the recipient key.
- **Encrypted PEMs:** encrypted PKCS#8 is read with the JDK alone, using PBES2 as written by `openssl pkcs8 -topk8 -v2 aes-256-cbc`; a test checks this against a real OpenSSL-generated key.
- **Protections:**
  - The service refuses to start if the keystore or signing key file is accessible by others, or writable or executable by group. Group read is allowed because Kubernetes secret volumes with an `fsGroup` are always at least 0440. Public key files are not checked.
  - Private PEMs must be encrypted PKCS#8, with the passphrase supplied from an environment variable or mounted secret.
  - Recipient PEM fingerprints must match the pinned values.

**Recipients:** messages are sealed to a single configured recipient. Rotation means switching `kid`; readers accept several keys meanwhile (§10.2). The recipient key is always a public PEM: the connector only encrypts to it.

### 7.5 PHI hygiene

How these and the other controls map onto the HIPAA Security, Privacy and Breach Notification Rules: [HIPAA.md](HIPAA.md).

- **Logging:** no PHI, filenames or exception messages from parsers are ever logged. Exceptions are mapped to stable error codes (`PARSE_UNBALANCED_ELEMENT`, `LIMIT_RECORD_SIZE`, …), and only the code, exception class, offset and seq are emitted.
- **Camel:** body logging, tracing, message history and dead-letter body dumps are disabled.
- **Temp files:** no plaintext is ever written to temporary files.
- **Container:** runs as non-root with a read-only root filesystem; no heap dumps, core dumps, crash logs or JVM attach; and TLS everywhere (object store, catalog, KMS, brokers). See §14.1.

### 7.6 Compliance profile (built, revision (dr))

A product its customers operate must refuse to start in a way that would break HIPAA's technical safeguards, unless the operator decides otherwise and says why ([HIPAA.md](HIPAA.md) §1, §8.1). Each stage applies the profile `sdh.compliance.profile` when it starts (`connector-runtime` `compliance/`).

**When:**
- **Before any other bean is made** (a `BeanFactoryPostProcessor`), so a refused node never connects to a store, a broker or a KMS.
- **Startup fails** with the list of refusals. Each refusal is also logged as a `compliance.refused` audit event, sent to the collector before the process stops (`RefusedStart`, waiting 5 seconds at most), unless the collector or the data boundary is itself refused; the audit journal isn't written (revision (lz)).
- **Once the node has started,** the outcome is audited through the exporter as well:
  - `compliance.checked` (profile, and the number of waived findings);
  - one `compliance.waived` per waived finding (check, setting, reason);
  - or `compliance.off`, a warning, under `none`.
- **The admin commands don't apply it.** They bind the settings without starting the stage, and run in a pod whose stage was checked; an emergency restore must not be blocked.

**Profiles:**
- `hipaa`, the default: every check below must pass, or be waived.
- `none`: no checks, for deployments that hold no PHI.

**What it reads:**
- Every setting under `sdh.`, `camel.component.` and `spring.rabbitmq.`, by Spring's canonical name, however it was set (a file, the environment, an argument), with placeholders resolved.
- **Endpoints are recognised by their values,** not by a list of settings, so a setting added later is checked too.
- **The settings it reads by name are looked up by name:** the profile, the key providers, the audit endpoint, Kafka's and RabbitMQ's component TLS, the control API's mode, TLS and token lifetime, and the waivers. An environment variable's name gives dots where the setting has dashes (`SDH_CRYPTO_WRAP_PROVIDER` lists as `sdh.crypto.wrap.provider`). Waiver IDs match with dashes, dots or underscores.
- **Values are never logged, audited or put in the error:** a value can hold a password or a token. Only the check and the setting are named.
- **One check asks the store, not the settings:** `store-versioning`, once the settings have passed, as each table is opened (`IngestTables.whenOpened`, `StoreVersioningGuard`). A refusal stops what opened the table, at startup for every stage.

| Check (`waive` ID) | Refuses | Why ([HIPAA.md](HIPAA.md)) |
|---|---|---|
| `transport-plaintext` | `http://` or `ws://` (except `sdh.telemetry.otlp.endpoint`, whose exports hold no PHI by construction, §12); `amqp://`; an Artemis `tcp://` URL without `sslEnabled=true`; an Azure connection string with `DefaultEndpointsProtocol=http` or `UseDevelopmentEmulator=true` | § 164.312(e) |
| `transport-database` | A `jdbc:postgresql:` URL whose `sslmode` (in the URL, or a catalog's `jdbc.sslmode` beside it) isn't `verify-ca` or `verify-full`. `require` encrypts but doesn't authenticate the server. | § 164.312(d), (e) |
| `transport-broker` | Kafka without `securityProtocol` `SSL` or `SASL_SSL` (on the URI, or `camel.component.kafka.security-protocol`); RabbitMQ without TLS (`spring.rabbitmq.ssl.enabled` for sending, `rabbitmq.ssl` beside a receiving URI); SQS with a plaintext `uriEndpointOverride`; Pub/Sub with `authenticate=false` | § 164.312(d), (e) |
| `transport-unchecked` | A Camel component it doesn't know, or a JDBC driver other than Postgres. In-process components (`direct`, `seda`, …) pass. JMS and Artemis are judged by their broker URL, and the Azure brokers by their connection string. | — |
| `keys-local` | `sdh.crypto.wrap-provider` or `sign-provider` `local`, which is also the default: keys in a keystore beside the node, not a KMS | § 164.312(a)(2)(iv); 74 FR 42742 |
| `audit-export` | No `sdh.telemetry.otlp.endpoint`: audit events would reach only the console | § 164.312(b) |
| `storage-no-auth` | A `*.no-auth` setting that is `true`, such as `gcs.no-auth` | § 164.312(d) |
| `store-versioning` | A table whose bucket doesn't keep versions, or whose store won't say: asked of the store as each table is opened (S3 `GetBucketVersioning`, GCS bucket metadata; Azure's account setting can't be read, so it is always found there). Each bucket is asked once a process; the refusal names the table, never its bucket. | § 164.308(a)(7)(ii)(A); §18.8 |
| `data-boundary` | With `sdh.compliance.boundary` set, under any profile: a destination outside it that `sdh.compliance.crossings` doesn't name. Never waived. Revision (ll) | § 164.308(a)(1) |
| `data-location` | With `sdh.compliance.boundary` set, under any profile: a destination whose location isn't known. Revision (ll) | § 164.308(a)(1) |
| `jvm-dumps` | A JVM without the image's options (§14.1): `HeapDumpOnOutOfMemoryError` and `CreateCoredumpOnCrash` off, `ErrorFile=/dev/null`, `DisableAttachMechanism` on, as HotSpot reports them | §7.5 |
| `control-tls` | A stage's control API (`sdh.control.mode`) with `sdh.control.tls.enabled` false | § 164.312(e) |
| `control-token-lifetime` | A control API whose `sdh.control.auth.jwt.max-lifetime` is over 90 minutes, or can't be read | § 164.312(a)(2)(iii), (d) |
| `retention` | No `sdh.maintenance.retention-bounds.maximum`, or `sdh.maintenance.enabled` false: rows would be kept for ever. With a maximum, a stage without a retention of its own already refuses to start (`RetentionPolicy.check`), so the maximum alone is required. Revision (fr). | § 164.310(d)(2)(i), 164.504(e)(2)(ii)(J) |
| `wstl-unpinned` | `sdh.transform.wstl` set (a transform stage) without `sdh.transform.wstl-digest`. Revision (fr). | § 164.312(c)(1) |
| `provenance-off` | `sdh.transform.wstl` set (a transform stage) with `sdh.transform.provenance.enabled` false. Revision (hr), built 2026-12-06. | § 164.312(b), (c)(1) |

**Waivers:**
- **The setting:** `sdh.compliance.waive.<check>: <reason>` accepts every finding of that check.
- **The reason** is one line of at most 200 characters, about the deployment, never about documents. It is audited at every start, so it documents an addressable choice (§ 164.306(d)(3)).
- **Refused at startup:** a waiver that names no check, or gives no reason.

**Where it is off:**
- the tests (surefire and failsafe, in the parent POM; a test of the profile sets it itself);
- the demonstration;
- the image ITs, apart from `theImageMeetsTheProfilesJvmChecks`;
- the sandbox, the Kubernetes test and the AWS PoC.

All of these hold synthetic data, on local keys or plaintext test services.

**Tests:**
- **`ComplianceRulesTest`:** each check, the waivers, the profiles, and that no value reaches a message.
- **`ComplianceConfigurationTest`:** the guard stops a Spring context, waivers let it start, and settings from environment variables are read by canonical name.
- **`StoreVersioningTest`, `StoreVersioningGuardTest`:** S3's and GCS's answers on mocked clients, other stores unknown; a store off or unknown refused, naming the table only; a waiver; each bucket asked once; nothing checked with the profile off.
- **`theImageMeetsTheProfilesJvmChecks`** (the image ITs): the image's JVM options pass the profile, and the test's own settings are refused.

## 8. Storage

### 8.1 Catalog and object storage

These are selected at run time.

| Setting | Options |
|---|---|
| `sdh.storage.catalog.type` | `rest` (Apache Polaris, Nessie, Unity, AWS S3 Tables, …), `jdbc` (Postgres; simplest for self-hosting) |
| `sdh.storage.catalog.io-impl` | `org.apache.iceberg.aws.s3.S3FileIO` (AWS S3, **SeaweedFS**; MinIO is not supported, see below), `org.apache.iceberg.gcp.gcs.GCSFileIO` (Google Cloud Storage, `gs://`), `org.apache.iceberg.azure.adlsv2.ADLSFileIO` (Azure Data Lake Storage Gen2, `abfs://` / `abfss://`). All three ship in the image |

**Storage-side encryption:** server-side encryption (SSE-KMS / CMEK) is enabled where the store supports it, as a second layer beneath application encryption. For SeaweedFS, application encryption is the primary protection.

**SeaweedFS:** S3 identities must be configured (`-s3.config`). SeaweedFS 4.x rejects signed requests otherwise, and the AWS SDK always signs. Use `s3.path-style-access: true`.

**Apache Polaris (tested, 1.8.0):**
- **Storage:** an `S3` storage config with `endpoint` (the address clients use), `endpointInternal` (the address Polaris uses, if different), `pathStyleAccess: true` and, for stores without STS such as SeaweedFS, `stsUnavailable: true`.
- **Credentials:** Polaris writes table metadata itself, with its own S3 credentials (`AWS_ACCESS_KEY_ID`, …). The connector and readers use their own (`s3.access-key-id`, …, or the default AWS chain) and don't ask for vended credentials.
- **Auth:** OAuth2 client credentials: `rest.auth.type: oauth2`, `credential: <client-id>:<secret>`, `scope: PRINCIPAL_ROLE:ALL`, and `oauth2-server-uri` set explicitly. Polaris's built-in endpoint is `<uri>/v1/oauth/tokens`; with an external identity provider it's that provider's token URL.
- **Grants:** the principal needs `CATALOG_MANAGE_CONTENT` on the catalog: tables, properties and snapshots are all written through it.
- **Clean-up:** Polaris applies its own policy for old metadata files (§16 item 5). Data files are still deleted by the connector's maintenance through `S3FileIO`, so retention purges work the same as on JDBC.

**Google Cloud Storage (tested on fake-gcs-server):** `warehouse: gs://<bucket>/<path>`. In production `GCSFileIO` uses the default Google credentials (workload identity or a service account); set `gcs.project-id`. For an emulator, `gcs.service.host` and `gcs.no-auth: true`. `GcsIT` covers ingest, downstream read-back, archive restore, compaction, orphan cleanup and retention purge.

**Azure Data Lake Storage Gen2 (tested on Azurite and on a real storage account):** `warehouse: abfss://<filesystem>@<account>.dfs.core.windows.net/<path>`, on a storage account with hierarchical namespace enabled. In production `ADLSFileIO` uses the default Azure credential chain (managed identity) unless a SAS token (`adls.sas-token.<account host>`) or shared key (`adls.auth.shared-key.account.name` / `.key`) is set. `adls.connection-string.<account host>` overrides the endpoint, which is how an emulator is reached. Azurite has no Data Lake directory operations, so `ADLSFileIO.listPrefix`, which orphan-file cleanup (§8.4) uses, can't run against it; Iceberg's own tests skip it on Azurite for the same reason. `AdlsIT` covers everything else on Azurite, and `AdlsAzureIT` repeats all of it, orphan cleanup included, on a real ADLS Gen2 account (§15.1). That run found that `ADLSFileIO.listPrefix` returns paths relative to the container, which orphan cleanup now resolves (§8.4).

**Azure HTTP client:** every Azure client (ADLS, Key Vault, Entra ID, Service Bus and Event Hubs management calls) uses the JDK HTTP client, `azure-core-http-jdk-httpclient`.
- **Why not the default Netty client:** `azure-core-http-netty` is built for Netty 4.1, but the app runs Netty 4.2 for Artemis and the AWS SDK, and the Azure SDK logged a version-mismatch warning at startup. Netty can't go back to 4.1 without breaking those clients. The JDK client avoids Netty entirely, and also drops reactor-netty and the BoringSSL and QUIC native libraries that came with it.
- **How it's kept that way:**
  - The parent POM excludes the Netty client from every Azure dependency, and the enforcer's `bannedDependencies` rule fails the build if any dependency brings it back.
  - `AzureHttpClientTest` checks that the JDK client is the only one the SDK can find.
- **Header warning:** the JDK client refuses to let a caller set `Content-Length`; it sets the header itself from the request body. The storage SDK sets the header anyway, and the client logged a warning for each such request (about 650 per ADLS test run). The bundled `application.yml` sets that logger to `error`.
- **Tested:**
  - `AdlsIT` (Azurite) and `AdlsAzureIT` (a real account; real ADLS rejects an append without a length, so the header is sent);
  - `ServiceBusIT`, `EventHubsIT` and `AzureKeyVaultIT`;
  - a sign with the release key in the real Key Vault, through `AzureKeyVaultKeyProvider` with an Entra ID service principal.

**MinIO: not supported.** Its community images are no longer published on Docker Hub or Quay, so it isn't tested, and we don't offer support for it. It may work as an S3 endpoint (`s3.endpoint` plus `s3.path-style-access`), but that is unverified. Support will be added only if a customer pays for it, including any development and testing it needs.

### 8.2 Tables

The namespace is `sdh_ingest` (configurable). There are three tables, each with its own KEK and access policy.

**`records`** has one row per chunk. A single table keeps commits atomic: Iceberg does not offer multi-table transactions on every catalog, so data and checkpoint must live in one table.

| Column | Type | Notes |
|---|---|---|
| record_id | string | keyed content hash |
| item_id | uuid | |
| seq | long | 0-based record sequence within file |
| chunk_index | int | |
| chunk_count | int | |
| source_offset | long | byte offset of record in source file |
| source_length | long | |
| format | string | |
| plaintext_length | long | before compression |
| ciphertext | binary | nonce ‖ AES-GCM ciphertext ‖ tag |
| bdk_wrapped | binary | wrapped batch data key (repeated per row; ~200 B per row, negligible) |
| kek_ref | string | key ID/version used to wrap |
| batch_id | uuid | |
| ingested_at | timestamptz | |
| content_type | string | what the stored bytes are: `application/json` when converted, else the original media type (`text/csv`, `application/xml`, `application/edi-x12`, `application/edifact`, `application/fhir+json`) |
| mapping | string, optional | the JSON mapping and version (`csv-row/2`, `ccda/2`, `x12/1`, `edifact/1`); null when stored as split |
| error_code | string, optional | set when conversion failed and the record is stored in its original form (§6.4) |
| record_line, record_column | long, int, optional | the record's origin (§6.1): where the text copied from the file starts in the record |
| source_line, source_column | long, int, optional | where the same text starts in the file |
| error_line, error_column | long, int, optional | where in the file conversion failed (§6.4) |
| landed_at | timestamptz, optional | when the record's item landed, from `landed_items`, carried by every stage (revision (hp)); records reach a table in no landing order (STAGES.md §1). Null for rows from before it |
| item_sha256 | string, optional | the plain SHA-256 of the record's whole item, in hex, from `landed_items`, carried by every stage for the output's Provenance (revision (hs), TRANSFORM-PROVENANCE.md §2.5). Null for rows from before it and for an item landing has no digest for (resumed after a restart) |

- **New columns:** the six line and column columns came with contract 2.1. A table made earlier gets them when the connector starts (`IngestTables.addMissingColumns`): only optional columns are ever added, rows written before read them as null, and a connector that loses the schema commit to another one reloads the table and finds them there.

- **Partitioning:** `day(ingested_at)`. Sort order `item_id, seq, chunk_index`, so readers prune files using min/max statistics.
- **Parquet settings:** zstd level 1 for the whole table. Row group 8 MiB, target file size 64 MiB (128 MiB and 512 MiB until 2026-11-11, revision (cv)): a reader of one record holds the columns of each row group it reads, whole, so the row group bounds a read's memory. Every writer applies the row-group size at write time (`IngestTables.WRITE_OVERRIDES`), so tables made before keep their properties but get it. The earlier plan to leave `ciphertext` uncompressed isn't possible: Iceberg sets the Parquet codec per table, not per column (spike finding). zstd passes incompressible ciphertext through at a small CPU cost and almost no size overhead.
- **Object-storage layout:** new tables are made with `write.object-storage.enabled`, so data files' paths start with a hash under the table's `data/`. A busy table's requests then spread across S3's and GCS's key partitions, and its ADLS directories stay small. Existing tables keep their layout (revision (dc)).
- **Retired in step 3a (§5.3.12):** `source_files` and `failed_files` are no longer written; the landed copy in `landed_items` is the original. The splitter's namespace now has `records` and `inbox`. What follows is kept as a record of the old layout.
- **`source_files`** holds the raw original in 8 MiB chunks, one row per chunk: `item_id`, `chunk_index`, `chunk_count`, `chunk_size`, `file_size`, `ciphertext`, `bdk_wrapped`, `kek_ref`, `batch_id`, `archived_at` (partition `day(archived_at)`, sort `item_id, chunk_index`). Chunk key = HKDF(BDK, itemId, seq 0); AAD = itemId ‖ 0 ‖ chunkIndex ‖ chunkCount.
- **Summary row:** values known only at the end go on one row with `chunk_index = -1`, written in the final archive commit: `original_name_enc` (the filename, encrypted with seq −1), `file_digest`, `digest_block_size`, `record_count`, `started_at` and `completed_at`. A file with a summary row is fully archived.
- **`failed_files`** has the same layout. Its summary row adds `failure_stage`, `failure_offset`, `failure_seq`, `error_code`, `failed_at` and `replaces_file_id`. `replaces_file_id` is not filled in yet; it waits for the admin resubmit flow.
- **Archive progress:** commits happen every `archive.commit-bytes` (default 512 MiB, whole blocks). Each one carries the archive checkpoint `sdh.archive.<connectorId>` = {itemId, nextBlock, chainHash, done, digest, finishedAt}, MAC'd like the main checkpoint. `ArchiveReader` restores a file (or its tail from an offset) a few chunks at a time and re-checks the digest.

### 8.3 Commit batching

A commit happens when the first of these thresholds is reached (all configurable):

- `commit.max-records` (default 10,000)
- `commit.max-bytes` (default 512 MiB)
- `commit.max-interval` (default 30 s)
- end of file

Committing per record would create a snapshot per record and does not scale.

Each commit is **one fenced Iceberg commit** (§9.3) containing:
1. an `append` of the batch's data files;
2. an `updateProperties` that writes the checkpoint (§9), including the `publishedSeq` reached by the previous batch.

The fenced committer checks the lease epoch and commits with a strict compare-and-swap.

### 8.4 Maintenance (built)

Spark is not used. `TableMaintenance` (`connector-core` `maintenance/`) maintains one table without it, and `MaintenanceScheduler` (`connector-runtime` `maintenance/`) runs it every `maintenance.interval` (1 h): in the splitter on `records` and `inbox`, in the landing node on `landed_items` and `landing_ledger` (§5.3.13).

**Scheduling:**
- **Between items only:** the scheduler runs only if it can take the writer lock without waiting. The splitter's worker holds that lock for each item, and the landing node's intake for each listed item, so maintenance never overlaps with writing; a busy tick is skipped.
- **Bounded runs:** the compaction budget limits how long intake can be held up.
- **Errors:** a lease loss, unknown commit outcome or tampered checkpoint exits the process (status 70); anything else is logged and retried next interval.
- **Fencing:** every run starts with `FencedCommitter.verifyCurrent` (lease held, table epoch ours). Every maintenance commit goes through the fenced committer except snapshot expiry.

**Each run, per table:**
1. **Retention** (per table, off by default, at least 1 day; 7 for `landed_items`). It deletes whole UTC days older than `now − retention`, using `deleteFromRowFilter` on the partition source column (`ingested_at` for `records`, `landed_at` for `landed_items`). A table can move the cutoff back to keep rows that belong together (`landed_items`, §5.3.13). That is metadata-only, because whole partitions match. Nothing to delete means no commit, so there are no empty snapshots. The PHI is then purged in the same run: Iceberg deletes a removed file only once the snapshot that removed it has expired, and the current snapshot never expires. So a marker commit follows the delete: an empty append of its own (summary `sdh.purge-marker`), since a stage's committer adds no snapshot for an empty change (fixed in step 4d; until then a stage's table kept the files until the delete expired), and every snapshot before the marker is expired, which deletes the files. Trade-off: no time travel to before a retention delete.
2. **Compaction (bin-pack, sorted):**
   - **The target:** the table's target file size, but at most 64 MiB, since a bin is sorted in memory.
   - **What counts as small:** data files whose rows may take less memory than `small-file-fraction` (0.75) of the target, grouped by partition; a partition needs at least `min-input-files` (5) of them.
   - **Oversized files:** a file with a row group over 16 MiB (twice the row-group size, from its split offsets) is rewritten on its own, however few there are: written before 2026-11-11, or before revision (lc) with a small row ahead of large ones, it makes a read of one record hold the whole group. Reading it to rewrite it holds its largest group once.
   - **Packing:** first-fit decreasing into bins of at most the target size, by the memory the rows may take (revision (lc)).
   - **Rewriting:** each bin's rows are copied unchanged (ciphertext included) and written sorted by the table's sort order, in files of at most the target's worth of rows (one, for a bin of small files), with 8 MiB row groups. Sorted, a file's and its row groups' min/max statistics let a reader skip the ones an item isn't in. (Until 2026-11-11 the new file was unsorted, so nothing could be skipped.) Row counts are checked, and the swap commits through `RewriteFiles` with `validateFromSnapshot`.
   - **Budget:** it stops after `max-bytes-per-run` (8 GB).
3. **Manifest rewrite:** a stage's every commit adds a small manifest, and a scan plans every manifest its filter can't rule out. Once a table has at least 48 data manifests under half `commit.manifest.target-size-bytes` (8 MiB), they are rewritten through Iceberg's `RewriteManifests`, clustered by partition, so a lookup by day opens a few manifests rather than one per commit. Larger manifests are left alone, so the same ones aren't rewritten again and again. It reads and writes only manifests, never data, so besides each run it runs every `manifests` (5 minutes) on its own (revision (dc)).
4. **Snapshot expiry:** Iceberg core `expireSnapshots()`, keeping `snapshot-retention` (1 hour) and at least `min-snapshots` (100), whichever keeps more, checked every `manifests` interval (5 minutes) as well as in each run (revision (hk); 24 hours and 2,000 from revision (dc), 7 days and 10 before). Every commit writes a metadata file listing every snapshot kept, so the retention bounds what each commit writes and reads. A message's snapshot is then only a hint: readers read the data file it names (revision (db)), and the queue reader remembers a snapshot it found expired, so a backlog older than the retention refreshes the table once per commit, not per message.
   - It runs **standalone** through Iceberg's own commit, because only that path deletes the expired files (spike finding).
   - It runs right after `verifyCurrent`. The worst a stale instance could do is expire snapshots that are already past retention.
   - Files replaced by compaction are **held** past their snapshots' expiry (revision (hk)): expiry leaves them, and maintenance deletes each once held `replaced.hold` (24 hours) and taken up by the stage after, or held `replaced.max-hold` (30 days). A purge, a re-key and retention delete the held files they concern at once.
5. **Orphan-file cleanup** (every `orphans.interval`, 24 h):
   - **Listing:** files under the table location are listed through the FileIO's prefix listing (`S3FileIO`, `GCSFileIO` and `ADLSFileIO` support it; the in-memory FileIO doesn't, so cleanup is skipped there).
   - **Path form:** `ADLSFileIO.listPrefix` (Iceberg 1.12) returns paths relative to the container (`wh/t/data/x.parquet`), while the table and the other FileIOs use full locations (`abfss://fs@account.dfs.core.windows.net/wh/t/data/x.parquet`). A listed path without a scheme is resolved against the scheme and authority of the table location. Found on a real storage account (`AdlsAzureIT`, §15.1): before the fix, every file of the `records` table looked orphaned, and only the safety stop below prevented deletion.
   - **Reachability:** listed files are compared with everything reachable: metadata files and their log, manifest lists, manifests, data and delete files of every snapshot, and statistics files.
   - **Memory:** each snapshot's manifest list is read through a copy of the snapshot, and dropped with it. Iceberg keeps a manifest list on the snapshot it was read from, and a table's snapshots last as long as the table, so reading them there held every snapshot's list at once: with a week of commits (about 4,300) that ran the landing node and the split stage out of heap (revision (cw)). Only one list is held at a time, besides the paths found.
   - **Deletion:** unreferenced files older than `orphans.min-age` (3 days, at least 1 hour) are deleted.
   - **Safety stops:** both refuse the whole run and log `maintenance.orphans_refused`.
     - Any listed path outside the table location after resolving: a path-form mismatch (scheme, bucket alias) would make every file look orphaned, however small the table. This check was added after the ADLS finding: the size-based stop alone wouldn't have protected a table of 20 files or fewer, such as `failed_files`.
     - More than half of what's listed (and more than 20 files) looks orphaned.

**Readers:** expiry doesn't break `connector-queue-reader` for older messages. When a message's snapshot has been expired, the reader refreshes and reads the current table, where compacted rows are unchanged; after a retention delete it reports the record as not found. One cost: a reader working through a backlog older than the snapshot window refreshes on every such message.

**Tests:** `TableMaintenanceTest` uses a JDBC catalog on embedded Postgres with a local-disk FileIO, so physical deletion is checked. It covers:
- compaction preserves every row byte-for-byte;
- only partitions with enough small files are compacted, within budget;
- replaced files are deleted once their snapshot ages out;
- retention drops only whole old days and removes their files at once, with no empty snapshot when there's nothing to delete, under the fenced committer and the stages' committer alike;
- retention works on `landed_items`, by `landed_at`;
- orphan cleanup deletes old strays but not recent ones or anything referenced;
- a fenced-out instance changes nothing.

`FullStackIT` repeats compaction, orphan cleanup and retention purging on the split stage's `split_records` against SeaweedFS, `PolarisIT` through Polaris, and `GcsIT` against a GCS emulator. `AdlsIT` repeats compaction and retention purging on Azurite, but not orphan cleanup; `AdlsAzureIT` repeats all three on a real ADLS Gen2 account (§15.1).

## 9. Checkpointing, resume and single instance

### 9.1 Where progress lives

Progress is stored in **Iceberg table properties**, written in the same atomic commit as the data. Data and progress therefore cannot disagree, and they are protected by the same catalog access controls as the PHI. No local database is used. Only the lease's liveness lives outside Iceberg, in Postgres (§9.3).

```json
sdh.checkpoint.file-connector = {
  "itemId": "...", "fingerprint": "...", "state": "SPLITTING",
  "resumeAt": "123456789:1024,5120", "nextSeq": 40211,
  "committedSeq": 40210, "publishedSeq": 39000,
  "format": "ccda", "itemSize": 987654321,
  "startedAt": "...", "restarts": 1, "mac": "HMAC(idKey, \"sdh-checkpoint\" ‖ 0 ‖ canonical JSON without mac)"
}
```

- **`resumeAt`:** the encoded `ResumePoint` of the last committed record (§6.1): the next offset, then any context offsets. Offsets only, no content.
- **`restarts`:** how many times splitting has resumed from this checkpoint without a batch committing since (§9.2). Every batch commit resets it, and it is left out while 0, so checkpoints written before it existed still verify.
- **States:** see §4.1. A `FAILING` or `FAILED` checkpoint also carries `failureStage`, `errorCode`, `failureOffset` and `failedAt`. The pipeline refuses a new file while another is `SPLITTING`, `ARCHIVING` or `FAILING`.
- **Labelled MACs:** checkpoint MACs and fingerprints prefix a label, so neither can ever equal a record ID made with the same key.
- **Tamper detection:** the checkpoint is MAC'd with the ID key. If it fails verification, the service stops with `CHECKPOINT_TAMPERED` rather than guessing.
- **Archive phase:** uses an equivalent property on `source_files`, recording `nextBlock`, `chainHash` and `bytesArchived`.

### 9.2 Resume and publish protocol

```
loop per batch N:
  fencedCommit(data_N + checkpoint{resumeAt, nextSeq, committedSeq = last seq of N,
                                   publishedSeq = last seq of N-1 acknowledged by the broker})
  publish messages for seq (publishedSeq, committedSeq], waiting for broker ack
end of file:
  fencedCommit(checkpoint{state = ARCHIVING, publishedSeq = committedSeq})   # no data
```

Publish progress is recorded in the **next** batch commit, not in a separate commit, which halves the number of commits. The end-of-file commit carries no data, so the fenced committer adds an empty marker snapshot to it (§9.3).

On restart:
1. Read the checkpoint.
2. Rebuild messages for any committed-but-unpublished seq range from table metadata columns. Decryption isn't needed for this.
3. Republish those messages, then resume splitting at `resumeAt`.

**Restarts without progress:** a record that stops the connector, by running it out of memory (the JVM runs with `-XX:+ExitOnOutOfMemoryError`, §14.1) or crashing it some other way, would stop it again on every restart, since the restart resumes at the same record, and no other file would ever be processed. So before resuming, the pipeline adds one to the checkpoint's `restarts` and commits it; a crash in that attempt can't record anything itself. The count is reset by every batch commit, so restarts only count while the connector makes no progress:
- **1:** resumed as usual. One restart is allowed for anything else, such as a redeployment or a lost lease.
- **2:** resumed, but the batch is stored without converting any of it. Each of its records is stored in its original form and announced as failed, `CONVERT_SKIPPED`, in case converting one of them is what stops the connector. Which record it is isn't known, so the whole batch (up to `commitMaxRecords`) goes unconverted; the batches after it are converted again. `file.conversion_skipped` is audited.
- **3:** the file is failed, `RESUME_NO_PROGRESS`, at stage `split` and the resume offset (§11), and archived to `failed_files` like any other failed file.

The limits are `IngestPipeline.SKIP_CONVERSION_AFTER_RESTARTS` and `FAIL_AFTER_RESTARTS`. A connector that keeps losing its lease within one batch (§9.3) also reaches them, which fails a file that has nothing wrong with it; an operator can restore it from `failed_files` and deliver it again.

**An outage isn't counted** (decided 2026-11-07, [STAGES.md](STAGES.md) §12). An attempt that ends with an error, rather than a crash, and whose error says a service it needs was down, takes its restart back: the checkpoint's `restarts` goes back down by one, and `item.restart_not_counted` is audited. Which errors say so is an allow-list, `Outage`, checked down the chain of causes: a connection refused, timed out or with no route, or a host not resolved; the key service unreachable or not serving (`KeyServiceUnavailableException`, from Vault on 429 or 502 to 504 and from the cloud KMS providers on the same statuses or gRPC `UNAVAILABLE` and `DEADLINE_EXCEEDED`); the database connection lost or refused (SQLState class `08`, `57P01` to `57P03`); the catalog's `ServiceUnavailableException`; AWS (S3) answering 502 to 504; and Kafka's retriable errors. Anything else still counts, so an item whose content leads to the same error every time is still failed in the end. A crash still counts, since it can't take anything back. The restart is taken back only if the checkpoint hasn't moved on since the attempt began, and a batch being committed is left pending, for resume to settle. If the checkpoint store is down too, the restart stays counted; but then the resume before it couldn't have been counted either. While a service stays down, an item is retried for as long as it takes, which is what the outage needs. Not yet recognised, so still counted: other brokers' clients, Google Cloud Storage and Azure Blob Storage.

**Duplicates:** at most one batch can be republished after a crash. That is the same worst case as before, since a crash part-way through publishing a batch already meant republishing it. Broker dedup (§10.3) removes the duplicates where the broker supports it, and downstream dedup handles the rest.

**Unknown commit outcome:** if a commit ends with Iceberg's `CommitStateUnknownException`, the process stops and restarts from the checkpoint. The checkpoint shows whether that commit happened.

**Retrying a commit:** other transient storage errors (I/O, `CommitFailedException`, 5xx, JDBC errors; an allow-list) are retried with backoff. Before each retry the pipeline re-reads the checkpoint, and if it already shows the batch the earlier attempt landed after all, so the batch is never appended twice.

### 9.4 Pipeline (`connector-core` `pipeline/`, built)

`IngestPipeline.split(source)` runs the split phase for one file and returns once every record is committed and published, with the checkpoint in `ARCHIVING`. The connector app supplies the source, the records table, the `FencedCommitter`, keys, the sealer and a `MessagePublisher`.

1. **Identify:** fingerprint the source. If it matches a `SPLITTING` checkpoint, resume; if it matches an `ARCHIVING` one, return straight away; otherwise assign a UUIDv7 and commit a fresh checkpoint before anything else.
2. **Announce:** on resume, republish any committed-but-unpublished range. (Before step 4d, `file.started` was published here too.)
3. **Split and encrypt:** single-chunk records are hashed and encrypted on the worker pool, with at most `4 × workers` in flight; larger records are processed inline (§7.2). Rows are written in seq order.
4. **Commit:** at the first threshold (§8.3), data file + checkpoint in one fenced commit. The commit first waits for the previous batch's publishing and records its last seq as `publishedSeq`.
5. **Publish:** the batch's messages are sealed on the worker pool and sent in seq order on a background thread while the next batch is split. Failed sends are retried one by one.
6. **End of file:** wait for publishing, then a data-free commit to `ARCHIVING`.

The ID key is created or unwrapped by `IdKeys` (table property `sdh.id-key`). Each audit log line carries only IDs, seqs, offsets and counts.

### 9.3 Single-instance lease and fencing

The design follows the standard pattern for single-writer leases:
- a lease with a TTL in a store that supports compare-and-set and judges expiry by its own clock;
- renewal well before expiry;
- self-fencing on the holder's monotonic clock;
- a **fencing token** that the storage layer checks on every write.

Self-fencing alone isn't enough. A process can pause (GC, VM suspend, container freeze) between checking its lease and committing, so the storage commit must also reject a stale holder.

The earlier draft kept the lease in `records` table properties, renewed every 30 s. That meant a metadata commit (a new `metadata.json`) every 30 s, around the clock, mixed in with the PHI data. It was replaced as follows.

**Two parts:**

| Part | Where | Job |
|---|---|---|
| Liveness | Postgres row in `sdh_lease` (`JdbcLeaseStore`) | Who holds the lease and until when. Renewals touch only this row and write nothing to Iceberg |
| Fencing token | `sdh.lease.epoch` property on each ingest table (`FencedCommitter`) | Lets a commit from a stale holder be rejected by the catalog itself |

**Lease store (`JdbcLeaseStore`):**
- One row per lease name: `owner`, `epoch`, `expires_at`.
- All expiry checks use the database clock (`clock_timestamp()`), so client clock skew can't create two holders.
- **Acquire** is one atomic upsert. It inserts a new row with epoch 1, or takes over an *expired* row with `epoch + 1`. A live row is left alone, and the caller gets `LEASE_HELD`. Concurrent acquirers are serialised by the row lock, and the spike test confirms exactly one of 16 wins.
- **Renew** succeeds only while `owner` and `epoch` still match. **Release**, on clean shutdown, sets `expires_at` to now so a restart doesn't wait for the TTL. The row is never deleted, so the epoch only ever increases.
- **Placement:** a JDBC-catalog deployment can use the catalog's own Postgres. A REST-catalog deployment needs a small Postgres for this. The `LeaseStore` SPI leaves room for other stores with the same guarantees (for example a Kubernetes `Lease`); none is planned yet.

**Holder (`LeaseKeeper`):**
- **Timing:** TTL 60 s, renewal every 15 s, safety margin 10 s. These defaults are configurable; the code requires `2 × renew + margin < TTL`, so two renewals can fail in a row before anything happens.
- **Local validity:** `(time the last successful renewal request was sent) + TTL − margin`, measured on the monotonic clock. Counting from when the request was sent, not when the reply arrived, means a slow reply can only shorten the window.
- **Self-fencing:** before every commit, the pipeline calls `checkHeld()`. If the window has passed, or the store reports a new owner, the lease is lost (`lease.lost` audit event, `LEASE_LOST`). The pipeline stops, the process exits non-zero, and the orchestrator restarts it.
- **Waiting at startup (`LeaseKeeper.acquire`):** a held lease is retried every 2 s for up to TTL + safety margin (70 s by default), with one `lease.waiting` log line naming the holder (host, PID and a random suffix; no PHI). A crashed holder stops renewing, so its lease lapses within one TTL and the successor takes over without exiting. A lease still held after the wait has a live holder, and startup fails with `LEASE_HELD`. Exiting at once, as the first version did, made Kubernetes add its growing restart delays to the takeover: 54–94 s with the pod in `CrashLoopBackOff`, against 57 s and no restarts with the wait (§15.2). The cost is that a misconfigured second instance is refused after 70 s instead of at once.
- **Waiting for the KMS at startup (`KeyMaterial`, revision (ca)):** the KEKs' and signing key's probes are tried again while the KMS is down or not answering (`Outage`), after 1 s, 2 s, … up to every 30 s, with no limit, logging `crypto.kms_waiting` each time and `crypto.kms_ready` once loaded. This comes before the lease, so a waiting node holds nothing. A key or permission refused fails startup at once. The cost: a KMS address that can't be resolved, or a network policy that drops its traffic, waits rather than failing.
- **After a crash:** a successor waits at most the TTL (60 s) before it can take over. After a clean shutdown the lease is released and a replacement takes over at once (4–5 s on Kubernetes, §15.2).

**Fencing (`FencedCommitter`):**
1. **Establish:** after acquiring the lease, the instance commits its epoch to each ingest table. This commit fails if the table already shows a higher epoch. From that point, every older holder is fenced out.
2. **Every commit** (data batches, checkpoint updates, archive progress, compaction):
   - refresh the table and require `sdh.lease.epoch` = our epoch;
   - build the change as a transaction on that exact metadata;
   - commit it with `TableOperations.commit(start, new)`, a strict compare-and-swap;
   - if the commit fails, refresh and check the epoch again, which identifies a stale holder.
3. **Why not `Transaction.commitTransaction()`:** Iceberg's normal commit refreshes the table and quietly re-applies our changes on top of whatever metadata is newest. A stale instance's checkpoint would then land on top of its successor's. The spike includes a control test that shows this happening on both catalog types.
4. **Every commit adds a snapshot:** if a change doesn't add one, for example a properties-only update, the committer adds an empty marker append.
   - A REST catalog only checks a commit against concurrent changes through requirements such as `assert-ref-snapshot-id`, which is only sent when `main` moves. A properties-only commit carries no such requirement, so the server would accept it from a stale instance.
   - JDBC and Hive catalogs compare the whole metadata location, so they are safe either way. The marker keeps behaviour identical across catalogs.
5. **Tested:** a stale holder is rejected when it commits after its successor established, and in the race where the successor establishes between the stale holder's check and its commit. Both are tested on JDBC (embedded Postgres) and on REST (Iceberg's reference REST request handling, run in-process).
6. **Internals:** this relies on Iceberg's public `BaseTransaction.startMetadata()`, `currentMetadata()` and `underlyingOps()`, which are not formally part of the API. The fencing tests run on every build, but they can't catch everything: a real REST server's commit checks, or ADLS listing.
7. **Upgrade guard:** `IcebergUpgradeGuardTest` records the Iceberg and Parquet versions last reviewed (1.12.0 and 1.17.1), and fails on any other version. Its failure message is the review list:
   - read the changes to `BaseTransaction`, `TableOperations.commit` and the REST commit requirements;
   - `FencedCommitterTest` must pass unchanged, including the control test;
   - run `PolarisIT`, the S3, GCS and ADLS ITs, and `AdlsAzureIT` on a real account;
   - move `parquet.version` to the Parquet version the new Iceberg declares, and check the Jackson that Parquet bundles (§14.5);
   - update the reviewed versions.

   The test also checks that tables on both catalog types hand out `BaseTransaction`s; otherwise every fenced commit would fail.

### 9.5 One instance per inbound directory

Two connector instances must never watch the same inbound directory. Nothing in the directory itself stops them:
- **Pickup isn't exclusive.** The route uses `noop=true` and `idempotent=false` (§5), and the `changed` read lock only waits for the file to stop growing; it takes no lock another process would see. Two instances would both pick up the same file.
- **The pipeline moves and deletes files itself** (§5), so one instance could delete an original while the other is still splitting or archiving it.
- **One checkpoint per connector** (§9.1) records a single in-progress file, so two instances sharing tables would overwrite each other's progress.

The result would be duplicate records and duplicate `record.stored` messages for the same file, under two different file IDs, and files abandoned part-way.

**How it is prevented:** the lease (§9.3). A second instance with the same `sdh.lease.name` fails at startup with `LEASE_HELD`, once it has waited TTL + safety margin in case the holder had crashed (§9.3). An old instance that paused and lost its lease is rejected by fencing on its next commit. The lease is held for the life of the process, not taken per file, so it costs one Postgres renewal every 15 s and nothing per file or record; it doesn't slow ingest. A per-file mutex shared between instances would be needed only for several instances working one directory, which is out of scope (§17).

**Why the lease alone isn't enough:** it is keyed on `sdh.lease.name`, not on the directory. Two connectors with different lease names but the same `inbound-dir` would both get a lease:
- with the same tables, fencing makes whichever has the higher epoch win, and the other exits with status 70 on its next commit and keeps restarting, but by then both may have picked up the same file;
- with different tables or namespaces, nothing in storage stops them.

**Directory claim (built, `InboundDirectoryClaim`):** the inbound directory records which connector owns it, in a hidden file `.sdh-owner` (hidden files are never picked up, §5). The landing node claims every read-write source this way, local or remote (decided 2026-11-04 with the user): a remote source keeps the claim through its own client, by a `ClaimFile` that reads it and creates it only if there is none (SFTP and SMB, §5.3.14; buckets, §5.3.17). On a remote source the claim is checked once per listing rather than before every item, since each check is a call to the server: another node taking the source over is found within one poll, in which at most one listing's items could be landed by both.
- **Owner:** `connector-id`, `lease.name`, `storage.catalog-name` and `storage.namespace`. A difference in any of them is another connector. The file holds only these, a format version and the claim time; no path, filename or PHI.
- **At startup**, right after the lease is taken and before storage is opened (§5.2): if there is no claim, the connector creates one with `CREATE_NEW`, which is atomic, so of several connectors starting together exactly one wins (tested with 16). If the claim names another connector, startup fails with `INBOUND_DIR_CLAIMED`, the lease is released and the process exits non-zero. The error and the `connector.directory_claimed` audit event name the owner, so operators can see which deployment collides.
- **Before every file** the claim is read again. If another connector has replaced it, the running connector stops (status 70, reason `INBOUND_DIR_CLAIMED`). A deleted claim is recreated. The cost is reading one small file per input file.
- **Partly written claims:** an empty or incomplete file is re-read for up to 0.5 s, in case another connector is still writing it, then refused as unreadable.
- **The claim outlives the process.** A stopped connector still owns its directory, because it may have a file in progress there (§9.1). To hand a directory to another connector, or after renaming the lease, namespace or connector ID, stop the old connector and delete `.sdh-owner`.
- **Remaining limits:** two deployments with identical owner settings but separate lease databases look like one connector to the claim, and like two to the lease; keep lease names unique across environments that share storage. An OS file lock (`FileChannel.tryLock`) was considered and not used: it adds nothing the claim doesn't already catch on a local disk, and it is unreliable on NFS and some network shares.

**Deployment rule:** each inbound directory has exactly one connector, with its own `connector-id`, `lease.name` and tables. Kubernetes runs it with `replicas: 1` and `strategy: Recreate` (§14.1). To process more, run more connectors on separate directories, not more instances on one.

## 10. Messaging

### 10.1 Message types

Every message is **JWS (ES256, signed by this service, `typ: sdh-msg+jws`) nested inside JWE (`ECDH-ES+A256KW` for EC recipients or `RSA-OAEP-256` for RSA, always `A256GCM`)** addressed to the recipient's public key. Both headers carry a `kid`, so keys can be rotated. Every payload carries `"v": "<major>.<minor>"`, the contract version (§10.2).

| Type | When | Payload (inside encryption) |
|---|---|---|
| `record.stored` | after batch commit | messageId, itemId, recordId, seq, sourceOffset, sourceLength, format, contentType, mapping (when converted), plaintextLength, chunkCount, storage ref (catalog, namespace, table, ingested date, snapshotId, kekRef, and when known: file, fileSize, firstRow, PERFORMANCE.md §3.2), origin (recordLine, recordColumn, sourceLine, sourceColumn), version, and when set: resolves, superseded, cause (with runId and revisionOf), generation and line, and message, messageRef and messageReplaces (carried on from the record's message, STAGES.md §17.4) |
| `item.landed` | landing node to its splitter, after the item's commit (§5.3.6) | itemId, intake, kind, size, itemDigest, landedAt, storage, and when set: replaces, sameAs |
| `item.received` | landing node to the producer, after `item.landed` (§5.3.8) | itemId, intake, kind, size, sha256, landedAt, and when set: producerRef, replaces, messageIds, messageReplaces, sameAs |
| `record.split` | split stage to the convert stage, after the record's commit (STAGES.md §4) | as `record.stored`, without mapping, with errorCode (and errorLine and errorColumn) for a piece the splitter couldn't parse, stored as it was; for a batch of queue messages, message, messageRef and messageReplaces |
| `item.split` | split stage to the convert stage, once all of an item's records are sent and none of its failures is open (STAGES.md §15.6) | itemId, intake, recordCount (failed included), failedRecordCount, itemSize, itemDigest, startedAt, completedAt, versions, completion, generation, and when set: producerRef, replaces, failure (a problem, if the item couldn't be split to its end), interrupted, sameAs |
| `item.progress` | a stage, in place of its item-complete message, while some of an item's failures are open, and again when its counts change (STAGES.md §15.6) | itemId, intake, stage, recordCount, passedCount, openCount, declinedCount, reportedAt, versions, completion, generation, and when set: failure, producerRef, replaces, sameAs |
| `item.converted` | convert stage to readers, once all of an item's records are stored and none of its failures is open | itemId, intake, recordCount, failedRecordCount, completedAt, versions, completion, generation, and when set: sameAs, producerRef, replaces and failure (carried on from `item.split`, STAGES.md §17.4), and resultsSent if this stage sent the producer's result (§17.5) |
| `record.transformed` | transform stage to readers, after batch commit (STAGES.md §17) | as `record.stored`; contentType such as `application/fhir+json`, and mapping the WSTL set with its digest |
| `item.transformed` | transform stage to readers, once all of an item's records are stored and none of its failures is open | as `item.converted` |
| `record.conflict` | a stage to its dead-letter queue, when a record it stored comes again with different output (STAGES.md §6) | itemId, recordId, stage, storedDigest, newDigest, foundAt; no content |
| `item.reprocess` | the split stage to its own input, for a reprocess run (STAGES.md §15.8.4) | landed (the item's `item.landed`, as landing kept it, with no sameAs), generation, runId |
| `record.reprocess` | a stage to its own input, for a reprocess run (STAGES.md §15.8.4) | record (the stage's input record, at its new line), runId |
| `item.result` | the last stage to the producer, when an item is finished or while failures are open (§5.3.8) | itemId, intake, status (`completed`, `failed` or `incomplete`), recordCount, failedRecordCount, failure, problemCount, part, partCount, problems (code, stage, seq, offset, line, column, message, messageRef, messageReplaces), producerRef, replaces, finishedAt, completion, and when set: sameAs |

- **No `item.failed` message:** a failed record is kept in its stage's fail store and not sent (STAGES.md §15.1), and an item's failures are counted in its `item.progress` and item-complete message; anything more is reported through OpenTelemetry only, as agreed. An item that never finishes a stage has no item-complete message from it (STAGES.md §13.2).
- **Change from earlier discussion:** the "duplicates skipped" count is **not** included in the item-complete messages. Counting it would require checking every record against all previously stored IDs, which is too expensive at this scale. Duplicate handling stays downstream.
- **Exact copies (`sameAs`, STAGES.md §15.5a):** an item with the same content as an earlier item of the intake is processed in full, as an item of its own. Landing names the earliest such item still in its ledger, other than the one the copy replaces, as `sameAs`, and every message about the copy carries it on. It is information only: a reader may use it to link the two, never to skip the copy.
- **Unencrypted broker metadata** is limited to: `messageId`, `type`, `itemId`, and the content type `application/jose`.
- **Message IDs** (`[~gN]` is added for a generation after the first, `[~rN.N]` for a revision's line, `[~cN]` for a completion after the first; STAGES.md §15.6e, §15.8.2):
  - `record.stored`: `rec-<itemId>-<recordId>[~gN][~rN.N]`; `record.split`: `sp-<itemId>-<recordId>[~gN][~rN.N]`; `record.transformed`: `tr-<itemId>-<recordId>[~gN][~rN.N]`. The item is part of the ID because a record ID comes from the content alone (§7.3): the same document in two items is a record of each, and must reach the next stage for both, past the brokers' duplicate detection (decided 2026-11-05). A reader that wants each document once drops repeats by `recordId`.
  - `item.split`: `is-<itemId>[~gN][~cN]`; `item.converted`: `ic-convert-<itemId>[~gN][~cN]`; `item.transformed`: `ic-transform-<itemId>[~gN][~cN]`; `item.progress`: `ip-<stage>-<itemId>-<recordCount>-<passedCount>-<openCount>-<declinedCount>[~gN][~cN]`, so new counts are a new message; `record.conflict`: `rc-` and a SHA-256 of the stage, item ID, record ID and new digest, so the ID fits every broker's limit (128 characters on SQS and Service Bus).
  - `item.reprocess`: `ri-<itemId>[~gN]`; `record.reprocess`: `rp-<itemId>-<recordId>[~gN][~rN.N]`.
  - `item.landed`: `il-<itemId>`; `item.received`: `rc-<itemId>`; `item.result`: `rs-<itemId>-<part>[~cN]` when completed, `rs-<itemId>-incomplete-<recordCount>-<failedRecordCount>-<problemCount>-<part>[~cN]` while incomplete, and `rs-<itemId>-<part>` when failed.
- **Contract 2.0** (from 1.0): added `contentType`, `mapping`, `record.failed` and `failedRecordCount`. It's a major version because a 1.x reader can't handle the new message type.
- **Contract 2.1:** added `origin`, `errorLine` and `errorColumn`, all optional, so 2.0 readers ignore them. A reader turns a position in the record (such as one a mapping reports from `ccda/2`) into one in the file with `RecordOrigin.toFile`.
- **Contract 2.2:** added `item.landed`, which a landing node sends to its splitter (§5.3.6). Downstream readers never receive it, so it is a minor version; a 2.1 reader given one would reject it as an unknown type.
- **Contract 2.3:** added `item.received` and `item.result`, which go to an intake's producer (§5.3.8), and `replaces` on `item.landed`. Downstream readers never receive them, so it is a minor version.
- **Contract 2.4:** added `messageReplaces` to `item.received` (a list, one entry per message, null for one that replaces none) and to each problem of `item.result`, each `<itemId>/<messageId>` (§5.3.8). Both are optional and go only to producers.
- **Contract 3.0:** "section" became "record" and a file's ID an item's (STAGES.md §2); `record.split`, `item.split`, `item.converted` and `record.conflict` added for the stages; `file.started` and `file.completed` removed, since the stages' item-complete messages replace them (decided 2026-11-05). Nothing was released under 2, so 3 doesn't read 2.x messages.
- **Added under 3.0, before its release** (so no new version; a 3.0 reader of an earlier build ignores the optional fields):
  - for the stages' versions (STAGES.md §15.4a): `version` on record messages, `versions` on item-complete messages and `item.progress`;
  - for failures and corrections (§15.6): `item.progress`, the `incomplete` status of `item.result`, `completion` on item ends and results, `resolves` on `record.stored` and `record.split`, and `message`, `messageRef` and `messageReplaces` on `record.split`;
  - for reprocessing and revisions (§15.8): `generation`, `line`, `superseded` and `cause` (with `runId` and `revisionOf`) on records, `generation` and `interrupted` on item ends, and the `item.reprocess` and `record.reprocess` messages, which stay within a stage;
  - for exact copies (§15.5a, decided 2026-11-10): `sameAs` on `item.landed`, `item.received`, `item.split`, `item.progress`, `item.converted` and `item.result`, and in the push receipt (§5.3.8);
  - for ordering by landing (STAGES.md §1, revision (hp)): `landedAt` on `record.split`, `record.stored` and `record.transformed`, the item's, carried by every stage; a message without it has none;
  - for the output's Provenance (TRANSFORM-PROVENANCE.md §2.5, revision (hs)): `itemSha256` on the same three, the item's SHA-256 from landing, carried by every stage; a message without it has none;
  - for the shared record stage (§17, decided 2026-11-10): `record.transformed` and `item.transformed`; `producerRef`, `replaces`, `failure` and `resultsSent` on `item.converted`; `message`, `messageRef` and `messageReplaces` on `record.stored` (and so `record.transformed`); `record.failed`, added in 2.0, removed, since no stage sends a failed record (§15.1).

### 10.2 Consuming messages: `connector-queue-reader`

**Every record opened is audited** (revision (eg), [HIPAA.md](HIPAA.md) §4.3): before decrypting, the reader emits `reader.record_read` with the name given to `auditAs` (a service account; `unnamed` without it), the purpose code given to `purpose` (an HL7 purpose of use, such as `TREAT` or `PUBHLTH`), and the record's item, seq, record ID and table, never its content. By default to the `sdh.audit` log; `audit(ReadAudit)` sends it elsewhere, such as connector-core's `TelemetryReadAudit`, through `Telemetry` and so to a journal (§12.3). A stage reading its own input is built `withinStage()` and isn't audited again.

Consumers never implement the envelope, encryption or table layout themselves. They use the `connector-queue-reader` library, so those details can change inside the connector without breaking any consumer.

```java
QueueReader reader = QueueReader.builder()
    .recipientKey("downstream-2026", recipientPrivateKey)      // several allowed during rotation
    .trustedSigner("connector-2026", connectorSigningPublicKey)
    .catalog(icebergCatalog)                                     // consumer supplies catalog + FileIO
    .expectedCatalogName("prod")                                 // optional
    .keyProvider(kmsKeyProvider)                                 // unwrap rights on the records KEK only
    .build();

ConnectorMessage m = reader.decode(brokerMessageBody);           // RecordStored | ItemConverted | ItemProgressed | ...
if (m instanceof RecordStored s) {
    try (InputStream in = reader.openRecord(s)) { ... }         // or reader.readRecord(s, maxBytes)
}
reader.readRecord(location, maxBytes);                           // a RecordLocation: from a message, or made from a stored row

reader.decodeNew(brokerMessageBody)                              // empty for a message decoded recently
      .ifPresent(message -> ...);
```

**What the library does:**
- **Decoding:** decrypts and verifies messages. Only the algorithms listed in §10.1 are accepted, and keys are chosen by `kid` from fixed lists, so a message header can't pick a weaker algorithm or key. Rejections give a `MessageRejectedException.Reason`, never payload content.
- **Record lookup:** queries `records` for the record's `item_id`, `seq` and `ingested_at` day, which allows partition pruning. It refreshes its cached table if the message names a snapshot it hasn't seen yet.
- **Keys:** unwraps each batch data key once and caches it by `batch_id`, then derives the record key.
- **Streaming:** decrypts chunk by chunk, holding one 8 MiB chunk in memory plus any chunks the scan returns early. Each row is checked against the record's location, as its message or a stored row gives it (record ID, chunk count, length). The stream fails if a chunk is missing, duplicated, out of range, from another batch, or the wrong length.
- **Broker-neutral:** the consumer passes in the message body from whatever broker client it uses.
- **Repeats** (revision (cc)): delivery is at least once. A stage sends a message again after a crash, under the same contract `messageId` (a record's is its item and record IDs), sealed again; a reprocess is never a repeat, as its generation or revision is in its ID ([STAGES.md](STAGES.md) §15.8.2). `decodeNew` drops a message whose ID the reader has decoded recently: the last `repeatMemory` IDs (default 100,000, about 15 MiB), the oldest forgotten first. `decode` returns every message. The memory is the process's own, so a consumer that must never process a record twice across its own restarts keeps the record IDs it has processed itself.

**Versioning:** a reader accepts any message with the same contract major version and ignores unknown fields, so minor versions only add optional fields. A later major version is rejected with `UNSUPPORTED_VERSION`, an earlier one with `EARLIER_VERSION`. Before the connector starts writing a new major version, consumers must upgrade to a reader that supports it. The same holds between the stages: each stage is upgraded before the one that sends to it, and a message of a later major version than a stage reads waits on its queue, unacknowledged, rather than being dropped (§5.3.12, [DEPLOYMENT.md](DEPLOYMENT.md)). One of an earlier major version, which no upgrade will read, is rejected and acknowledged, so it can't block the messages behind it; the stage's reconciler, or a replay, recovers its item (revision (br)). Tested by `ContractVersionTest`.

**Dependencies:** `connector-contract`, Iceberg core/data/parquet and the six-jar Hadoop set. There is no Camel, no Spring and no pipeline code. Consumers add their catalog and FileIO modules, for example `iceberg-aws`.

### 10.3 Brokers

`sdh.queue.type` selects the adapter, and `sdh.queue.uri` is a full Camel endpoint URI, so any component option can be set at run time. All client libraries are included in the single build.

The **key** each adapter orders and partitions by is the record's ID for a message about a record (`record.split`, `record.stored`, `record.transformed`, `record.conflict`), so an item's records spread over partitions and workers, and the item's ID for every other message (STAGES.md §4). A record ID is a keyed hash, and is already a record message's `messageId`, so it shows nothing more.

| `type` | Camel component | Ordering key | Broker-side dedup |
|---|---|---|---|
| `kafka` | camel-kafka | record key = key | idempotent + transactional producer |
| `sqs` | camel-aws2-sqs | MessageGroupId = key (FIFO) | MessageDeduplicationId (FIFO queues, 5 min) |
| `pubsub` | camel-google-pubsub | orderingKey = key | none; `messageId` attribute |
| `servicebus` | camel-azure-servicebus | SessionId = key | duplicate detection on MessageId |
| `eventhubs` | camel-azure-eventhubs | partitionKey = key | none; `messageId` property |
| `artemis` | camel-jms + Artemis JMS client | JMSXGroupID = key | `_AMQ_DUPL_ID` |
| `rabbitmq` | camel-spring-rabbitmq | single queue / consistent-hash exchange | `message_id`; optional `x-deduplication-header` for the dedup plugin |

**What each adapter sets** (`QueueType`):
- **Common metadata, every adapter:** `messageId`, `type`, `itemId` and `contentType` (`application/jose`). These are the only unencrypted values; the body is the JWE compact serialisation, sent as ASCII text.
- **`kafka`:** header `CamelKafkaKey` = key.
- **`sqs`:** exchange property `CamelAwsMessageGroupId` = key, and the exchange ID = messageId.
- **`pubsub`:** `CamelGooglePubsubOrderingKey` = key; the metadata travels as attributes.
- **`servicebus`:** `SessionId`, `MessageId`, `ContentType`, and the metadata as application properties.
- **`eventhubs`:** `PartitionKey` = key; the metadata isn't carried.
- **`artemis`:** `JMSXGroupID` = key and `_AMQ_DUPL_ID` = messageId.
- **`rabbitmq`:** `MessageId` and `ContentType`.
- **`camel`:** any endpoint with the common metadata only. Used for tests and for components without an adapter.

**Options added when the URI doesn't set them** (an explicit setting always wins):
- **`kafka`:** `requestRequiredAcks=all&enableIdempotence=true`.
- **`sqs`, for `*.fifo` queues:** `messageGroupIdStrategy=usePropertyValue&messageDeduplicationIdStrategy=useExchangeId`.
- **`pubsub`:** `messageOrderingEnabled=true`. Set a regional `pubsubEndpoint` as well.
- **`rabbitmq`:** `confirm=enabled`. Spring AMQP also needs `spring.rabbitmq.publisher-confirm-type=correlated`.

**Broker connections:**
- **Artemis:** a JMS connection factory is created from `sdh.queue.artemis.*`.
- **Other brokers:** connections come from the URI or the usual Camel and Spring component settings.

**How messages are sent:**
- **Order and acks:** `CamelMessagePublisher` calls the endpoint's async producer directly from the pipeline's single publish thread, so messages reach the client library in seq order and are acknowledged asynchronously. `ProducerTemplate.asyncSend` would hand them to a thread pool and lose the order.
- **Service Bus uses the Azure SDK:** Camel 4.22's Service Bus producer ignores per-message SessionId, MessageId and ContentType headers; it only takes a fixed session ID from the endpoint. `ServiceBusPublisher` therefore sends through the Azure SDK sender that Camel already ships. Connection settings are still read from the configured Camel URI, so configuration is unchanged.
- **One send at a time for the Azure brokers:** the Azure AMQP client, used for both Event Hubs and Service Bus, delivered sends that were in flight together out of order. The first message arrived, then the rest reversed. For these two `QueueType.keepsOrderWhenPipelined()` is false, and `Publishers.create` wraps them in `SequentialPublisher`: each send waits for the previous acknowledgement. Throughput on those brokers is bounded by round-trip time.
- **Verified against real brokers:** for every adapter the integration tests check all of the following (§15):
  - every message delivered;
  - each file's messages in order;
  - the ordering key;
  - the allowed metadata;
  - dedup, where the broker has it: Artemis `_AMQ_DUPL_ID`, SQS FIFO and Service Bus MessageId.
- **Done means durable:** a send counts as done only when the producer reports success.
- **Message size:** messages are small, around 2–4 KB after JOSE encoding, well under the smallest limit (SQS 256 KB).

## 11. Failure handling

| Situation | Action |
|---|---|
| Transient errors (KMS, object store, catalog, broker) | Retry with exponential backoff and jitter (`retry.max-attempts`, `retry.max-backoff`). The pipeline pauses; the file stays in its current state |
| Retries exhausted, or a non-retryable error (parse error, limit exceeded) | Fail the file (below) |
| Crash or kill at any point | Resume from the checkpoint (§9) |

**Classifying a failure:**

| Cause | Stage | Error code |
|---|---|---|
| File over `max-item-bytes` (checked before any checkpoint) | `intake` | `LIMIT_ITEM_SIZE` |
| Splitter error | `split` | the splitter's `PARSE_*` / `LIMIT_*` code and offset |
| The connector stopped three times in a row without committing a batch (§9.2) | `split` | `RESUME_NO_PROGRESS`, at the resume offset |
| Broker didn't acknowledge after retries | `publish` | `PUBLISH_FAILED` |
| The landed item is missing, or its chunks are missing or altered | `landing` | `SOURCE_READ_FAILED` |
| Storage, catalog or KMS still failing after retries | none: the item is tried again later from its checkpoint (§5.3.12) | |

These never fail a file. They stop the process, which then restarts from the checkpoint: lease loss, `CommitStateUnknownException`, a tampered checkpoint, or a broken invariant (`IllegalStateException`, unless a service being down caused it, revision (ca)).

### 11.1 Completing a file

**Since step 4d:** after the split phase, `item.split` is sent with the digest recorded at landing, then `COMPLETED` committed; the convert stage sends `item.converted` once every record is stored. **Steps 3a to 4c:** after the split phase, `file.completed` is published with the digest recorded at landing, then `COMPLETED` committed. There is no archive step and no original to delete; the inbox position then moves past the item (§5.3.12). Before step 3a: archive the original to `source_files`, publish `file.completed`, write `completed/<itemId>.json`, delete the original, then commit `COMPLETED`. The original is deleted only after its archive is committed, and every step can be repeated (message ID dedup, records overwritten, deleting a missing file is fine). So a crash anywhere just repeats the remaining steps, and once the archive is done the source is no longer needed. A failure while archiving fails the file through §11.2, which archives it to `failed_files` instead.

### 11.2 Failing a file

**Since step 3a,** steps 1, 2 and 4 are as below. There is no archive (step 3) and no record or original to delete (step 5): the failed item stays in landing, and `restore` reads it from there. Only a problem with the item itself fails it (§5.3.12).

1. Commit the decision: checkpoint `FAILING` with stage, code and offset. If storage is down this can't be recorded; the file still goes to the local fallback.
2. Already-committed and published records stay where they are, each tied to its `item_id`.
3. The whole original is archived into `failed_files`. It goes to the local fallback `failed/<itemId>.enc` instead (§11.3) when the file is over `max-item-bytes`, when `FAILING` couldn't be recorded, or when the archive fails (storage or KMS unreachable). If even the fallback can't be written, the original is kept and the error propagates.
4. Announce every committed record: publish `record.stored` for any committed record not yet acknowledged. Once a file is `FAILED` no restart will republish it, so it must happen here. This is skipped when the broker itself is the failure, and a `publish.unannounced` range is logged instead. Also, when splitting stops, the in-flight publish of the last committed batch is now awaited rather than cancelled. A test that forces this race shows that, without the fix, the last batch was stored but never announced.
5. Write `failed/<itemId>.json`, delete the original, log `item.failed` (itemId, stage, offset, last committed seq, error code, where it was archived), and commit `FAILED`. No `file.failed` message is published (§10.1); the `sdh.audit.item.failed` event and `sdh.items.failed` metric report it (§12). Attempt count isn't recorded yet.

### 11.3 Local fallback format (removed)

**Retired in step 3a, removed in step 4d** (decided 2026-11-06 with the user): neither stage writes fallback files since step 3a (§5.3.6), because a landed item is already in storage, and nothing was released before then, so no fallback file exists anywhere. `RecoveryEnvelope` and `decrypt-fallback` are gone. Git history before step 4d has the format.

### 11.4 Operator tools (built)

`java -jar <stage>.jar admin <command> …` for the landing node (`landing-connector.jar`, revision (br)), the split stage (`file-connector.jar`) and the convert stage (`convert-stage.jar`); in the image, `sdh-admin <command>` (§14.1). The commands use the stage's own configuration (application.yml, environment, `SPRING_APPLICATION_JSON`; `--a.b=c` arguments override it) but start none of the stage: no Camel, no lease, and nothing is written to the tables or the lease database, whose connection is read-only, but for the landing node's `resubmit`, which leaves a request there for the node. Tables are loaded, never created, and ID keys are read, never created. So they are safe to run beside the running stage.

**Shared** (step 4d, decided 2026-11-06 with the user): the CLI, its arguments, audit and telemetry are in `connector-stage` (`stage.admin`), with a `status` for any stage on the shared worker (`StageStatusCommand`, read from the registry by `RegistryReport`). Each stage gives the CLI its settings and what its commands read from; the transform stage gets the same status.

| Command | Does |
|---|---|
| `restore --item-id X --to <dir> [--from-offset N \| --unprocessed] [--original-name] (< key.pem \| --plaintext --ticket <ref>)` (split stage) | Decrypts a landed item from `landed_items`. **Sealed by default** (revision (eg)): the operator's public key (EC P-256 or RSA, PEM) comes on standard input, and the output is `<name>.jwe`, one JWE a line (`ExportSealer`), each sealing up to 8 MiB, its protected header carrying `sdh_item`, `sdh_part` (from 1), `sdh_offset` and `sdh_last`, so a part dropped, reordered or taken from another item shows. Each part's plaintext is cleared once sealed. `--plaintext` writes it unsealed, and needs `--ticket`, a reference (letters, digits, `. _ : / -`, up to 64), audited as `sdh.ticket`; the audit also has `sdh.outcome` (`sealed` or `plaintext`) and, sealed, the key's fingerprint (`sdh.recipient_key`). `--unprocessed` starts at the end of the item's last split record, found from `split_records`: the part the split stage never reached. A tail repeats no headers or envelopes before that point (an X12 interchange header, a CSV header row), so it may need them added before resubmission. The landing ID key, unwrapped with `landed-items-kek`, checks the digest over the whole item |
| `patients (--item-id X[,Y…] \| --from T --to T) < key-and-identifiers` (convert and transform stages, revision (eg)) | The patient lookup (HIPAA.md §4.2, §5). Reads the stage's output records whose content type is `application/fhir+json`, every copy and revision, by item or over a span of at most 31 days (`committedBetween`), and collects the `identifier`s of every `Patient` in each, at any depth (`PatientIdentifiers`). Standard input is the operator's public key, then optional identifiers, one a line (`system\|value`, or a value for any system; `#` starts a comment): none lists every record with its patients (who an incident touched), some list only the records naming them. The result is sealed to the key in parts of up to 4 MiB of JSON lines (item, seq, record, patients), on lines starting `sdh-export: `, each header with `sdh_part` and `sdh_last`. The clear output and the audit carry counts and the key's fingerprint only. Records are read as `sdh-admin`, purpose `HOPERAT`, each audited (`reader.record_read`) |
| `patients-index --from T --to T` (transform stage, revision (ha)) | Indexes a span of the stage's records in its **patient index**, `<sink>_patients` beside the sink (`PatientIndexTable`): a row for each patient identifier a FHIR record names, holding a keyed hash of it (`patient_key`, an HMAC with the sink's ID key, labelled `patient-identifier` for system and value, `patient-identifier-value` for the value alone), the record's item, seq and ID, and its `ingested_at`; partitioned by day as the sink is, sorted by key, with a Parquet bloom filter on the key. The transform stage writes a batch's rows as it stores the batch, committed before the batch's records (through the shared committer, as they are), so no committed record is missing from it; a batch that fails after leaves rows pointing at nothing, which a lookup passes over, and one tried again adds its rows again, which a lookup counts once. With identifiers, `patients` finds the records through the index over `--from`/`--to` if given, else all time, with no 31-day limit, reads only those records (`CommittedRecords.eachFound`, pruned by their days, items and record IDs), and still checks each names the patient; it prints from when the index holds every record (table property `sdh.patient-index.indexed-from`, set when the index is made). `patients-index` reads every FHIR record of the span, as `patients` does, and adds its rows; a span reaching that time moves it back to the span's start. Retention, item purges, compaction, restore and erasure take the index with the sink (`RecordStageRuntime.targets`, `erasable`). Permission `data.admin`; long-running on the control API (`POST /patients/index`) |
| `audit-verify [--from T] [--to T] [--stale <minutes>]` (every stage, revision (eg)) | Checks the journal's chains written in the span, each from its start (§12.3): numbers, hashes, the head, and the seals against the stage's public signing key, read without the KEKs. Prints each chain and its problems; any change exits 1. Read-only |
| `audit-export [--from T] [--to T]` (every stage) | Prints the journal's events in the span as JSON lines (chain, seq, at, event, severity, attributes, hash), for a SIEM or an archive. Read-only |
| `audit-prune --before T` (every stage) | Deletes whole chains last written before `T`, at least 10 minutes ago, with their events and seals, in batches of 100 chains |
| `replay` (landing node, split and convert stages) | Removed with [STAGES.md](STAGES.md) §15.8.10 step 5: a reprocess at the next stage takes its place (`reprocess`, §15.8.4), and no admin command sends to a broker |
| `resubmit --item-id X [--again]` (landing node) | Asks the running landing node to land a fully landed item again, from `landed_items`, as a new item that replaces it ([STAGES.md](STAGES.md) §13.5, revision (cb)): for an item failed for a reason that wasn't the item's. Leaves a request in `sdh_landing_resubmit` in the lease database, beside the lease table, which the node holding the intake's lease carries out within about 10 seconds (audited `item.resubmitted`, or `resubmit.refused`), and waits up to 2 minutes for it. An item already landed again is refused unless `--again`; one with a request still open isn't asked for twice. Writes no landing storage and takes no lease |
| `status [--item X]` (split stage) | Shows the duties lease (holder, epoch, time left, read with the database clock), the items counted by state, and the 20 longest untouched of those not finished, each with who holds its item lease (`split/<id>/<itemId>`), all from `split_item`'s plain columns, so without keys. With `--item`, that item's lease and checkpoint: state, percentage split, records committed and sent, when it ended, the failure, a batch being committed, restarts without progress. The checkpoint is MAC'd with the ID key of `split_records`, so it needs the keys and the catalog |
| `status [--item X]` (convert stage, and any stage on the shared worker) | Shows the duties lease, the items not yet complete (records stored, of how many, failed; or that the item message hasn't arrived) and the records claimed now, with those past their claim, and how far the reconciler has checked (`stage_reconcile`, revision (bs)), warning when that is more than an hour ago. With `--item`, that item and its records by state, and the most attempts. Reads only the lease database: no keys, no tables, no queue |
| `stuck [--idle <minutes>]` (convert and transform stages, added 2026-11-19) | For recovery by hand when the automation hasn't recovered an item ([STAGES.md](STAGES.md) §13.6). Lists the items not complete that nothing is working on (none of their records claimed with a live claim, and none stored for `--idle` minutes, 10 by default), each with its counts, why it waits (records left claimed, its total not received, records not received, all stored but not completed) and the `sdh-admin reprocess --item-id <id>` line that runs it again; then the records left claimed, by item and the pod that claimed them, with their most attempts and how long their claims have been expired, the longest first. Up to 50 of each. Names no record and no content: item IDs, pod names, counts and times, as the audit does. Reads only the lease database (`RegistryReport.stuck`, `leftClaims`) |
| | Each part is shown on its own, so an unreachable KMS still leaves the lease visible; the exit status is 1 if any part couldn't be read |

**Output safety:**
- Decrypted output goes to a hidden temporary file with owner-only permissions. It is renamed into place only after the digest has been verified, and deleted otherwise, so no unverified plaintext is left behind.
- An existing file is never overwritten.
- Output is named `<itemId>` (or `<itemId>.from-<offset>`). `--original-name` uses the landed original name instead, reduced to its last path element so it can't write outside the directory. The command then doesn't print that name, because command output may end up in logs.
- Every restore checks the digest, including partial ones: all chunks are decrypted either way.

**Audit:**
- The operator's name is required (letters, digits, `. _ @ + -`): `--operator <name>` or `$SDH_OPERATOR`; the option wins. The option exists for `kubectl exec`, which can't set an environment variable, into the customer image, which has no `env` (§14.3).
- Every run emits `sdh.audit.admin.<command>` with `sdh.operator`, plus the stage, item ID, table, offset, bytes, state or count as they become known, and `result=ok|failed` with the exception class.
- Events go to the console and, when `sdh.telemetry.otlp.endpoint` is set, to the collector. Each event is exported straight away and flushed before exit.
- Since revision (eg), each run also writes its events to the stage's journal (§12.3), as a chain of its own, unsealed: the admin holds no stage signing key. A read-only command (`status`, `stuck`, `drain-check`, `failures` listing, `audit-verify`, `audit-export`) runs with a warning when the journal can't be opened, so status stays visible in an outage; every other command refuses.
- `sdh.operator` was added to the attribute allow-list (§12).

**A web console, later** (noted 2026-11-19 with the user; not in the current focus): most of these commands (`status`, `stuck`, `reprocess`, `failures`, `drain-check`, `version`) are to be driven one day from a web console, with role-based access control over who may see the pipeline, and who may act on it when the automation fails. Buyers operate the product ([HIPAA.md](HIPAA.md) §8), and recovery by `kubectl exec` with database access suits neither their operators nor their access control. Until then, commands are shaped so a console can drive them: each command's logic returns rows (such as `RegistryReport.Listed<Stuck>`), apart from its argument parsing and printing; the rows hold no PHI, as the audit doesn't; and each command is either read only (a viewer's permission: `status`, `stuck`, `failures`, `drain-check`) or acts (an operator's: `reprocess`, `resubmit`, `release`, `version --accept`, the failure decisions), with the operator's name and reason audited, as a console would pass its signed-in user. What the console and its roles need is noted here as it comes up. **Decided 2026-11-20 with the user:** before the console, a supported HTTPS control API, authenticated (OIDC or mTLS), with a permission per operation and the caller audited as principal, gives full control of a pipeline and of remediation. It covers these commands on every stage, plus pause, resume and drain, key rotation and re-keying, retention and erasure, and a config and health view. A test harness drives it at three levels (Testcontainers, the sandbox, AWS). The console becomes a client of the API. Intent: [CONTROL-API.md](CONTROL-API.md); design: [CONTROL-API-DESIGN.md](CONTROL-API-DESIGN.md); the work: [HIPAA.md](HIPAA.md) §11. Its first step is built (C1, 2026-11-20): each command is an `Operation`, with a request and a result as records, the permission and kind it needs, and the CLI as its binding (CONTROL-API-DESIGN.md §15.1). Its second is built too (C2, 2026-11-21): `java -jar <stage>.jar control` serves the query commands over HTTPS, to callers authenticated by OIDC token or client certificate, each checked for its permission and audited as principal (CONTROL-API-DESIGN.md §15.2).

**Exit status:** 0 done, 1 failed, 2 usage error (an unknown option is an error, so a typo can't change what is restored).

**Resubmission** (built in step 8 of landing, §5.3.8): a repaired file dropped on a file or bucket intake with a `<name>.sdh-replaces` marker holding the earlier item's ID is landed as a new item with `replaces_item_id` set, and both are kept. A push names it with a `Replaces` header. The operator still records the link in the ticket and in the restore's audit event. `failed_files.replaces_file_id` is from before landing and stays empty.

## 12. Observability and audit (OpenTelemetry, built)

**Structure:**
- **`connector-core`** emits through `Telemetry` (`telemetry/`), on the OpenTelemetry **API** only. Until an SDK is installed everything is a no-op, so libraries and tests need nothing.
- **`file-connector`** installs the SDK that `spring-boot-starter-opentelemetry` builds and exports over OTLP/HTTP (§12.1).

**Traces** (since (lx), one trace a document over every stage, its ID the item's; security/OBSERVABILITY.md §6.2): `ingest.item` (root, one per item) contains:
- **`split.batch`** (file ID, format, last seq, count), which contains:
  - `storage.commit` (table, count);
  - `publish.batch` (count). This runs on the publishing thread, and its trace context is carried across, so it stays a child of its batch.
- **`archive`** (file ID, table).
- **`publish.batch`** for `item.split` (before step 4d, for `file.started` and `file.completed`).

Other spans:
- `ingest.recover` is the root when finishing a file without its source.
- `maintenance` (table) runs per table and pass (§8.4).

Root spans carry `sdh.item_id` and `sdh.result`. A failed file's root span has status ERROR with `sdh.error_code` and `sdh.stage`. **Exceptions are never recorded on spans:** their messages could hold PHI, so only the exception class name (`sdh.reason`) is kept, and on `stage.batch_failed` the cause chain's classes (`sdh.causes`) and where the innermost was thrown (`sdh.thrown_at`, class, method and line: revision (eb)), with the first frame in this product's own code when those are a library's (`sdh.thrown_from`) and a database failure's SQLSTATE (`sdh.sql_state`: revision (ef)). Sampling is 100%: one trace per file is cheap.

**Audit events:** OTel log records with `event.name = sdh.audit.<event>`, also written to the console log (`sdh.audit` logger).
- **Item events:**
  - `file.discovered` (bytes);
  - `item.started` (item ID, format, bytes);
  - `item.resumed` (next seq, offset, restart count);
  - `item.restart_not_counted` (restart count after): an attempt ended because a service was down (§9.2);
  - `batch.committed` (last seq, offset, count);
  - `publish.republish`;
  - `item.split`;
  - `file.archived` (table, bytes);
  - `item.completed` (records, bytes);
  - `item.failing` and `item.failed` (stage, error code, offset, last seq, where archived);
  - `archive.unavailable`, `publish.unannounced`, `file.failed_unarchived`, `item.abandoned`.
- **Lease and process events:**
  - `lease.acquired`, `lease.fenced_table` (epoch, table), `lease.lost` (reason `EXPIRED`, `TAKEN_OVER` or `FENCED`), `lease.released`;
  - `connector.started`, `connector.fatal` (reason).
- **PHI deletion:** `maintenance.retention` (table, files, first day kept) and `maintenance.orphans_deleted`.
- **Operator events** (`admin.*`) come with the admin commands.

**Metrics:**

| Metric | Type | Attributes |
|---|---|---|
| `sdh.items.in_progress` | gauge | |
| `sdh.item.progress_ratio` | gauge | bytes split / file size of the current file |
| `sdh.bytes.read` | counter (By) | stage: `split`, `archive` |
| `sdh.records.stored` | counter | format |
| `sdh.records.published` | counter | |
| `sdh.items.completed` | counter | |
| `sdh.items.failed` | counter | error code, stage |
| `sdh.commit.duration` | histogram (s) | table |
| `sdh.publish.duration` | histogram (s) | |
| `sdh.stage.phase_duration` | histogram (s) | stage, phase: split `lookup`, `open`, `split`, `failed_rows`, `fail_store`, `correction_rows`, `announce`, `checkpoint`, `item` (revision (da)); record stages `open`, `claim`, `read`, `transform`, `process`, `commit`, `seal`, `register`, `send`, `complete`, `batch` (revision (cz)) |

**PHI defence, two layers:**
1. **At the source:** every attribute goes through `Fields`, which only accepts keys from the `Attr` enum (`sdh.item_id`, `sdh.format`, `sdh.state`, `sdh.stage`, `sdh.error_code`, `sdh.result`, `sdh.reason`, `sdh.causes`, `sdh.thrown_at`, `sdh.thrown_from`, `sdh.sql_state`, `sdh.source_ref`, `sdh.sighting`, `sdh.seq`, `sdh.offset`, `sdh.count`, `sdh.bytes`, `sdh.epoch`, `sdh.table`, `sdh.archive`), with strings or numbers. There is no way to attach a filename or content.
2. **At export:**
   - `AllowListSpanExporter` keeps only those keys, whatever produced the span, and drops span events (exception events) and link attributes.
   - `AuditOnlyLogRecordExporter` exports only `sdh.audit.*` records, with allow-listed attributes, and replaces the body with the event name. Free-text log lines from any library never leave the host.
   - Metrics are created only through `Telemetry`, so their attributes are allow-listed by construction.

### 12.1 Export configuration

- **Endpoint:** `sdh.telemetry.otlp.endpoint` is the collector's OTLP/HTTP base URL; `/v1/traces`, `/v1/metrics` and `/v1/logs` are appended. `sdh.telemetry.otlp.headers` adds request headers (e.g. auth); `timeout` is 10 s; `metric-interval` is 60 s. Unset means no exporters: telemetry stays in-process and audit events still reach the console.
- **What's switched off:** Boot's own OTLP trace and log exporters (`management.tracing.export.otlp.enabled`, `management.logging.export.otlp.enabled`). Every export goes through the filters above. The Micrometer OTLP metrics registry is on, for JVM metrics only (§12.2); until 2026-11-11 it was off too.
- **Meter provider:** Boot builds no OpenTelemetry meter provider (its metrics go through Micrometer), so `file-connector` defines an `SdkMeterProvider` with a periodic OTLP reader. Without it, metrics recorded through the OTel API would go nowhere.

### 12.2 JVM metrics (revision (cx), decided 2026-11-11 with the user)

Boot's Micrometer support registers the JVM's meters in every application (memory per pool, GC, threads, classes, buffers, CPU). They are exported by the Micrometer OTLP registry to `/v1/metrics`, beside the OpenTelemetry meter provider's, through an allow-list of its own. Found needed in the sandbox: the transform stage's heap and the orphan sweep could only be measured with GC logs and thread dumps (STAGES.md §17.10.9, 4e).

- **On with telemetry:** exported whenever `sdh.telemetry.otlp.endpoint` is set; `sdh.telemetry.jvm-metrics: false` turns them off. Endpoint, headers and interval are `sdh.telemetry`'s (`/v1/metrics`, `otlp.headers`, `metric-interval`), and the resource attributes the SDK's, so the JVM's metrics name the same service and pod as the stage's. No `management.otlp.metrics.export.*` setting is read but `enabled`.
- **Names allowed:** those starting `jvm.`, `process.` or `system.` (Micrometer's JVM, process and system binders). Every other meter in the registry (HTTP server, Kafka, Camel, executors) is denied before it is registered there, so it is never exported.
- **Tags allowed:** `area` (heap or non-heap), `id` (a memory pool or buffer pool), `gc`, `action` and `cause` (a collection), `state` (a thread state), and `jvm.info`'s `version`, `vendor` and `runtime`. Any other tag is removed from an allowed meter. None of these can carry a value from a record: they are named by the JVM.
- **Only the OTLP registry is filtered** (`MeterRegistryCustomizer<OtlpMeterRegistry>`), so the meters stay in any other registry in the process, of which there is none today.
- **What it shows:** `jvm.memory.used` and `jvm.memory.max` by pool; `jvm.gc.pause` (count and total: the share of time in GC); `jvm.gc.live.data.size` (the old generation after a full collection: what the heap needs); `jvm.memory.usage.after.gc`; `jvm.threads.live`; `process.cpu.usage`. About 30 series a pod.
- **Not changed:** the stage's own metrics (`sdh.*`), on the OpenTelemetry API, still go only through `Telemetry` (§12, PHI defence). Beside them the OpenTelemetry SDK has always sent a few of its own, about its exporters (`otel_sdk_metric_reader_collection_duration`, and the span batcher's `processedSpans` and `queueSize`), with only technical attributes (component, processor type, dropped).
- **A run-time library:** the registry needs `opentelemetry-proto` at run time. `file-connector` declared it for its tests only, and Maven's nearest declaration wins, so the splitter's image left it out and the splitter failed at startup (`NoClassDefFoundError`); it is now `runtime` there. The tests didn't see it, having it on their classpath.
- **Checked in the sandbox (2026-11-11):** every stage sends its JVM series (67 to 71 each), with only the tags above besides `service_name` and `job`; no other name is new. The first readings of the old generation after a full collection: 36 MiB in the splitter, 38 in the convert stage, 60 in a transform pod; `check` passed.

**Tests:**
- **`FileProcessorTest`:** installs an SDK with in-memory exporters. It checks the span tree (including `publish.batch` parented across threads), the error code on a failed file, the audit events and the metric counts, and that no key outside the allow-list and no filename or record content appears anywhere.
- **`ExportFilterTest`:** covers both export filters.
- **`JvmMetricsExportTest`:** registers Micrometer's JVM, thread and processor binders, and meters that must not leave, through the OTLP registry's filter: the JVM's meters pass with their pools, collectors and states; no other name passes, and no other tag, even on a meter named for the JVM. The registry takes `sdh.telemetry`'s endpoint, headers, interval and resource, and sends nothing without an endpoint or with `jvm-metrics: false`.
- **`FullStackIT`:** exports to a real `otel/opentelemetry-collector-contrib:0.162.0`. It checks that traces, metrics and audit events arrive, and that none contains the PHI marker or a filename.

### 12.3 Durable audit journal (revision (eg), built)

[HIPAA.md](HIPAA.md) §8.1 item 1. The OTLP export (§12.1) is best effort; the journal is the record.

- **Where:** three tables in the stage's registry schema (split, convert, transform), or beside the lease table (landing), made if missing (`AuditTables`): `sdh_audit_chain` (one row a process: chain ID, source such as `convert/<id>`, pod, started, last seq and hash, updated, closed), `sdh_audit_event` (chain, seq, time, name, severity, attributes as JSON, hash), `sdh_audit_seal` (chain, seq, time, the JWS). Indexes on the events' time, item and record ((lh)) and the chains' last write. The journal holds what the events hold, so no PHI, and is read without any PHI key.
- **The chain:** each entry's hash is SHA-256 over the previous hash (32 zero bytes for the first), the chain ID, seq, time (to the microsecond), name, severity and the sorted attributes, each field length-prefixed (`AuditEntry`). A batch of entries and the chain's head are written in one transaction.
- **Seals:** every `seal-interval` (1 minute) and at close, the writer signs `{chain, seq, hash, iat}` with the stage's signing key: in the pods through `PodSigner`, with the pod's statement in the header. The admin has no signing key, so its chains are unsealed.
- **Never dropped:** appends go to a queue of `capacity` events (50,000), written in batches of `batch-size` (500) by the daemon thread `sdh-audit-journal`. A failed write is retried with backoff from 1 s to 30 s (`audit.journal_write_failed`); a full queue makes the emitter wait (`audit.journal_waiting` every 30 s). At close the writer has 10 s to finish (1 s if its last write had failed already), and makes no retry once closing has begun: a write that fails then, or a writer still busy at 10 s, logs `audit.journal_not_closed` with the count unwritten, and the chain stays open (with the database out of reach, waiting only holds up the stop). Events emitted before a journal is installed (up to 1,000) are written first.
- **Verify** (`AuditTrail.verify`): each chain is read from its start, streamed. Changes: `GAP` (seqs missing), `BROKEN` (an entry's hash doesn't follow), `HEAD_MISSING` (the head names entries that aren't there), `HEAD_MISMATCH`, `SEAL_INVALID` (not the stage key's signature), `SEAL_MISMATCH` (a seal over a different hash), `SEAL_ORPHAN` (a seal past the last entry), all read from one snapshot (revision (fm)). Warnings: `UNSEALED_TAIL`, `UNCLOSED` (not written for `--stale` minutes and never closed). Deleting a whole chain leaves no trace in the journal; the SIEM's copy, keyed by `sdh.chain_id`, shows it.
- **Settings** (`sdh.telemetry.journal`): `enabled` (true), `capacity`, `batch-size`, `seal-interval`, `linger` (0: a batch waits up to that long for more events, up to `batch-size`, before it is written; closing doesn't wait. Added 2026-11-23: without it a busy stage writes about two events a transaction, adding 30% to Postgres' CPU an item, and 100 ms takes that away; PERFORMANCE.md §13). The journal uses the lease database's settings, with one more connection a process.
- **The archive** (revision (jc)): every entry copied, with its hash and seal, to an object store outside the
  database that locks it (`AuditArchive`, `AuditArchiver`, `sdh_audit_archived`); `audit-verify --archive` checks the
  journal against it, and `audit-prune` waits for it. Settings `sdh.telemetry.journal.archive`: `location`,
  `properties` (the store's file IO, as a catalog's), `interval` (60s), `segment-entries` (20000). The buyer's part:
  HIPAA-OPERATIONS.md §3.4.

## 13. Performance

| Pipeline stage | Concurrency |
|---|---|
| Reader | 1 thread, sequential; `FileChannel` with 4 MiB direct buffers |
| Splitter | 1 thread |
| Hash, compress, encrypt | worker pool sized to CPU cores, at most 4 × workers records in flight; records over one chunk run inline on the writer thread |
| Iceberg writer | 1 thread (the splitter's), writes in seq order |
| Sealing messages | its own pool, also sized to CPU cores. It used to share the encrypt pool, so a batch's 10,000 sealing jobs queued ahead of the next batch's encryption and splitting stalled (§13.1) |
| Publishing | one background thread per pipeline sends in seq order; the adapter's futures carry concurrency |

- **Reads per file:** each file is read **twice**, once to split and once to archive. This trade keeps both phases simply resumable, and the second read is sequential I/O.
- **Throughput:** measured in §13.1. The original expectation (disk or object-store bound for large files, HMAC and encryption bound for small records) was wrong on both counts: large records are bound by the single split-and-write thread, and small ones by per-message public-key crypto.

### 13.1 Measured throughput (built)

The performance tests measure throughput, per-item latency and memory use of each part of the consolidated pipeline, in the same columns, so the parts can be compared. They are a Maven profile: `./mvnw -Pperf -pl landing-connector,file-connector -am verify` (unit tests are skipped). Decided 2026-11-05 with the user: the real landing node and the real splitter, each in process; per stage plus end to end; bulk files plus many small documents; shared columns plus a summary; end to end by replay; and the core benchmark kept as the split micro-benchmark.
- **Not part of any normal build:** only `-Pperf` includes `*Perf.java`. The default build and `-Pit` never run them, because their results depend on the machine.
- **The stages,** in build order, chosen with `-Dperf.stages` (default `core,landing,split`):
  - **core** (`connector-core` `ThroughputPerf`): split, encrypt and store one landed bulk file per format through the ingest path as the splitter assembles it, without Spring or Camel. Landing the file is done first and not timed, so its MiB/s is the old "split phase" column of the results below. It stays the place to compare formats, recipient keys and heap sizes;
  - **landing** (`landing-connector` `LandingPerf`): the real landing node, started per run with its production settings: Spring, Camel, the lease, the ledger and the landing tables. The broker is a Camel queue that notes when each `item.landed` arrives;
  - **split** (`file-connector` `SplitterPerf`): the real splitter, started per run the same way, its broker also a Camel queue (bounded, so a full queue holds the splitter up). It lands the same items itself, untimed, then sends their `item.landed` messages with the gaps the landing run recorded. It then writes **end to end** rows: each item's landing latency plus its splitting latency.
- **Why end to end is a replay:** both apps' JARs are Spring Boot repackaged, so neither module can load the other app, and one JVM running both would mix their memory figures. The landing stage writes `timeline-<workload>-<intake>.csv` (each item's size, when it became available and when it was announced, from the run's start); the split stage replays it. Without a timeline the split stage sends at the workload's own schedule and writes no end to end.
- **The workloads** (`-Dperf.workloads`, default all three), seeded, so both apps get the same bytes:
  - **bulk-ccda** and **bulk-x12:** one file of `perf.size` (default 1 GiB) each, as generated for the core stage, through a directory intake;
  - **small-ccda:** `perf.items` (default 1000) single C-CDA documents of 50–350 KB arriving at `perf.rate` a second (default 10; 0 for all at once), through each of `perf.intakes` (default `directory,http`). Each document's size is unique (trailing newlines), so an `item.landed`, which carries only the size, names its document.
- **The intakes:** a read-write directory with `ready: marker`, each item moved in and then its `.done` marker written; and HTTP push with mTLS, at most 32 pushes in flight, a 503 sent again. HTTP push takes small items only, so bulk files go through the directory.
- **Latency per item:**
  - landing: from available (marker written, or push sent) to its `item.landed` at the broker;
  - split: from its `item.landed` sent to its `item.split` at the broker (`file.completed` before step 4d);
  - end to end: the two added, so it includes queueing in both apps;
  - core: a single file, so its latency is its wall time and isn't given.
  Reported as p50, p95, p99 and max (nearest rank).
- **Throughput and cost:** wall time from the first item available to the last done; MiB/s, items/s and records/s; average cores used and the busiest thread's share of wall time; stored bytes against source bytes (core only).
- **Memory:**
  - heap after GC, peak: the most heap still in use right after a collection, from the collectors' notifications. This is the closest measure of need; it is an upper bound, because a young collection leaves old garbage in place;
  - heap in use, peak, sampled every 50 ms; G1 grows towards the maximum, so this shows the heap given more than the heap needed;
  - direct (off-heap) buffers, peak;
  - process resident memory (RSS), peak, which is what a container limit sees;
  - bytes allocated and the allocation rate;
  - the share of wall time in GC pauses, and the number of full collections.
  For the landing and split stages these cover the whole JVM: the app with its Spring and Camel, plus the test's own feeding, which is small.
- **What they check:** every item is announced and completed, with no fatal exit; the core stage also checks each file's record and message counts, and that every record converts to JSON (none falls back to raw).
- **Brokers** are stand-ins that take each message at once, so broker latency isn't included; every message is still sealed and signed.
- **How to run them:** `scripts/perf.sh` wraps the profile and prints the summary. NetBeans has six custom actions (`nbactions.xml`, root project > Run Maven):
  - **Performance test (pipeline: core, landing, split):** every stage at the defaults, 1 GiB heap (as in a 2 GiB Kubernetes container, §14.1);
  - **Performance test (pipeline, quick):** 64 MiB bulk files, 100 small documents at 20 a second; a check that every stage runs, in a few minutes;
  - **Performance test (landing)** and **(landing, quick):** the landing node only; its timelines are kept for a later split run;
  - **Performance test (core: split, encrypt, store):** the micro-benchmark alone;
  - **Performance test (pipeline, 512 MiB heap):** the smallest comfortable heap.
- **Options:** `-Dperf.size=4GiB`, `-Dperf.items`, `-Dperf.rate`, `-Dperf.workloads`, `-Dperf.intakes`, `-Dperf.formats=ccda,x12,csv` (core), `-Dperf.storage=s3` (SeaweedFS in the minikube VM), `-Dperf.recipient=rsa` (core), `-Dperf.heap=512m` (default 1024m).
- **Output,** in `target/perf/` at the root, shared by every stage:
  - printed at the end of each stage (in NetBeans, the Output window);
  - `pipeline-summary.md`: for each workload, the latest landing, split, end-to-end and core rows side by side, with when each ran;
  - `<stage>.md`: each stage's latest run, as throughput, latency and memory tables;
  - `history.csv`: one row per stage, workload and intake per run, with the settings, kept until `mvn clean`; `latest.csv` holds the latest of each for the summary. A history with older columns is kept beside the new one as `history-<time>.csv`.
**Pipeline stages, 2026-11-05** (the defaults: 1 GiB bulk files, 1000 small C-CDA documents of 194 MiB in all at 10 a second, P-256, local disk, 1 GiB heap; AMD Ryzen 9 8945HX, Java 26.0.2; single run):

| Workload | Intake | Stage | Items/s | MiB/s | Latency p50 / p95 / max, s | Heap after GC, peak MiB | Avg cores |
|---|---|---|---:|---:|---|---:|---:|
| bulk C-CDA | directory | landing | – | 118 | 8.7 | 203 | 1.0 |
| | | split | – | 54 | 18.9 | 610 | 4.1 |
| | | end to end | – | 37 | 27.6 | – | – |
| | – | core | – | 54 | – | 585 | 3.8 |
| bulk X12 | directory | landing | – | 107 | 9.5 | 250 | 1.0 |
| | | split | – | 34 | 30.5 | 890 | 16.6 |
| | | end to end | – | 26 | 40.1 | – | – |
| | – | core | – | 33 | – | 897 | 16.3 |
| small C-CDA | directory | landing | 9.6 | 1.9 | 1.4 / 4.2 / 4.8 | 212 | 0.6 |
| | | split | 1.25 | 0.24 | 316 / 659 / 699 | 150 | 2.3 |
| | | end to end | 1.24 | 0.24 | 317 / 663 / 704 | – | – |
| small C-CDA | HTTP | landing | 8.3 | 1.6 | 3.8 / 4.0 / 4.1 | 139 | 0.8 |
| | | split | 0.64 | 0.12 | 681 / 1,358 / 1,435 | 174 | 2.5 |
| | | end to end | 0.64 | 0.12 | 684 / 1,362 / 1,439 | – | – |

- **Bulk files:** the app splits at the core benchmark's speed (54 against 54 MiB/s for C-CDA, 34 against 33 for X12), so Spring, Camel and the broker hand-off cost nothing measurable. Landing is two to three times faster than splitting and runs on about one core.
- **Small documents, landing:** the node keeps up with 10 a second only just; in the quick run it took about 10 a second when offered 20. Each item pays its own commits to the landed-items table and the ledger, about 100 ms. Through HTTP latency is steadier (p50 3.8 s against 1.4 s) because pushes queue at the writer lock instead of in the directory.
- **Small documents, splitting: the bottleneck.** 1.25 items a second through the directory and 0.64 through HTTP, against 10 arriving; in the quick run, with 100 items, it was about 4.4. Latency grows with the backlog to 12 and 24 minutes. Two causes to look at, not yet fixed:
  - `landed_items` is partitioned by day, so finding one item by ID reads every manifest of the day, about one per landed item. The test lands all 1000 before replaying, with maintenance off; in production, maintenance rewrites manifests only hourly, so a busy day grows the same way;
  - the HTTP run, the second small run on the same splitter catalog, was twice as slow as the directory run with the same items, although each run drops its namespaces. Something outlasts the drop, or grows with runs, and is to be found.
- **Memory:** every stage stays under 900 MiB of heap after GC, with no full collections; RSS peaks at 2.2 GiB for the splitter on small documents.

- **Before 2026-11-05** the test was the core stage alone, timed from landing the file to its last commit, with its output in `connector-core/target/perf/`. The results below are from that test.

**Results, 2026-10-29:** 1 GiB per format; AMD Ryzen 9 8945HX (16 cores, 32 threads), Java 25.0.4. Iceberg on local disk, JDBC catalog. After the sealing-pool fix, before JSON conversion (§6.4); the conversion run follows the table.

| Recipient key | Format | Records | MiB/s | Records/s | Split phase MiB/s | Archive MiB/s | Avg cores | Busiest thread | Stored ÷ source |
|---|---|---:|---:|---:|---:|---:|---:|---|---:|
| P-256 | C-CDA | 5,259 | 118 | 604 | 273 | 206 | 3.6 | main 93% | 0.50 |
| P-256 | X12 | 475,907 | 40 | 18,795 | 52 | 177 | 18.5 | main 59% | 0.93 |
| P-256 | CSV | 3,767,820 | 7 | 24,434 | 7 | 145 | 23.1 | sdh-seal 69% | 1.79 |
| RSA-3072 | C-CDA | 5,259 | 119 | 612 | 280 | 207 | 3.1 | main 94% | 0.50 |
| RSA-3072 | X12 | 475,907 | 61 | 28,357 | 91 | 185 | 9.8 | main 81% | 0.93 |
| RSA-3072 | CSV | 3,767,820 | 13 | 48,607 | 15 | 139 | 14.9 | main 58% | 1.79 |

**With JSON conversion (§6.4), P-256, same machine, single run:**

| Format | MiB/s | Records/s | Split phase MiB/s | Avg cores | Busiest thread | Stored ÷ source | Change in records/s |
|---|---:|---:|---:|---:|---|---:|---:|
| C-CDA | 100 | 514 | 204 | 5.8 | main 88% | 0.49 | −15% |
| X12 | 36 | 16,808 | 45 | 18.0 | main 55% | 1.01 | −11% |
| CSV | 6 | 23,490 | 7 | 22.8 | sdh-seal 68% | 1.58 | −4% |

C-CDA pays most: the schema-driven XML conversion cuts the split phase from about 275 to about 205 MiB/s and spreads work onto the encrypt workers (5.8 cores against 3.6). For X12 and CSV, message sealing still dominates, so conversion is a small share. CSV now stores 1.6× its size instead of 1.8×, because the header is no longer prepended to each record; X12 grows from 0.93 to 1.01 because JSON is wordier than segment text. Archive speed is unchanged.

**Full matrix with conversion, 2026-10-29** (after the security overrides and the Azure HTTP client change, revisions ab and ac; same machine, single runs, so differences under about 5% are noise):

| Run | C-CDA MiB/s | X12 records/s | CSV records/s |
|---|---:|---:|---:|
| P-256, local disk | 105 | 16,922 | 23,884 |
| RSA-3072, local disk | 100 | 25,778 | 46,187 |
| P-256, S3 (SeaweedFS in the VM) | 88 | 13,037 | 15,372 |

- **Current dependencies:** P-256 on local disk matches the earlier conversion run (100 MiB/s, 16,808 and 23,490), so revisions ab and ac cost nothing measurable.
- **RSA with conversion:** CSV 1.9× and X12 1.5× faster than P-256, as before conversion; C-CDA is unchanged, because it isn't bound by per-message crypto.
- **S3 with conversion:** 16% slower than local disk for C-CDA, 23% for X12 and 36% for CSV. Before conversion, S3 was close to local disk. SeaweedFS runs in the minikube VM on the same host, and the CSV and X12 runs use all the host's cores, so part of this is SeaweedFS competing for CPU rather than S3 itself. A real object store, on separate hardware, hasn't been measured.

**Heap sizing, 2026-10-29** (P-256, local disk, with the row-group fix below):

| Heap | C-CDA MiB/s | X12 records/s | CSV records/s | GC pause % (C-CDA / X12 / CSV) | Full GCs |
|---|---:|---:|---:|---|---:|
| 1536 MiB | 109 | 17,362 | 23,863 | 4.7 / 3.7 / 3.7 | 0 |
| 1024 MiB | 98 | 15,481 | 22,465 | 4.7 / 5.4 / 4.9 | 0 |
| 768 MiB | 96 | 16,501 | 21,473 | 6.6 / 5.6 / 5.5 | 0 |
| 512 MiB | 94 | 15,952 | 21,927 | 8.1 / 6.5 / 6.1 | 0 |
| 384 MiB | 94 | 15,424 | 21,160 | 12.2 / 6.8 / 6.2 | 0 |

- **Every size down to 384 MiB completes.** Going from 1536 to 512 MiB costs about 14% on C-CDA and 8% on X12 and CSV, as GC pauses grow. At 384 MiB, C-CDA spends 12% of its time in GC pauses. With 1536 MiB, G1 still uses what it is given (peak heap in use 660–1,480 MiB), so peak heap doesn't measure need.
- **Recommendation:** 512 MiB is the smallest heap that is comfortable; 1 GiB loses under 10%.

**Memory use, 2026-10-30** (the NetBeans actions' settings: 1 GiB each of C-CDA and X12, P-256, local disk):

| Max heap | Format | MiB/s | Records/s | Heap after GC, peak MiB | Heap in use, peak MiB | Process RSS, peak MiB | Allocated GiB | GC pause % |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1536 MiB | C-CDA | 100 | 516 | 686 | 1,471 | 1,798 | 35.6 | 5.2 |
| 1536 MiB | X12 | 34 | 15,992 | 290 | 1,484 | 2,041 | 91.8 | 3.8 |
| 512 MiB | C-CDA | 94 | 483 | 357 | 487 | 888 | 35.6 | 7.3 |
| 512 MiB | X12 | 33 | 15,434 | 205 | 496 | 1,138 | 91.8 | 6.8 |

- **What the pipeline needs:** with a tight heap, at most about 360 MiB is still in use after a collection for C-CDA and 200 MiB for X12. With more room, G1 collects later, so the same run shows 690 MiB.
- **Process memory is well above the heap.** RSS is the heap plus about 350–650 MiB: metaspace, JIT code, a thread stack per encrypt worker (32 here) and native libraries. Direct buffers stayed at 0.
- **The Kubernetes sizing is tight.** The README's manifest gave the container 2 GiB with the heap at 75% of it (§14.1, `MaxRAMPercentage=75`), which is 1.5 GiB. At that heap this test's JVM already reaches 2.0 GiB RSS on X12. The real app adds Spring, Camel and the broker clients, and `sdh-admin` (`-Xmx512m`) is meant to run beside it in the same container. A large file could take the pod over its limit, and Kubernetes would kill it. **Changed (revision af):** the heap is now half the limit, `MaxRAMPercentage=50`, so 1 GiB in the same 2 GiB container. That costs under 10% (above) and leaves about 1 GiB for the JVM's own memory and an operator command.
- **Allocation:** the run allocates about 35 times the input for C-CDA and 90 times for X12, mostly short-lived buffers per record. G1 copes (under 8% in pauses even at 512 MiB), but it is the place to look if GC time grows.
- **What the first heap trial found** (two fixes, revision ad):
  - **The archive buffered far more than a row group.** The first trial failed at 768 and 512 MiB, and even at 1536 MiB every run had 2–6 full collections. Each archive row is an 8 MiB ciphertext chunk, and Iceberg's Parquet writer first checks the row group's size after 100 rows: about 800 MiB in memory before the 128 MiB limit is checked. The writers now check after every row (`IngestTables.WRITE_OVERRIDES`, set at write time so existing tables get it too). After that, full collections are gone at every size, and throughput at 1536 MiB is unchanged.
  - **The out-of-memory error was hidden.** The runs reported Parquet's "Cannot return unfinished footer" instead. When a batch's Parquet file failed part-way, the cleanup closed it again, and Parquet refuses a second close of a failed writer; that error replaced the real one. Both cleanup paths (`Archiver` and `RecordBatchWriter`) now never throw, and `AbandonedBatchTest` checks that the original error is the one reported. In production this would have shown a misleading Parquet error for any write failure part-way through a file.

**C-CDA tree, 2026-11-01** (revision al; 1 GiB of C-CDA, P-256, local disk, Java 26.0.2, same machine). Before is `b9fda58`, after is `ddae8a2`, each in its own worktree on the same disk, run alternately:

| | Before | After |
|---|---:|---:|
| MiB/s, 4 runs at 1 GiB heap | 120, 121, 124, 119 | 125, 124, 126, 103 |
| MiB/s, median | 120.5 | 124.5 |
| Allocated GiB | 33.0 | 30.3 |
| Heap after GC, peak MiB (1 GiB / 512 MiB heap) | 453 / 366 | 410 / 302 |
| GC pause % (1 GiB / 512 MiB heap) | 4.4 / 6.2 | 2.6 / 3.9 |
| Process RSS, peak MiB (1 GiB / 512 MiB heap) | 1,424 / 878 | 1,403 / 915 |

- **Speed is unchanged:** the medians are 3% apart, within the noise. The 103 is one slow split phase (5.6 s against about 4.0 s).
- **Less allocation and GC:** 8% less allocated (the same in every run), and about 40% less time in GC pauses at either heap (the memory rows are one run each). The heap still in use after a collection is 10–17% lower.
- **A small gain here, a large one for large documents:** these records are 50–350 KB, where the tree was a small part of the pipeline's memory. A 64 MB document of structured entries needs 60% less to convert (§6.4).
- **Run comparisons from the same filesystem.** The first comparison ran the old code from a worktree under `/tmp` (ext4) and the new code from the project folder, which is on an encrypted home directory (ecryptfs). The new code then looked 10% slower in both phases, even archiving, which doesn't use the converter. The warehouse is written under the checkout's `target/perf`, so its disk is part of the result.

**Source positions, 2026-11-02** (1 GiB of C-CDA and of X12, P-256, local disk, Java 26.0.2, same machine). Before is `a8049fe`, positions is `89284da` (line and column on C-CDA elements and on record origins), and fixed is `89284da` with the two fixes below. Each is a copy under `/tmp`, run alternately; the rows come from the same session, so compare within a row:

| | Before | Positions | Fixed |
|---|---:|---:|---:|
| C-CDA MiB/s, 1 GiB heap | 124, 125, 126 | 110, 115, 115 | — |
| C-CDA MiB/s, 1 GiB heap (another session) | 134, 134, 135 | — | 124, 126, 82 |
| C-CDA MiB/s, 512 MiB heap | 121, 127, 124 | — | 114, 119, 113 |
| C-CDA split phase, s | 3.8–4.0 | 5.0–5.1 | 4.2–4.3 |
| C-CDA allocated GiB | 30.3 | 33.9 | 33.9 |
| C-CDA heap after GC, peak MiB (1 GiB / 512 MiB heap) | 397–431 / 261–272 | 467 / 241 | 459–477 / 260–315 |
| C-CDA process RSS, peak MiB (1 GiB / 512 MiB heap) | 1,393–1,429 / 886–902 | 1,400 / 894 | 1,400–1,442 / 880–884 |
| X12 records/s | 19,526–19,931 | 19,115 | 19,135–19,372 |
| Stored ÷ source (C-CDA) | 0.49 | 0.54 | 0.54 |

- **Positions cost C-CDA 9–12%, all in the split phase** (about 1.2 s more per GiB). The archive phase is unchanged, as are X12 (−3%, the noise level) and CSV.
- **Most of it was counting lines on the split thread.** `RecordOrigins` reads the file a second time to find each record's line and column. It ran on the split thread, the one that bounds C-CDA, and `LineCounter` counted a byte at a time (0.6–1.0 s per GiB). With origins turned off, the split phase was 4.1–4.4 s. Two fixes:
  - `LineCounter` counts a block with local variables: 0.45 s per GiB;
  - a background thread (`sdh-lines`) counts the file ahead of the split thread and leaves a mark every 64 KiB, for at most 64 MiB ahead. The split thread starts from the last mark before each record, so for C-CDA it counts at most 64 KiB a record instead of the whole file. Positions are the same whether the marks are ahead or not (`RecordOriginsTest`).
- **What's left, about 7%, is the positions themselves.** Every element gains `#line` and `#col`, so the JSON is 10% larger and allocation 12% higher, and the encrypt, zstd and Parquet work grows with it. Dropping them would change mapping `ccda/2`; not worth it for 7%.
- **Memory:** RSS is unchanged at both heaps; the heap still in use after a collection is up to about 10% higher. 512 MiB stays comfortable. The background count adds one thread, a 64 KiB buffer and at most 1,024 small marks.
- **The 82** is one slow run (split phase 8.5 s, main thread 61% busy, so waiting rather than working); it didn't recur in three more runs.

**In the cluster** (`scripts/k8s-minikube.sh`, then a 400 MiB C-CDA file, 2,073 records, through the README's Deployment with its 2 GiB limit; 4 CPUs, SeaweedFS and Kafka in the same VM; runs alternated):

| Image | Time, s | Container memory, peak MiB | Restarts |
|---|---:|---:|---:|
| Before | 10.1, 10.0 | 1,394, 1,389 | 0 |
| Fixed | 10.3, 9.6 | 1,350, 1,345 | 0 |

The cluster is bound by its 4 CPUs and its in-VM storage, so it shows no difference in speed, and memory stays well within the limit. All of the deployment checks pass.

On S3 (SeaweedFS inside the minikube VM, P-256) the results were close to local disk: C-CDA 103 MiB/s, X12 15,298 and CSV 19,490 records/s. Uploads are not the limit, and SeaweedFS's own CPU use in the VM takes from the same host. Before the sealing-pool fix, P-256 gave X12 15,048 and CSV 19,859 records/s.

**What bounds each case:**
- **Large records (C-CDA): the single split-and-write thread**, busy 93% at about 270 MiB/s. Splitting, Parquet writing and multi-chunk record encryption all run on it; the workers are mostly idle. The archive pass runs at about 200 MiB/s. Neither is near disk speed. Input files were in the page cache, so disk reads weren't measured.
- **Small records (X12, CSV): public-key crypto for every message.** A CPU profile of the CSV run put about 90% of CPU in P-256 arithmetic. Timed separately on one core:
  - ECDH key agreement: 390 µs;
  - ES256 signature: 95 µs;
  - ephemeral key generation: 70 µs.

  That's about 0.55 ms per message: the ECDH-ES encryption about 85%, the signature about 15%. Splitting, hashing, record encryption, zstd and Parquet are a few percent together.
- **RSA-3072 recipients** (already supported by the contract, §10) cost the connector about 55 µs per message to encrypt instead of about 460 µs: CSV is 2× faster, X12 1.5×. Readers pay the difference: RSA-3072 decryption is about 2.1 ms per message against about 0.4 ms for ECDH. With RSA, CSV is no longer CPU-bound (15 of 32 cores, no thread saturated), so the next limit is coordination between stages.
- **Stored ÷ source:** CSV stores 1.8× its size, because the header is prepended to every record and each row carries an ID, keys and GCM overhead. X12 is 0.93, with an envelope added to every transaction. C-CDA compresses to 0.5.
- **Peak heap:** G1 uses what it is given, so peak heap in use doesn't show need; the heap-sizing table above does. In-flight data is bounded (§13).

**Ways to go faster on small records** (not decided; §16 item 8):
1. RSA-3072 recipient keys: configuration only, about 2× for CSV, but readers pay about 5× more per message to decrypt.
2. A native crypto provider for P-256 (for example Amazon Corretto Crypto Provider, built on AWS-LC). Likely several times faster for ECDH and signing; not tried.
3. One message per committed batch instead of per record. This cuts sealing by up to 10,000× but changes the contract and how downstream consumers work.
4. Reusing the ephemeral ECDH key across messages would remove most of the cost. It breaks RFC 7518's rule that each key agreement uses a new ephemeral key, so it's not recommended.

## 14. Configuration

Bound to `ConnectorProperties`. Secrets come from environment variables, which Spring maps automatically (e.g. `SDH_CRYPTO_KEYSTORE_PASSWORD`, `SDH_CRYPTO_KEYS_SIGNING_PASSPHRASE`, `SDH_LEASE_JDBC_PASSWORD`), or from a `configtree:` mount. Values shown are defaults where they exist.

```yaml
sdh:
  connector-id: file-connector
  encrypt-workers: 0              # 0 = one per CPU core
  landing:                        # what the splitter reads (§5.3.12)
    intake: claims                # item.landed for other intakes is refused
    queue-uri: "kafka:sdh.landing.claims?brokers=kafka:9093&groupId=sdh-splitter-claims&autoOffsetReset=earliest&maxPollRecords=1&breakOnFirstError=true"   # §5.3.12
    idle-wait: 5s
    reconcile: { enabled: true, grace: 10m, interval: 15m }   # lost item.landed messages (§5.3.12)
    storage: { catalog-name: sdh, namespace: sdh_landing }   # catalog: defaults to storage.catalog
  split:
    format: ccda                  # ccda | xml | x12 | edifact | fhir | csv | delimited | <plugin>
    boundary: ClinicalDocument    # optional; format default
    options:                      # format options from §6.2, nested keys become dotted names
      namespace: urn:hl7-org:v3
      csv: { header: true }       # → csv.header
      fhir: { ndjson-group-size: 0 }
      delimited: { pattern: "^MSH\\|", mode: START }
    limits: { max-item-bytes: 1TB, max-record-bytes: 512MB }   # omitted = format defaults
    convert: true                 # JSON conversion where the format has a converter (§6.4)
    convert-max-bytes: 64MB       # larger records are stored in their original form, as failed
    convert-memory: 400MB         # heap conversions running at once may share; default 40% of the heap
  storage:
    catalog-name: sdh             # also sent in messages
    namespace: sdh_ingest
    catalog:                      # Iceberg catalog properties, passed through unchanged
      type: rest                  # rest | jdbc
      uri: https://polaris:8181/api/catalog
      warehouse: sdh              # the Polaris catalog name
      rest.auth.type: oauth2
      credential: "sdh-connector:${POLARIS_CLIENT_SECRET}"   # client id:secret, secret from the environment
      scope: PRINCIPAL_ROLE:ALL
      oauth2-server-uri: https://polaris:8181/api/catalog/v1/oauth/tokens
      io-impl: org.apache.iceberg.aws.s3.S3FileIO   # or ...gcp.gcs.GCSFileIO, ...azure.adlsv2.ADLSFileIO (§8.1)
      s3: { endpoint: "https://seaweedfs:8333", path-style-access: true }
      client: { region: us-east-1 }
    commit: { max-records: 10000, max-bytes: 512MB, max-interval: 30s }
  lease:
    name: file-connector
    jdbc: { url: "jdbc:postgresql://postgres:5432/sdh?sslmode=verify-full", username: sdh, table: sdh_lease }
    ttl: 60s
    renew-interval: 15s
    safety-margin: 10s
  crypto:
    wrap-provider: local          # local | aws-kms | gcp-kms | azure-keyvault | vault-transit (§7.4)
    sign-provider: local          # same choices, independently
    keystore: { path: /run/secrets/keks.p12 }               # local only; password: SDH_CRYPTO_KEYSTORE_PASSWORD
    keys:
      records-kek: records-kek/1                          # keystore alias, or the KMS key ref
      landed-items-kek: landed-items-kek/1                  # unwrap only
      other-keks: [records-kek/2]                         # local only: rotated to, or still under data (CONTROL-API-DESIGN §15.7)
      inbox: { kid: splitter-2026, pem: /run/secrets/inbox.pem }   # opens item.landed; passphrase: env
      landing-signer: { kid: landing-2026, pem: /run/secrets/landing-signer.pem }   # public key
      signing: { kid: connector-2026, pem: /run/secrets/signing.pem }   # local; passphrase: env
      # signing: { kid: connector-2026, key-ref: "arn:aws:kms:eu-west-1:123456789012:key/…" }   # KMS
    aws: { region: eu-west-1 }                              # aws-kms; credentials: default chain
    gcp: { endpoint: "europe-west1-kms.googleapis.com:443" }  # gcp-kms; credentials: ADC
    vault: { address: "https://vault:8200", token-file: /vault/secrets/token, mount: transit }   # vault-transit
      recipient: { kid: downstream-2026, pem: /run/secrets/recipient.pem, sha256: "ab12..." }
  queue:
    type: kafka                   # kafka | sqs | pubsub | servicebus | eventhubs | artemis | rabbitmq | camel
    uri: "kafka:sdh.records?brokers=kafka:9093&securityProtocol=SSL"
    artemis: { broker-url: "tcp://artemis:61617?sslEnabled=true", username: sdh }
  retry: { max-attempts: 8, initial-backoff: 200ms, max-backoff: 30s }
  telemetry:                      # §12.1; unset endpoint = no export
    otlp: { endpoint: "https://otel-collector:4318", timeout: 10s }   # headers: { Authorization: ... } from env
    metric-interval: 60s
  maintenance:                    # §8.4; runs between items
    enabled: true
    interval: 1h
    manifests: 5m                 # small manifests rewritten between runs
    snapshot-retention: 1h        # with min-snapshots, whichever keeps more; checked every manifests interval
    min-snapshots: 100
    replaced: { hold: 24h, max-hold: 30d }   # files compaction replaced, kept for the stage after (revision (hk))
    compaction: { enabled: true, small-file-fraction: 0.75, min-input-files: 5, max-bytes-per-run: 8GB }
    orphans: { enabled: true, interval: 24h, min-age: 3d }
    retention: { records: 30d }   # unset = keep forever (default); landed items: the landing node's settings
    retention-bounds: { minimum: 7d, maximum: 3650d }   # what the control API may set (CONTROL-API-DESIGN §15.8)
```

Compared with the earlier sketch:
- split options moved under `split.options`;
- object storage settings are plain Iceberg catalog properties, replacing `storage.io`;
- the signing key and recipient are single objects, not a list;
- retention moved to `maintenance.retention`; `lease.store` isn't read yet.

### 14.1 Container images (built)

Each application has two images, built from its jar and the same JVM options: the landing node (`landing-connector`), the split stage (module `file-connector`, images `sdh/split-stage`) and the convert stage (`convert-stage`). They are deployed separately, with the queues between them on the customer's broker; [DEPLOYMENT.md](DEPLOYMENT.md) gives the reasons and the shapes considered.

| Image | For | Built from | Base | Shell | Size |
|---|---|---|---|---|---|
| **Service** (`sdh/landing-connector-service`, `sdh/split-stage-service`, `sdh/convert-stage-service`) | our own hosted service only; never given to customers | `<module>/Dockerfile` | `eclipse-temurin:25-jre-noble` (Ubuntu) | yes; the stages' have `sdh-admin` | about 513 MB |
| **Customer** (`sdh/landing-connector`, `sdh/split-stage`, `sdh/convert-stage`) | distribution to customers | the distribution kit's `container/Dockerfile` plus the OS inventory step (§14.3) | `gcr.io/distroless/java25-debian13:nonroot`, pinned by digest (§14.5) | no | about 437 MB |

**From Maven:** `./mvnw -Pimages -pl landing-connector,file-connector,convert-stage -am verify -DskipTests`, or the NetBeans action **Build container images (all apps, into the VM)**, builds all six images into the minikube VM from what that build packaged, after the attribution checks of §14.2, and stops the VM afterwards (`-Dimages.stop-vm=false` keeps it). Each application's `images` profile runs `${sdh.build-image} <its folder> customer` and then `service`, with `SDH_SKIP_MAVEN=1` (`sdh.build-image` is `scripts/build-image.sh` here, the build kit's in a project built on this one). Signing and pushing a release is `scripts/sign-release.sh` (§14.4).

`scripts/build-image.sh [file-connector|landing-connector|convert-stage|<module folder>] [service|customer]` runs Maven and then `docker build` against the minikube VM's Docker daemon (the application defaults to `file-connector`, also called `split` or `splitter`, `landing` names the landing node and `convert` the convert stage; override the tag with `SDH_IMAGE`, the customer base with `SDH_JAVA_IMAGE`; extra arguments go to `docker build`). The landing images differ from the split stage's only in the jar, the labels, the intake mount point `/data/intake`, and having no operator commands; the convert stage's differ only in the jar, the labels and its operator commands (`status` alone). Both images run as uid/gid 10001 with a read-only root filesystem and the same mounts, so the Kubernetes settings below apply to both. What follows describes the service image; §14.3 describes the customer image's differences.

- **Base:** `eclipse-temurin:25-jre-noble`, with `25-jdk-noble` for the build stage, both pinned by digest in `docker/base-images.env` (§14.5). The Dockerfile's own defaults are the bare tags, for a plain `docker build`.
- **Layers:** Spring Boot's `-Djarmode=tools extract --layers`, copied as four layers with dependencies first, so a code change rebuilds a few hundred KB rather than 200 MB. The image is about 513 MB.
- **User:** uid/gid 10001 (`sdh`), with no home directory or login shell. Everything under `/app` is root-owned and read-only to it. Nothing in the splitter's image belongs to it; in the landing image, only the intake mount point `/data/intake`.
- **Operator commands:** `/usr/local/bin/sdh-admin` runs `admin` (§11.4) with the same JVM options and `-Xmx512m` (`@/app/admin.args`), so it fits beside the connector's JVM: `kubectl exec -it <pod> -- env SDH_OPERATOR=alice sdh-admin status`. With a read-only root filesystem, restore into `/tmp` and read the file from there (`kubectl cp` with the service image; through `kubectl debug` with the customer image, §14.3). As a one-off container, arguments after the image name go to the app: `docker run … <image> admin status`.
- **Legal:** `/app/legal/` holds `LICENSE`, `NOTICE`, `THIRD-PARTY.txt` and `licenses/`, extracted from the jar at build time, and `os-packages.txt`, the OS package inventory generated in the final stage (§14.2). The OCI labels give the vendor (Smile Digital Health Inc.), `org.opencontainers.image.licenses=LicenseRef-Proprietary` and a pointer to these files. The JRE's notices stay in `/opt/java/openjdk/legal` and the OS packages' in `/usr/share/doc`.
- **Health:** there is no health endpoint. Only a landing node with an HTTP push intake listens at all, on its push port (§5.3.15). The process is the health signal: fatal conditions exit with status 70 (`FatalExit`) and the orchestrator restarts it.

**JVM flags.** These are in two argument files, shared by both images and the distribution (`file-connector/src/dist/`): `/app/jvm.options` holds the PHI hygiene flags, which also apply on a host, and `/app/container.options` the container-only settings (heap from the memory limit, `/tmp`, native library paths). `ENTRYPOINT` is `java @/app/jvm.options @/app/container.options -jar /app/app.jar`, and operator commands add `@/app/admin.args`. `JDK_JAVA_OPTIONS` and `JAVA_TOOL_OPTIONS` are read before the command line, so they can add tuning (e.g. `-Xmx`) but can't undo these:

| Flag | Why |
|---|---|
| `-XX:-HeapDumpOnOutOfMemoryError`, `-XX:+ExitOnOutOfMemoryError` | No heap dump; an out-of-memory process exits and is restarted clean |
| `-XX:-CreateCoredumpOnCrash`, `-XX:ErrorFile=/dev/null` | No core dump, and no `hs_err` file (it holds raw memory near the crash) |
| `-XX:+DisableAttachMechanism` | No `jcmd`, so no heap dump on demand |
| `-XX:-UsePerfData` | No `hsperfdata` file in `/tmp` |
| `-XX:MaxRAMPercentage=50` | Heap sized from the container memory limit: half of it. The rest is for the JVM's own memory (about 350–650 MiB: code, metaspace, thread stacks, native libraries) and for an operator command's JVM in the same container. A 2 GiB limit gives a 1 GiB heap (§13.1) |
| `--enable-native-access=ALL-UNNAMED` | Java 25 otherwise warns when libraries load native code |
| `-DZstdNativePath=…`, `-Dorg.xerial.snappy.lib.path/name=…` | zstd-jni (record and Parquet compression) and snappy-java (an optional Kafka codec) load from `/app/native`, unpacked at build time, instead of unpacking themselves into `/tmp`. So `/tmp` can be `noexec`. Other native code (Netty, lz4) falls back to Java when it can't load |

**What the container needs at runtime:**

| Path | Mount | Contents |
|---|---|---|
| `/data/intake` | landing only: the intake directory, shared with whatever delivers files; writable for a read-write source | Files to land (§5.3.11) |
| `/tmp` | writable `emptyDir`/tmpfs; `noexec` is fine | `S3FileIO` stages multipart uploads here before sending them: the same bytes as the object store gets, with record payloads already encrypted. Allow about 1 GiB |
| `/run/secrets` | read-only secret volume | Local mode: the splitter's `keks.p12`, `signing.pem`, `recipient.pem`, `inbox.pem`, `landing-signer.pem`; the landing node's `keks.p12`, `signing.pem` and the splitter's inbox public key (paths are configuration, §14). Mode 0400 or 0440 |
| configuration | ConfigMap via `SPRING_CONFIG_ADDITIONAL_LOCATION`, or `SPRING_APPLICATION_JSON` | `sdh.*` (§14). Passwords and passphrases come from environment variables or a `configtree:` mount |

**Kubernetes.** The splitter's pod settings, as in the customer README's Deployment (§14.3). The landing node's are the same with two replicas (an active node and a standby, both with `SDH_LANDING_STANDBY=true`, so the first to take the lease lands), the intake volume at `/data/intake`, and a 1 GiB memory limit. That Deployment is tested on a Kubernetes 1.37 cluster, in a namespace that enforces the restricted Pod Security Standard (§15.2); `ServiceImageIT` and `CustomerImageIT` apply the same constraints in Docker:

```yaml
spec:
  replicas: 1                          # the lease (§9.3) also stops a second instance
  strategy: { type: Recreate }
  template:
    spec:
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
        fsGroup: 10001                 # secret files become root:10001 0440
        seccompProfile: { type: RuntimeDefault }
      containers:
        - name: file-connector
          image: sdh/split-stage:0.1.0            # or sdh/split-stage-service for our own service
          securityContext:
            readOnlyRootFilesystem: true
            allowPrivilegeEscalation: false
            capabilities: { drop: [ALL] }
          env:
            - { name: SPRING_CONFIG_ADDITIONAL_LOCATION, value: "file:/config/" }
          envFrom:
            - secretRef: { name: file-connector-env }   # keys are variable names: SDH_CRYPTO_KEYSTORE_PASSWORD, ...
          resources: { limits: { memory: 2Gi } }   # heap 1 GiB (MaxRAMPercentage=50, §13.1)
          volumeMounts:
            - { name: tmp, mountPath: /tmp }
            - { name: keys, mountPath: /run/secrets, readOnly: true }
            - { name: config, mountPath: /config, readOnly: true }
      volumes:
        - { name: tmp, emptyDir: { sizeLimit: 1Gi } }
        - { name: keys, secret: { secretName: file-connector-keys, defaultMode: 0440 } }
        - { name: config, configMap: { name: file-connector-config } }
```

Every secret the connector reads from the environment comes from one Secret through `envFrom`, so none can be left out of the pod spec by mistake. The README's first version passed only the lease password; on a cluster the connector exited with `sdh.crypto.keystore.password is required`.

### 14.2 Licensing and third-party attribution (built)

The project is proprietary: `Copyright (c) 2026 Smile Digital Health Inc. All rights reserved.` (`LICENSE`, and `<licenses>`/`<organization>` in the parent POM). The customer image and the distribution tarball are given to customers (§14.3); the service image runs only our own hosted service, which isn't distribution. Third-party licenses (Apache-2.0, MIT, BSD, EPL, GPL) attach their conditions to redistribution, so attribution goes into each artifact for exactly what that artifact bundles. The approach is taken from `healthcare-data-harmonization` (`license-maven-plugin` 2.7.1 plus a `gmavenplus-plugin` 5.1.0 Groovy step), configured in the parent POM's `pluginManagement`.

| Artifact | Bundles | Carries |
|---|---|---|
| Library jars (`connector-contract`, `connector-core`, `connector-kms`, `connector-queue-reader`) | only our classes; dependencies are declared in the POM and fetched by the user's build | `META-INF/LICENSE`, `META-INF/NOTICE` (ours, with the HL7 attribution). A list of dependencies here would describe things the jar doesn't contain, and could be wrong for the versions a consumer resolves; their own bundling step attributes what they ship |
| `landing-connector`, `file-connector` and `convert-stage` jars | every runtime dependency, plus Spring Boot's jar mode tools, which repackaging adds (between 350 and 400 components each at present) | the above, plus `META-INF/THIRD-PARTY.txt` and `META-INF/licenses/` |
| Distribution tarball (§14.3) | the jar, the zstd and snappy native libraries; no JRE | `legal/`: `LICENSE`, `NOTICE`, `THIRD-PARTY.txt`, `licenses/`, copied from the jar's build |
| Customer image (§14.3) | the tarball's contents, plus the distroless base: the Temurin JRE as a Debian package, glibc, the GCC runtime libraries and a few data and font libraries (25 packages) | `/app/legal/`: the tarball's `legal/` files, and `os-packages.txt`, generated by the inventory step: each package's version, source package and source version, and its copyright file in `/usr/share/doc/` |
| WSTL set kit image and archive (the transformer's) | the transform stage's customer image, plus the HL7 FHIR validator (a shaded jar of 101 components) and FHIR packages (CC0-1.0) | the stage's `/app/legal/`, plus `THIRD-PARTY-KIT.txt` (the validator and packages) and `THIRD-PARTY-VALIDATOR.txt` (each of the validator's components, from `wstl-set-kit-notices`, revision (ii)) |
| Service image (§14.1; not distributed) | the jar's contents, native libraries, the Temurin JRE, Ubuntu packages | the same `/app/legal/` files, with `os-packages.txt` generated by `dpkg-query`; the JRE's notices are in `/opt/java/openjdk/legal/` |

Our `LICENSE` and `NOTICE` are added to every jar as Maven resources from the repository root. `NOTICE` credits Health Level Seven for the C-CDA model in `connector-core`, which is derived from the HL7 CDA R2 and SDTC schemas (§6.4), and says where the image's other notices are.

**The licence policy** (`licenses.xml`, the overrides, the copyright lines, the attribution template) is read from `sdh.license.dir`, `src/license/` here. A project built on this one, such as `healthcare-data-transformer`, unpacks `connector-build-kit` and points it at the kit's copy, so every stage is attributed by the same rules from one copy (revision (cu)); it keeps its own `LICENSE` and `NOTICE`.

**`THIRD-PARTY.txt`** has one entry per runtime dependency (test and provided scopes and our own modules excluded), generated from `src/license/third-party.ftl`:
- name, coordinates and project URL;
- its licenses, by canonical SPDX-style name; several names mean a choice;
- for a choice, an `Elected license:` line naming the one we distribute it under (below);
- its own `NOTICE`, copied from its jar;
- every other license, notice or copyright file it ships, wherever it is in its jar, under its path (`--- META-INF/LICENSE.jBCrypt.txt (as shipped by the component) ---`), Apache-2.0 components included. These carry the copyright lines that MIT, BSD and ISC require (the canonical texts only have placeholders), and the licenses of code a component bundles: JSch bundles jBCrypt (ISC) and JZlib, the PostgreSQL driver the OnGres SCRAM libraries, `grpc-netty-shaded` BoringSSL and tomcat-native, `hadoop-shaded-guava` protobuf and others. A file that is just the Apache License 2.0 is named, not repeated; what a LICENSE file adds after it, usually a list of bundled code, is kept. Until revision (bm) only a file named exactly `LICENSE` was read, and none for Apache-2.0 components, so these were missing;
- for a component that isn't offered under Apache-2.0 and ships no license file, its copyright line from `src/license/copyrights.properties`, taken from the project's published LICENSE.
- for a component whose native libraries are built from another project whose license its jar doesn't ship, that project's LICENSE from `src/license/bundled-native/`, named in `src/license/bundled-native.properties` (revision (ex)): AWS-LC 1.47.0 in Amazon Corretto Crypto Provider 2.5.0, BoringSSL `427ec40c` in Conscrypt 2.9.0. Both are OpenSSL forks, so their texts carry the OpenSSL and SSLeay licenses as well as ISC, MIT (fiat) and Apache-2.0. An entry is keyed by the component's version, so a new version fails the build until the bundled version and its text are checked again.

`licenses/<name>.txt` holds one canonical text per license referenced. GPL-2.0 with the Classpath Exception is the GPL text followed by the exception.

**How it is built:**
1. `download-licenses` fetches the texts named in dependency POMs. These are only a fallback, for a license outside the canonical list. `gnu.org` URLs are redirected to the same texts in SPDX's repository, because `gnu.org` was unreachable from the development network and each attempt retried, which added two minutes per module.
2. `add-third-party` writes `THIRD-PARTY.txt`. License names are normalised by `<licenseMerges>`; for example, the Go license (re2j) and the Eclipse Distribution License are BSD-3-Clause texts. `src/license/override-THIRD-PARTY.properties` corrects POMs that are wrong: `javax.annotation-api` declares "CDDL + GPLv2 with classpath exception" as one license. The plugin runs with `force`, because the next step rewrites its output.
3. The Groovy step:
   - replaces each referenced license with its canonical text, fetched from SPDX or apache.org;
   - fills in each component's NOTICE and copyright.
   Texts are matched by exact canonical name, unlike the reference project's substring matching, so MIT-0 never gets the MIT text and BSD-2 never gets BSD-3.

**Changes from the reference setup:**
- third-party attribution only where dependencies are bundled (the reference adds it to every module);
- test and provided scopes are excluded;
- our own modules are excluded;
- canonical names match exactly;
- the Classpath Exception text is fetched;
- the copyright fallback was added;
- download timeouts are shorter.

**Components added by packaging:** Spring Boot's repackaging adds its jar mode tools (`spring-boot-jarmode-tools`, which the service image's Dockerfile uses to extract its layers) without their being a dependency, so the license plugin doesn't see them. `src/license/bundled-by-packaging.properties` lists such components; each application copies their jars to `target/packaging-extras/`, and the Groovy step gives each an entry like any other.

**Licenses that all apply:** where a component holds code under several licenses, each covering part of it, none is elected. `src/license/licenses-apply-together.properties` lists such components, and the Groovy step replaces the `Elected license:` line with `All apply:` and what each covers. At present, JSch: BSD-3-Clause for JSch and its JZlib code, ISC for its jBCrypt code.

**Failing the build:** a dependency with no license in its POM fails `add-third-party` (`failOnMissing`); add it to the override file. A component that isn't offered under Apache-2.0 and has neither a license file in its jar nor a line in `copyrights.properties` fails the Groovy step. So a new MIT, BSD or EPL dependency gets a human look. With `license.strict` (set by `-Pdist` and `-Pimages`), a license text that couldn't be fetched fails the build too; otherwise it leaves a placeholder sentence and a warning, which suits development builds only.

**Checked in each image** (revision (ii)): `scripts/check-image-legal.sh <image> customer|service|kit`, which `build-image.sh` runs on every image it builds, copies `/app/legal/` and the package records out of a created container (no shell needed) and fails on a missing label, our LICENSE or NOTICE, a `THIRD-PARTY.txt` with a placeholder, an undecided choice, a GNU election or a missing text, a customer image without its SBOM, or an installed OS package missing from `os-packages.txt` or without its copyright file. The transformer's own `ThirdPartyAttributionIT` checks the transform stage's jar the same way, and the WSTL set kit's validator against its manifest.

**Checked against the jars** (`ThirdPartyAttributionIT`, in file-connector; no Docker; run by `-Pit`, and by `-Pdist` and `-Pimages` even with `-DskipTests`): for every application's packaged jar, every bundled jar but our own modules has an entry; every license, notice or copyright file in it is in that entry by its path; every choice has an election that isn't a GNU license, or an `All apply` line; and every license text referenced is present and not a placeholder. It found Spring Boot's jar mode tools unattributed when first run. `ServiceImageIT` and `CustomerImageIT` check the same files reach `/app/legal/` in each image.

**License election** (Smile Digital Health policy, 2026-10-29): for a component offered under a choice of licenses, permissive licenses come first, in this order: MIT (and MIT-0), Apache-2.0, BSD, ISC, Creative Commons. They are elected over any GNU General Public License or similar license. Where no permissive option is offered, a weak-copyleft license that isn't GPL (EPL, MPL, CDDL) comes next; the GPL family (LGPL, GPL, GPL with the Classpath Exception, AGPL) comes last. The order is a list in `src/license/third-party.ftl`, which writes the `Elected license:` line; a license outside the list is written as `NONE (… review needed)`. `ServiceImageIT` and `CustomerImageIT` fail if a component under a choice has no election, a `NONE`, or a GNU license elected. Current elections:

| Component | Offered | Elected |
|---|---|---|
| RabbitMQ Java Client | Apache-2.0, GPL-2.0, MPL-2.0 | Apache-2.0 |
| JNA, JNA Platform | Apache-2.0, LGPL-2.1 | Apache-2.0 |
| HdrHistogram | BSD-2-Clause, CC0-1.0 | BSD-2-Clause |
| JTS (`jts-core`) | BSD-3-Clause, EPL-2.0 | BSD-3-Clause |
| Logback Classic, Logback Core | EPL-2.0, LGPL-2.1 | EPL-2.0 (no permissive option) |
| Jakarta Annotations API, Jakarta Messaging API | EPL-2.0, GPL-2.0 with the Classpath Exception | EPL-2.0 (no permissive option) |
| `javax.annotation-api` | CDDL-1.1, GPL-2.0 with the Classpath Exception | CDDL-1.1 (no permissive option) |

**Network:** packaging either application fetches license texts, as in the reference project; the library modules don't. Offline, a development build writes a placeholder and logs a warning; a distribution build (`license.strict`) fails. `mvn test` doesn't run these steps (they're bound to `prepare-package`).

**Licenses in use:** almost all Apache-2.0, MIT or BSD. The rest:
- **offered under a choice:** the ten components in the election table above;
- **single license:** `pem-keystore` (EPL-1.0), `reactive-streams` (MIT-0).
- **in the landing node:** JSch (BSD-3-Clause, which its POM calls "Revised BSD", and ISC for the jBCrypt code it bundles; both apply, and `THIRD-PARTY.txt` says so), Bouncy Castle (its own licence, the MIT text, merged as MIT), smbj and its ASN.1 library (Apache-2.0), and mbassador (MIT, with its copyright line in `copyrights.properties`); for HTTP push, Spring Web MVC, Spring Security with its OAuth2 resource server, Tomcat and Nimbus JOSE + JWT (all Apache-2.0).

None forces GPL terms on the connector, because every GPL or LGPL option has a permissive or weak-copyleft alternative. For EPL-1.0 and EPL-2.0 components distributed in binary form, the project URL in `THIRD-PARTY.txt` points to the source.

**Source of the base image** (revision (ij)): `scripts/base-sources.py` makes the source archive the GPL and LGPL binaries in the customer images call for, for exactly the packages and versions in them. `sign-release.sh` reads `/app/legal/os-packages.txt` from each customer image (all five must list the same packages, being on the one pinned base) and gets:
- each Debian source package, at the source version listed, from `snapshot.debian.org`: the `.dsc`, the upstream tarballs and Debian's changes, each checked against snapshot's SHA-1 and the `.dsc`'s SHA-256 list;
- the Temurin runtime's source as Adoptium publishes it for that build (`OpenJDK<n>U-jdk-sources_<v>_<b>.tar.gz`), checked against Adoptium's SHA-256, with Adoptium's signature beside it.

With `SDH_DEBIAN_KEYRING` and `SDH_ADOPTIUM_KEYRING`, each `.dsc`'s and the JDK source's OpenPGP signature is checked too, and a release (`SDH_SIGNING_KEY` set) refuses to run without them. Debian's keys are the `debian-keyring` package's (`debian-keyring.gpg` and `debian-maintainers.gpg`); a package uploaded with a key since retired needs an older release of it: on the base pinned 2026-12, `fonts-dejavu` 2.37-8 (2023) needs the 2023-09 release's. The archive, `sdh-base-sources-<first 12 hex of the base digest>.tar`, holds `README.txt`, `os-packages.txt`, `MANIFEST.txt` (each file's SHA-256, origin and whether its signature was checked), `debian/<source>_<version>/` and `temurin/`. It is the same bytes for the same base, so a release on an unchanged base repeats it; downloads are cached by hash (`SDH_SOURCES_CACHE`). On the base pinned 2026-12: 19 Debian source packages and the JDK's source, 277 MiB. A source that can't be found or doesn't match stops the release before anything is signed. The archive gets a detached signature with the release key, as a tarball does, and is verified with cosign and openssl as the tarballs are.

**For legal review before the first customer release** (not engineering decisions):
- **HL7:** HL7's CDA-core-2.0 repository declares no license. The attribution follows HL7's IP policy; confirm it covers redistributing the derived model in a commercial product.
- **GPL source availability:** the distribution tarball contains nothing we use under the GPL: where a dependency offers the GPL as one choice, we use its other license. The customer image redistributes a few GPL and LGPL binaries: the Temurin JRE (GPL-2.0 with the Classpath Exception), glibc (LGPL-2.1) and the GCC runtime libraries (GPL-3.0 with the GCC Runtime Library Exception). No shell, core utilities or package tools are included; the earlier Ubuntu-based image carried bash, coreutils and many more. Commercial distribution of GPL-2.0 binaries needs either the corresponding source alongside or a written offer to provide it; pointing to upstream alone isn't enough. `os-packages.txt` records each package's source package and version, from which `sign-release.sh` makes and signs the source archive with each release ("Source of the base image" above); whether it is published with the release or kept behind a written offer, and the offer's wording, are for counsel. Customers who must receive no GPL code from us can use the tarball and build their own image (§14.3).
- **Dependencies under a choice:** decided. Permissive licenses are elected over GPL and similar licenses, and each election is recorded in `THIRD-PARTY.txt` (see "License election" above). Five components offer no permissive option and are distributed under EPL-2.0 or CDDL-1.1, which are weak copyleft (file-level); confirm these need nothing beyond the source pointers already given.

### 14.3 Distribution tarball and customer image (built)

Customers get each application, the landing node, the split stage and the convert stage, in two forms, both built from its distribution kit. What follows describes the split stage's; the landing node's (`landing-connector/src/dist/`, `landing-connector-<version>`) has the same layout, with `bin/landing-connector` (and, since revision (br), `bin/sdh-admin` and `admin.args`), an intake mount point instead of none, and its own README and `application.yml.example`. The convert stage's (`convert-stage/src/dist/`, `convert-stage-<version>`) has the same layout too, with `bin/convert-stage`, and its own README and `application.yml.example`.
- **The tarball**, `<app>/target/<app>-<version>-dist.tar.gz` for each application (`./mvnw -Pdist -pl landing-connector,file-connector,convert-stage -am verify -DskipTests`, or the NetBeans action **Build distribution tarballs (all apps)**; `verify` runs the attribution checks of §14.2). It has no Java runtime: customers run it on a host with Java 25, or build their own image from it. Either way they receive nothing from us under the GPL.
- **The customer image**, which we build from the same kit on the distroless Java 25 base.

The kit is also built as a directory on every `package` (`target/file-connector-<version>-dist-dir/`), which is what the customer image and `CustomerImageIT` build from. The assembly is `src/assembly/` (one component descriptor, a directory format and a tarball format); the sources are `src/dist/`.

| Kit path | Contents |
|---|---|
| `app.jar` | the application jar |
| `bin/file-connector`, `bin/sdh-admin` | host start scripts: `java @config/jvm.options $JAVA_OPTS -jar app.jar`, with `SPRING_CONFIG_ADDITIONAL_LOCATION` pointing at `config/` |
| `config/jvm.options` | the PHI hygiene flags, shared with both images |
| `config/application.yml.example` | the §14 reference configuration, without references to this document |
| `container/Dockerfile`, `container.options`, `admin.args` | the customer image build (the landing kit adds `intake/`, its mount point) |
| `native/linux-amd64/`, `native/linux-arm64/` | `libzstd-jni.so` and `libsnappyjava.so`, unpacked from their jars at build time (`maven-dependency-plugin`) |
| `legal/` | `LICENSE`, `NOTICE`, `THIRD-PARTY.txt`, `licenses/` (§14.2), `sbom.cdx.json` (§14.4) |
| `README.md` | for customers: requirements, configuration, host and container use, a Kubernetes manifest, operator commands, troubleshooting |

**`container/Dockerfile`** works on any Linux Java 25 image with glibc and `java` on the `PATH`:
- **Base:** `ARG JAVA_IMAGE` defaults to `gcr.io/distroless/java25-debian13:nonroot`; customers pin their own.
- **No `RUN` steps**, so shell-less bases work:
  - the native libraries come prebuilt from the kit, chosen by BuildKit's `TARGETARCH` (amd64 on the classic builder);
  - in the landing image, the intake mount point is copied in with `--chown=10001:10001`.
- **User:** a numeric uid/gid 10001 with no account entry, so `-Duser.home=/tmp` is set in `container.options`.
- **Labels:** the vendor and license, as on the service image.

**Customer image** (`scripts/build-image.sh [landing] customer`, tag `sdh/landing-connector:<version>`, `sdh/split-stage:<version>` or `sdh/convert-stage:<version>`):
1. `container/Dockerfile`, built from the kit directory on `gcr.io/distroless/java25-debian13:nonroot`, pinned by digest in `docker/base-images.env` (§14.5).
2. `docker/customer-inventory.Dockerfile` adds `/app/legal/os-packages.txt`. The image has no shell, so a `busybox` build stage reads the base's package records (`/var/lib/dpkg/status.d/`) and resolves each package's copyright file. `busybox` isn't in the result. This step is our build tooling and isn't in the kit.

The base holds 25 Debian packages: the Temurin 25 JRE (as `temurin-25-jre`), glibc, the GCC runtime libraries, zlib, fonts, certificates and timezone data. It has no shell, core utilities or package tools.

**Differences from the service image:**

| | Service image | Customer image |
|---|---|---|
| Base | Ubuntu 24.04 with Temurin (`eclipse-temurin:25-jre-noble`) | distroless Debian 13 with Temurin as a package |
| Layers | Spring Boot layers, so a code change rebuilds a few hundred KB | the jar as one layer; the kit build has no extraction step |
| Account | `sdh` (10001) in `/etc/passwd` | numeric 10001 |
| Operator commands (split and convert stages) | `sdh-admin <command>` | `kubectl exec <pod> -- java @/app/jvm.options @/app/container.options @/app/admin.args <command> --operator <name>`; a restored item in `/tmp` is read through `kubectl debug` at `/proc/1/root/tmp/<id>`, because `kubectl cp` needs `tar` |
| Troubleshooting | `kubectl exec -- sh` | `kubectl debug -it <pod> --image=busybox --target=file-connector --profile=restricted` (an ephemeral container; kubectl 1.27 or later). The profile is needed where the namespace enforces the restricted Pod Security Standard. The connector's files are under `/proc/1/root/` |

Both images use the same JVM options files and the same Kubernetes settings (§14.1).

**Tests:** `ServiceImageIT` and `CustomerImageIT` share one test body (`ContainerImageItBase`), which runs both applications' images: landing and splitting, downstream read-back, failover, operator commands, no PHI in the logs, and the legal files (§15.1). File checks read files out of the container, so they work without a shell. Shell-only checks run on the service image only: the uid as seen inside, no writes outside the volumes, nothing unpacked into `/tmp`. `CustomerImageIT` also checks that:
- the image has no shell;
- `os-packages.txt` lists the JRE and glibc;
- every package's copyright file exists;
- none of the shell, core-utility or package-tool packages is present.

### 14.4 SBOMs and signing (built and run with the Key Vault key)

Customers' security teams need to know what is in what we ship, and that it came from us unchanged. `scripts/sign-release.sh` produces both for every release artifact and then verifies them as a customer would, with the public key only.

**SBOMs** (CycloneDX 1.6 JSON):

| SBOM | Made by | Covers | Where |
|---|---|---|---|
| Application jar | `cyclonedx-maven-plugin` 2.9.1 at `package` (parent `pluginManagement`, bound in each application's module) | the runtime dependencies bundled in `app.jar` (380 components in the split stage's, 364 in the convert stage's, each with its POM's licenses) | `<module>/target/sbom.cdx.json`; in the kit and tarball as `legal/sbom.cdx.json` |
| Customer image | syft 1.54.1, from the pushed image | the OS packages (25 Debian packages, the Temurin JRE among them) and the Java components found in `app.jar` (399, more than the jar SBOM's 380 because syft also finds copies bundled inside other jars) | a signed attestation on the image in the registry; a copy in `target/release/` |
| Service image | the same | the same for the Ubuntu base (108 packages) | the same |

An SBOM lists licenses as each project declares them; the elections for dual-licensed components (§14.2) are in `THIRD-PARTY.txt`.

**Signing** with cosign 2.4.1:
- **Tarballs:** a detached signature each, `<app>-<v>-dist.tar.gz.sig`: base64 ECDSA P-256 over the file's SHA-256. Customers can verify it with cosign or with openssl alone: `openssl dgst -sha256 -verify cosign.pub -signature <(base64 -d <file>.sig) <file>`.
- **Images** (customer and service, for both applications): signed by digest, never by tag, with the signature stored in the registry next to the image. Each image's SBOM is attached as a signed CycloneDX attestation, which a Kubernetes admission policy (Sigstore policy-controller, Kyverno) can require.
- **Key:** the release key is an EC P-256 key in **Azure Key Vault** (decision 2026-10-29), referenced as `SDH_SIGNING_KEY=azurekms://<vault>.vault.azure.net/<key>`. The private key never leaves Key Vault; cosign authenticates with a service principal (`AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`) that has the Key Vault Crypto User role. Without `SDH_SIGNING_KEY` the script generates a throwaway key, for testing only. The public key, `cosign.pub`, is published with each release.
- **No public transparency log:** signatures aren't uploaded to Sigstore's Rekor, which would publish the artifact digests and our key's fingerprint. The key is the trust anchor, so verification passes `--insecure-ignore-tlog=true`. Keyless signing (a CI identity plus Rekor) was considered and not chosen.

**The script:**
- builds both tarballs (`-Pdist verify`, so with the attribution checks of §14.2) and all four images, or reuses them (`SDH_SKIP_BUILD=1`);
- pushes the images to `SDH_REGISTRY`, or to a throwaway `registry:2` inside the VM;
- generates the image SBOMs, signs everything and attests the SBOMs;
- verifies:
  - each tarball's signature with cosign and with openssl;
  - that a tampered tarball is rejected;
  - each image's signature and SBOM attestation;
  - that another key is rejected.
- writes `target/release/` (at the top level): the tarballs and their signatures, `cosign.pub`, the six SBOMs (two jars, four images) and `image-digests.txt`.

cosign, syft and the registry run as pinned containers in the `sdh-it` VM, so nothing is installed on the host. Files reach them through a Docker volume, because the VM doesn't mount host directories.

**Runs:**
- 2026-11-03, both applications, throwaway key and registry: all 14 checks pass (both tarballs with cosign and openssl, a tampered tarball rejected, all four images' signatures and SBOM attestations, another key rejected). The scan passes. The first run stopped on stale base image pins; after `base-images.sh update` and the image tests, it passes without `SDH_ALLOW_STALE_BASE`.
- 2026-12-08, all four stages, the WSTL set kit, the set and the profile package, throwaway keys and registry: all 39 checks pass, with Tomcat 11.0.30 in every image (`tomcat.version` in the root pom, ahead of Spring Boot 4.1.2's 11.0.27, for CVE-2026-133325, Critical, fixed in 11.0.30). The scan finds no fixable High or Critical vulnerability. The first run since the transform stage was added (2026-11-27), which had stopped on that CVE.

2026-10-29, the splitter only:
- With a throwaway key and registry, all eight checks pass.
- With the Key Vault key, all eight checks pass too. The key is `sdh-release` (EC P-256) in vault `sdh-ingestion-1`, used by the service principal `sdh-release-signer` with Key Vault Crypto User on the vault; the images went to the throwaway registry. The vault uses Azure role-based access; a principal without the role gets 403 `ForbiddenByRbac` on the first call (reading the public key), before anything is signed. The client secret expires, which stops signing until it is replaced; the key, `cosign.pub` and existing signatures are unaffected.

The first run also found that `scripts/build-image.sh service` had been failing since revision (u): `file-connector/.dockerignore` didn't let in the JVM options files shared from `src/dist/`. `ServiceImageIT` passes its files to Docker explicitly, so it didn't notice. Fixed.

**Not done yet:**
- the release registry and where the tarball, signature and public key are published;
- running this in CI rather than on a workstation.

### 14.5 Vulnerability scanning and base image updates (built; the scan passes)

Two checks keep known vulnerabilities out of a release: the base images must be the newest builds of their tags, and the SBOMs must pass a vulnerability scan. `sign-release.sh` runs both before it signs anything, so an artifact that fails either is never signed and doesn't verify.

**Base images.** All three are pinned in one file, `docker/base-images.env`, as `<image>:<tag>@sha256:<digest>`: the tag is what we follow, the digest is what we build. `scripts/build-image.sh`, `ServiceImageIT` and `CustomerImageIT` read it, so the tests build on exactly what a release does.

| Pin | Image | Tag followed |
|---|---|---|
| `DISTROLESS_IMAGE` | customer image base (§14.3) | `gcr.io/distroless/java25-debian13:nonroot` |
| `TEMURIN_JRE_IMAGE` | service image base (§14.1) | `eclipse-temurin:25-jre-noble` |
| `TEMURIN_JDK_IMAGE` | service image build stage | `eclipse-temurin:25-jdk-noble` |

When a tag moves to a new digest, its maintainers have published a new build, usually with security fixes:
- **Renovate** (`renovate.json`, the GitHub app installed on the repository) opens one pull request, `renovate/base-images`, that updates the digests. It is limited to this file: it doesn't touch Maven dependencies, and it doesn't move to another tag (Java 26, another Debian or Ubuntu release), which is a deliberate change rather than an update. Checked with a local Renovate 44.160.1 dry run: a stale digest gives the pull request, and the Java 26 tags it finds are dropped.
- **`scripts/base-images.sh`** checks the pins against the registries (`update` rewrites them). It needs only curl, not Docker or the VM.
- **`sign-release.sh`** runs the check first and refuses to sign with a stale base; `SDH_ALLOW_STALE_BASE=1` overrides it with a warning.

Before merging an update: `scripts/it-minikube.sh -Dit.test='*ImageIT' -Dfailsafe.failIfNoSpecifiedTests=false`.

**Vulnerability scan.** `scripts/vuln-scan.sh <sbom>…` scans CycloneDX SBOMs with grype 0.120.1 (a pinned container in the VM; its database is refreshed on each run and kept in a Docker volume). `sign-release.sh` scans both jar SBOMs and all four image SBOMs. The image SBOMs matter: they include the OS packages and the copies of libraries bundled inside other jars, which the Maven SBOM doesn't list.
- **Policy:** the scan fails on any High or Critical vulnerability with a fix available, meaning a newer package, library or base image exists. Unfixed findings and lower severities are reported but don't fail it: there is nothing to upgrade to yet, and they are what a base image update brings fixes for.
- **Exceptions:** `docker/vuln-accepted.yaml`, grype ignore rules, each naming the vulnerability and the package, with a reason. They are reviewed at each release. There is no override switch; an accepted finding is a written decision.
- **Output:** grype's full report next to each SBOM (`*.vulns.json`, kept, not published), a summary per SBOM and each failing finding.
- The scan can be rerun on an earlier release's SBOMs to see whether newly published vulnerabilities affect it.

**First scan** (2026-10-29, database built that day): it failed.
- **OS packages:** none fail. Both bases are current. The distroless base has High findings in `libexpat1`, `zlib1g` and the GCC runtime libraries, but Debian marks them not fixed or won't fix.
- **Java dependencies:** 12 High vulnerabilities with fixes:
  - `amqp-client` 5.30.0 (fixed in 5.34.0);
  - `jackson-core` and `jackson-databind` 2.22.2 (2.22.3);
  - `guava` 33.6.0 (33.7.2);
  - `lz4-java` 1.11.1 (1.11.4);
  - `snappy-java` 1.1.10.7 (1.1.10.9).
- **Bundled copies,** which only the image scans see:
  - Jackson 2.21.3 inside `parquet-jackson` 1.17.1;
  - Guava 33.4.8 inside `hadoop-shaded-guava` 1.5.0.

  These need newer releases of those jars, or an accepted finding with a reason.

**Fixes** (revision ab):
- **Security overrides** in the parent POM's `dependencyManagement`, ahead of every BOM import, so they win in every module. Each says which library brings the older version; drop it once that library catches up.

  | Artifact | Was | Now |
  |---|---|---|
  | Jackson 2 (`jackson-bom`) | 2.22.2 (2.18.4 in `connector-kms`, from the Azure SDK) | 2.22.3 |
  | `amqp-client` | 5.30.0 | 5.37.0 |
  | `guava` | 33.6.0 | 33.7.2 |
  | `lz4-java` | 1.11.1 | 1.11.4 |
  | `snappy-java` | 1.1.10.7 | 1.1.10.12 |

  Each is the newest release at least two weeks old, within the same line. Jackson's BOM is imported again in `file-connector` ahead of Spring Boot's: a BOM imported in the parent doesn't win over a module's own imports, while plain entries do.
- **Accepted**, in `vuln-accepted.yaml`, each advisory by name and limited to the bundled version:
  - Jackson 2.21.3 inside `parquet-jackson` 1.17.1 (8 advisories). Parquet's newest release, 1.18.1, still bundles an affected 2.22.2, and Iceberg 1.12.0 is built against 1.17.1. Only `ParquetMetadata`'s JSON rendering and Parquet's own encryption key tools use this copy; we use neither, and no external JSON is parsed with it.
  - Guava 33.4.8 inside `hadoop-shaded-guava` 1.5.0, the newest release (1 advisory). It needs Java deserialization of untrusted data, which the connector never does.
- **Result:**
  - The scan passes.
  - The customer image's remaining High findings (17) are OS packages with no fix from Debian.
  - Fixable Medium findings remain: 11 in Parquet's bundled Jackson, and one in `opentelemetry-api` 1.62.0, which Spring Boot 4.1.2 manages (fixed in 1.67.0).
  - All unit and integration tests pass.
  - A full release run with a throwaway key signs and passes all eight checks.

**Scan of 2026-12-06** (the release test run for set signing): failed on one advisory, GHSA-xxph-c9ww-hj94 (High),
in Guava 33.7.1, found in every image through `iceberg-bundled-guava` 1.12.0 (Iceberg's shaded copy). Iceberg
1.12.0 is the newest release, so it can't be upgraded. Accepted in `vuln-accepted.yaml`, limited to 33.7.1-jre, as
the copy inside `hadoop-shaded-guava` was: the advisory needs Java deserialization of an attacker's stream, and
nothing in the product Java-deserializes outside data. Checked for it: the Artemis intake reads only byte and text
messages, never `ObjectMessage.getObject()`; Camel's RabbitMQ converter gives text or raw bytes; Kafka uses byte
deserializers; no RMI or remote JMX is open. The application's own Guava stays 33.7.2. The two Temurin pins (service image) had
newer builds and were updated the same day (`base-images.sh update`); both image tests passed on them, and a full
release test run with no stale base allowed then passed the scan and signed and verified (36 checks).

**Not done yet:**
- `opentelemetry-api` 1.67.0, when Spring Boot manages it (Medium, so it doesn't block);
- running the scan in CI and on a schedule against released images;
- the Renovate app on the GitHub repository (installed by the repository owner).

## 15. Testing

| Level | Coverage |
|---|---|
| Conversion | `FlatConvertersTest` (CSV, X12, EDIFACT edge cases and failure codes), `CcdaConverterTest` (parity with Google's XmlToJson outputs, DTDs refused), `CcdaSamplesTest` (four real-world C-CDA documents, nothing lost), `IngestPipelineTest` (JSON stored, failed records kept raw with lineage, rebuilt after a restart, size limit, chunked JSON) |
| Unit | Each splitter, including boundaries spanning buffer edges, resume from every reported offset, malformed input and limits; crypto round-trips and AAD tamper detection; checkpoint MAC; message JOSE round-trip; lease keeper timing with a fake clock |
| Integration without Docker (default build) | Embedded PostgreSQL binaries (`io.zonky.test:embedded-postgres`) for the lease store and JDBC catalog. Iceberg's `RESTCatalogAdapter` for REST catalog commit rules, in-process. `InMemoryFileIO`. Fencing tests run against both catalog types. End-to-end write → message → `connector-queue-reader`. The whole Spring Boot app with a SEDA queue (`FileConnectorApplicationTest`). The admin commands against data the running app wrote, while it holds the lease (`AdminCommandsTest`) |
| Integration with Docker (`-Pit`) | See §15.1 |
| Crash and resume | Fault-injection points at every stage (after write, after commit, mid-publish, before end of file, mid-archive, after delete, while failing), then a restart. The test checks that there are no gaps, no lost or duplicated rows, and duplicate messages only within one batch |
| Performance | `-Pperf` / `scripts/perf.sh` (§13.1): the split micro-benchmark (synthetic multi-GB C-CDA, X12 and CSV), the real landing node and the real splitter, and end to end by replay; bulk files and many small documents, through a directory and HTTP push; on local disk or SeaweedFS; MiB/s, items/s, records/s, latency per item (p50–max), cores used, busiest thread, memory, stored ÷ source |

### 15.1 Docker integration suite (`-Pit`)

`*IT` classes in `file-connector`, run by Failsafe only under `-Pit`; the default build never needs Docker. Images are pinned to releases at least two weeks old.

| Test | Containers | Verifies |
|---|---|---|
| `FullStackIT` | `postgres:18.4`, `chrislusf/seaweedfs:4.48`, `apache/kafka:4.2.2` | The splitter as deployed: Postgres for the lease and JDBC catalog, SeaweedFS through `S3FileIO`, Kafka. `TestLanding` lands a good and a bad file in the same catalog and announces them (§5.3.12). The good file has one record with a missing field: that record arrives as `record.failed` and reads back in its original form, and the file still completes with `failedRecordCount` 1; the others read back as JSON rows. Downstream, `connector-queue-reader` decodes the Kafka messages and reads every record back out of S3. The archive restores byte-for-byte. No object in the bucket (data, manifests or metadata) contains plaintext or a filename. A second connector with a different lease name on the same directory is refused by the directory claim (§9.5) and the running one carries on. Then maintenance on S3: compacts the 5 batch files into 1 and downstream still reads every record; a planted stray object is found by `S3FileIO` listing and deleted; retention three days on removes every records data object from the bucket. Telemetry is exported over OTLP to `otel/opentelemetry-collector-contrib:0.162.0` (distroless: its output file is copied in) and must contain the traces, metrics and audit events, with no PHI marker or filename |
| `KafkaIT` | `apache/kafka:4.2.2` (3 partitions) | Record key = the message's key (the test keys by item), metadata headers, order per key, `acks=all` + idempotence |
| `RabbitMqIT` | `rabbitmq:4.2.9-management-alpine` | `message_id`, content type, headers, publisher confirms (`CORRELATED`) |
| `ArtemisIT` | `apache/activemq-artemis:2.44.0-alpine` | `JMSXGroupID`, and duplicates dropped by `_AMQ_DUPL_ID` |
| `SqsIT` | `softwaremill/elasticmq-native:1.7.1` | FIFO MessageGroupId, and duplicates dropped by MessageDeduplicationId. ElasticMQ replaces LocalStack: it is SQS-compatible, light, and needs no account token |
| `PubSubIT` | `gcr.io/google.com/cloudsdktool/google-cloud-cli:590.0.0-emulators` | Ordering key with message ordering enabled, attributes |
| `ServiceBusIT` | `mcr.microsoft.com/azure-messaging/servicebus-emulator:2.0.0` + `mssql/server:2022-CU26-ubuntu-22.04` | Sessions per file in order, and duplicates dropped by MessageId. The emulator caps the dedup window at 5 min |
| `EventHubsIT` | `mcr.microsoft.com/azure-messaging/eventhubs-emulator:2.2.0` + `azurite:3.35.0` | Each file in one partition, in order |
| `AwsKmsIT` | `nsmithuk/local-kms:3.11.7` | `aws-kms` through `KeyMaterial.load`: KEK probes; an alias-referenced KEK records the real key ARN; tag tampering refused; a message signed through KMS opens with the KMS public key. local-kms replaces LocalStack (no account token) |
| `AzureKeyVaultIT` | `nagyesta/lowkey-vault:7.3.112` | `azure-keyvault`: RSA-OAEP-256 wrapping records the versioned key ID; ES256 through Key Vault. Emulator workarounds, test-only: (1) versioned key IDs, because Lowkey rejects `wrapKey` on an unversioned ID, which real Key Vault accepts; (2) the KEK also gets `encrypt`/`decrypt`; (3) under minikube the client goes to the VM's IP, which isn't in Lowkey's certificate, so the test client trusts only self-signed certificates and skips hostname verification |
| `GcsIT` | `fsouza/fake-gcs-server:1.56.1`, `postgres:18.4` | Google Cloud Storage through `GCSFileIO` and a JDBC catalog (§8.1): ingest, downstream read-back with its own catalog client, archive restore, compaction, orphan cleanup (a planted stray object is found by listing and deleted), retention purge, and no plaintext or filename in any object. The emulator's external URL is set after start, because resumable uploads return URLs built from it. Shares its test body with `AdlsIT` (`ObjectStoreItBase`) |
| `AdlsIT` | `mcr.microsoft.com/azure-storage/azurite:3.35.0`, `postgres:18.4` | Azure Data Lake Storage Gen2 through `ADLSFileIO`: the same checks as `GcsIT`, except orphan cleanup, which Azurite can't support (no Data Lake directory listing). The test lists objects through the Blob API instead |
| `AdlsAzureIT` | a real ADLS Gen2 storage account (opt-in), `postgres:18.4` | The `GcsIT` checks, orphan cleanup included, on Azure itself: listing goes through `ADLSFileIO.listPrefix`, as orphan cleanup's does. Skipped unless `SDH_ADLS_ACCOUNT` is set. Credentials: `SDH_ADLS_KEY` (account key), `SDH_ADLS_SAS`, or the default Azure credential chain; the identity needs Storage Blob Data Contributor. Each run creates a filesystem `sdh-it-<random>`, writes only synthetic data, and deletes it. Run: `set -a; source <env file>; set +a; scripts/it-minikube.sh -pl file-connector -am -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=AdlsAzureIT -Dfailsafe.failIfNoSpecifiedTests=false`. First run (2026-10-29, account in a new subscription, Standard LRS, hierarchical namespace): found the relative-path listing (§8.4); passes after the fix |
| `PolarisIT` | `apache/polaris:1.8.0`, `chrislusf/seaweedfs:4.48`, `postgres:18.4` | The connector on a real Iceberg REST catalog (§8.1). The test creates the Polaris catalog through the management API (S3 storage with `stsUnavailable`, since SeaweedFS has no STS). It runs the `FullStackIT` flow on Polaris: ingest a good and a bad file, read every record back with a separate REST client, restore the archive, compact, delete a stray object, purge by retention, and check that no object holds plaintext or a filename. It also runs admin `status` against the same catalog. Fencing (§9.3) with two separate REST clients: a properties-only checkpoint commits as a marker snapshot; a stale holder is fenced after its successor establishes; the race between building and committing is rejected by the server (`assert-ref-snapshot-id`); and the control case shows a plain Iceberg transaction is not fenced. The SEDA queue stands in for the broker, which is covered elsewhere |
| `ServiceImageIT`, `CustomerImageIT` | both applications' service images (each `Dockerfile`) or customer images (each kit's `container/Dockerfile` on distroless, plus the inventory step) + `postgres:18.4`, `chrislusf/seaweedfs:4.48`, `apache/kafka:4.2.2`, `busybox:1.37.0` | Both stages as deployed (§14.1, §14.3), sharing one test body (`ContainerImageItBase`): two landing nodes for one intake (active and standby, with a 15 s lease) and the splitter, each with a read-only root filesystem, a `noexec` tmpfs `/tmp`, all capabilities dropped, `no-new-privileges` and a 1.5 GB memory limit. Secrets are a volume shaped like a Kubernetes secret with an `fsGroup` (root:10001, 0440); the intake directory is a volume that a busybox container (standing in for the file delivery) drops files into, because Docker won't copy into a container with a read-only root filesystem. Services are reached by network alias, configured through `SPRING_APPLICATION_JSON`; `item.landed` goes over Kafka. It checks that each process runs as 10001 and can't write outside its volumes; that a good and a bad file are landed (moved to `landed/`), announced and split, and downstream reads every record back from the host; that `sdh-admin status` and `restore --to /tmp` work inside the running splitter without taking the lease, and the restored item, read the way the README describes (a busybox container sharing the splitter's process namespace reads `/proc/1/root/tmp/<id>`), matches what was delivered; that when the active landing node is killed, the standby takes the lease and lands the next file; that the splitter, restarted, takes the lease at epoch 2 and splits another; that no container's log has a PHI marker or filename; that nothing native or `hs_err` was written to `/tmp`; and, in both images, that `/app/legal/` holds our notice (the splitter's with the HL7 attribution), a complete `THIRD-PARTY.txt` (including zstd-jni and snappy-java, whose native libraries are unpacked), the license texts, and `os-packages.txt` with every OS package and its copyright file, and that the JRE's notices are present. The logs are saved to `target/<variant>-image-it.log` and `target/<variant>-landing-image-it.log` |
| `VaultTransitIT` | `hashicorp/vault:2.1.1` (dev mode) | `vault-transit` built purely from connector settings (address, token file): wrap with associated data, ES256 signing, message round trip; a wrong token fails startup naming the KEK and HTTP 403 |

**Running it on minikube with KVM2:** use `scripts/it-minikube.sh`, which needs no local Docker daemon. The script:
- creates or starts a dedicated single-node profile `sdh-it` (`--driver=kvm2 --container-runtime=docker --no-kubernetes`, 6 CPUs, 12 GB, 60 GB disk; override with `SDH_IT_*`);
- exports `minikube docker-env`;
- runs `./mvnw -Pit verify`, passing any extra arguments through (e.g. `-Dit.test=KafkaIT`).

`SDH_IT_STOP=1` stops the VM afterwards; `minikube delete -p sdh-it` removes it. `scripts/build-image.sh` uses the same VM (§14.1); both share `scripts/minikube-env.sh`.

**What makes minikube work:**
- **Dedicated profile:** `docker-env` doesn't work on multi-node clusters, and the tests shouldn't share a cluster used for other work.
- **Reachability:** containers run inside the VM, and Testcontainers reaches them at the VM's IP through DOCKER_HOST.
- **No host mounts:** host paths don't exist in the VM, so config files (Service Bus, Event Hubs, SeaweedFS identities) are copied in with `Transferable`.
- **Ryuk:** Testcontainers' cleanup container mounts the VM's own Docker socket.
- **Clock skew:** object timestamps come from the VM's clock, which ran about 0.1 s ahead of the host after repeated stops and starts. The orphan-cleanup checks plant a stray object and clean up straight away, so they run maintenance with its clock a minute ahead. In production, orphans must be at least `orphans.min-age` (3 days) old, so skew between the connector and the store doesn't matter.
- **Status check:** `minikube status` exits non-zero without Kubernetes, so the script checks the host state instead.

**Failsafe:** it tests `target/classes`, because Spring Boot's repackaged jar keeps classes under `BOOT-INF/`. The image tests build from `../landing-connector/target/` too, so `landing-connector` comes before `file-connector` in the reactor.

**Time:** with images cached in the VM, the whole build (135 unit tests + 18 ITs, including building the image) takes about 3 min 10 s. The first run pulls several GB of images.

**GCP Cloud KMS** has no emulator. `GcpKmsKeyProviderTest` (a unit test in `connector-kms`) runs the provider against an in-process fake of the Cloud KMS gRPC service: real AES-GCM with the AAD enforced, real ECDSA, and the CRC32C integrity fields. It checks our side of the protocol, not Google's service. Testing against the real service waits for customer demand (§7.4).

**Not covered yet:** other REST catalogs (Nessie, Unity, AWS S3 Tables).

**Not tested, by decision:** MinIO (not supported unless a customer pays for it, §8.1) and GCP Cloud KMS against the real service (untested until customer demand requires it, §7.4).

### 15.2 Kubernetes run (`scripts/k8s-minikube.sh`)

Both stages' customer images on a real Kubernetes cluster, each deployed from the Deployment in its customer README (§14.3). The script takes the YAML blocks out of `landing-connector/src/dist/README.md` and `file-connector/src/dist/README.md` and applies them unchanged apart from the image names, so the manifests customers copy are the ones tested. `scripts/k8s-minikube.sh service` runs the service images instead.

**Cluster:** a minikube profile of its own, `sdh-k8s`: single node, Kubernetes 1.37, KVM2 with the Docker runtime, 4 CPUs, 8 GB (override with `SDH_K8S_*`). The `sdh-it` profile runs no Kubernetes, and the tests shouldn't share a cluster used for other work. The kubeconfig is `sdh-k8s` in `$SDH_KUBE_DIR` (`$SDH_SANDBOX/minikube/kube`, see `scripts/minikube-home.sh`), so the user's current kubectl context doesn't change; kubectl comes from `minikube kubectl`. The images are built straight into the node's Docker daemon (`build-image.sh` with `SDH_IT_PROFILE=sdh-k8s`), so no registry is needed. `SDH_IT_STOP=1` stops the VM afterwards; `minikube delete -p sdh-k8s` removes it.

**Setup:**
- **Stages' namespace** (`sdh-k8s-test`) enforces the **restricted** Pod Security Standard, so anything a manifest leaves out is refused by the API server. It holds the landing Deployment (two replicas), the splitter, the intake PVC (the minikube hostpath provisioner; ReadWriteOnce is enough on one node) and a busybox pod that shares the PVC and delivers files.
- **Services namespace** (`sdh-k8s-test-services`): Postgres (lease and JDBC catalog), SeaweedFS and Kafka (`file-connector/src/test/k8s/services.yaml`). These images don't meet the restricted standard.
- **Keys and configuration** as an operator would make them: `keytool` and `openssl` generate the keystore and PEM files (the splitter's signing and inbox keys, the landing node's signing key, downstream's public key), which go in a Secret per application; the passwords go in a Secret passed with `envFrom`; each `application.yml` (`file-connector/src/test/k8s/application.yml` and `landing-application.yml`) goes in a ConfigMap.

**What it checks:**
- both Deployments are admitted under the restricted standard, and the pods run as 10001 with a read-only root filesystem and half their memory limit as heap;
- one landing pod lands and the other waits as a standby;
- a good and a bad CSV file are landed (moved to `landed/`), and two `item.landed` messages reach Kafka;
- all 23 splitter messages reach Kafka; no message on either topic holds the PHI marker;
- no pod log holds the PHI marker or a filename;
- `status` and `restore --to /tmp` run through `kubectl exec` with `--operator`; the README's `kubectl debug` command starts, sees the splitter's files, and reads the restored item out of `/proc/1/root/tmp/`, which matches what was delivered;
- after the active landing pod is deleted, the standby takes over and lands the next file, the splitter splits it, and the replacement pod becomes the new standby;
- after a splitter pod delete, the replacement takes the lease over (epoch 2) and splits;
- after the splitter's JVM is killed with SIGKILL from the node (as the OOM killer would), the restarted splitter waits for the dead holder's lease to lapse and takes over (epoch 3), with no `LEASE_HELD` exits. A forced pod delete wouldn't test this: the kubelet still sends SIGTERM first, so the JVM shuts down cleanly and releases the lease. Nor can a debug container send the signal, because the kernel ignores signals sent to a namespace's PID 1 from inside it;
- a copy of the splitter's Deployment is refused with `LEASE_HELD`, and a landing node for another intake on the same directory with `INBOUND_DIR_CLAIMED`, while the running splitter keeps the lease.

The splitter's log is saved to `file-connector/target/k8s-minikube.log` and the landing pods' to `k8s-minikube-landing.log`. A run takes about 12 minutes (first run of the two-stage version, 2026-11-03: all 39 checks pass; the standby took over 4 s after the active pod was deleted).

**What it found, all fixed:**
- **Secrets:** the README's Deployment passed only the lease password, so the connector exited with `sdh.crypto.keystore.password is required`. Secrets now come from one Secret through `envFrom` (§14.1).
- **Operator name:** `kubectl exec` can't set an environment variable, and the customer image has no `env`, so `$SDH_OPERATOR` couldn't be given per command. The README suggested putting one name in the pod spec, which would credit every command to the same person. Admin commands now take `--operator <name>` (§11.4).
- **`kubectl debug`:** refused in a restricted namespace, because the debug container didn't set `allowPrivilegeEscalation: false` or drop all capabilities. The README now adds `--profile=restricted`. The debug container then runs as 10001 and reaches the connector's files under `/proc/1/root/`.
- **`kubectl cp`:** needs `tar` in the container, which the customer image doesn't have. The README restored to the inbound volume instead; since step 3b, which removed it, the README restores to `/tmp` and reads the file through `kubectl debug`.
- **`application.yml.example`:** `recipient` and `recovery-public` were indented under `vault:`, so the file wasn't valid YAML.

- **Takeover after a crash:** the restarted connector exited with `LEASE_HELD` until the old lease lapsed, so Kubernetes' restart delays added to the TTL: 54–94 s, with the pod in `CrashLoopBackOff`. Startup now waits for the lease (§9.3): 57 s, no restarts.
- **Test isolation:** minikube's hostpath provisioner reuses a claim's directory, contents and all, for the same namespace and claim name. The script empties the intake volume before each run.

**Not covered:** managed clusters (EKS, AKS, GKE) and their storage classes; NetworkPolicies; a ReadWriteMany volume shared with a delivery service on another node; KMS and object-storage credentials from workload identity.

### 15.3 Demonstration (`-Pdemo`)

A demonstration of the pipeline at work, for showing people rather than testing. The landing node, the split stage and the convert stage run as three processes, started from the JARs the build made, as they are deployed. Items go in through two pipelines, one after the other, and the console shows each item's passage: each app's log, and the telemetry they export. Errors and refusals are shown as they happen, beside the successes. At the end, a downstream consumer reads the converted documents back, and the telemetry is kept for later review.

**Running it:** `./mvnw -Pdemo -pl landing-connector,convert-stage,file-connector -am verify`, or the NetBeans actions (root project > Run Maven). Only `-Pdemo` includes `*Demo.java`, so no normal build, `-Pit` or `-Pperf` run runs it. The test itself (`PipelineDemo`) is plain JUnit; it starts the stack, the three apps and an OTLP receiver.
- **Demo (pipeline, no Docker):** about two minutes. Embedded Postgres for the leases and the JDBC catalog, Iceberg tables on local disk under `file-connector/target/demo/warehouse/`, and an embedded Artemis broker. The apps are started through Spring Boot's `PropertiesLauncher` with `loader.path` set to a directory holding only the demo's `DemoLocalFileIO`, for the local disk tables.
- **Demo (pipeline, full stack in the VM):** `-Ddemo.stack=vm`. Postgres, SeaweedFS (through `S3FileIO`) and Kafka as containers in the `sdh-it` minikube VM, which is stopped afterwards (`-Ddemo.stop-vm=false` keeps it).
  - **From NetBeans:** NetBeans starts Maven without the VM's `DOCKER_HOST`, and Testcontainers only reads that from the environment or `~/.testcontainers.properties`. So the demo asks `scripts/minikube-env.sh` for the address and certificates (starting the VM if needed), and passes them to its own Testcontainers strategy, `MinikubeDockerStrategy`. It is registered through `META-INF/services` in the test resources, and applies only when the demo has set its system properties, so the integration tests don't see it.
- **Settings:** `demo.pause` between items (3 s), `demo.metric-interval` (15 s). The apps' settings go in as `SPRING_APPLICATION_JSON`, as in a container.

**The pipelines.** Each has its own landing node, split stage, convert stage, queues (`<pipeline>-landed`, `-split`, `-records`, `-dlq`) and namespaces (`<pipeline>_landing` and `<pipeline>`), since a pipeline carries one type of content (§5.3).
- **`demo-files`, a watched directory:** each file is written to an outbox, moved into the intake directory, and marked ready with a `.done` file; a resubmission also gets a `.sdh-replaces` file holding the earlier item's ID. The landing node moves a landed file to `landed/`.
- **`demo-push`, HTTP push with mTLS:** the landing node listens on a free port with a server certificate from a CA made for the run (`DemoPki`), trusts clients from that CA, and lists one producer subject. Resubmissions name the earlier item in a `Replaces` header; the 202 receipt gives the item ID.

**The items** (`DemoFiles`), built from the synthetic and de-identified samples in `connector-core/src/test/resources/ccda/`, so no PHI. A sample used in more than one item gets a tag in its title in each, because record IDs are keyed hashes of the content (§7.3): the same document in two items would be one record to a consumer. Files 8 and 9 repeat content on purpose.

| Item | Content | Outcome |
|---|---|---|
| `01-synthea-patient.xml`, `02-alice-newman.xml` | one document each | completed, 1 record |
| `03-clinic-batch.xml` | 3 documents in a `<batch>` wrapper | completed, 3 records |
| `04-batch-with-bad-document.xml` | 3 documents; the middle one has an undeclared `&nbsp;` | completed, 3 records, 1 stored unconverted (`CONVERT_XML_MALFORMED`) |
| `05-truncated-batch.xml` | a complete document, then one cut off part-way | failed, `PARSE_UNBALANCED_ELEMENT`; the first document stays stored (one commit per document in the demo) |
| `06-utf16-document.xml` | a document in UTF-16 | failed at byte 0, `PARSE_XML_UNSUPPORTED_ENCODING` |
| `07-epic-inpatient.xml` | one document | completed: the pipeline carries on after failures |
| `08-synthea-patient-again.xml` | file 1's bytes again | landed as an item of its own with an `item.duplicate_content` warning naming file 1's item; completed, and its record has file 1's record ID |
| `09-truncated-batch-corrected.xml` | file 5, corrected, naming file 5's item | landed and linked to it (`replaces_item_id` in `landed_items`), never in its place; completed, 2 records |
| `p1-referral.xml`, `p2-discharge-batch.xml` | pushed: one document, then two | completed |
| `p3-unlisted-client.xml` | pushed with a certificate from the CA whose subject isn't listed | refused, 403, before it reaches the intake |
| `p4-too-large.xml` | pushed, over `max-item-bytes` (2 MiB) | refused, 413 |
| `p5-replaces-unknown.xml` | pushed, replacing an item that doesn't exist | refused, 400 |
| `p6-referral-corrected.xml` | pushed, replacing p1 | landed and linked to p1; completed |
| `p7-utf16-document.xml` | pushed, in UTF-16 | landed; failed, `PARSE_XML_UNSUPPORTED_ENCODING` |

**What the console shows,** for each item:
- the item's name and what should happen;
- `[landing]`, `[split]` and `[convert]`: each app's own log, its audit events included;
- the landing result: the item ID, a duplicate warning or resubmission link (checked in `landed_items`), or the HTTP refusal;
- the stages' result: the split stage's state and record count or failure, the convert stage's records and how many failed, the time from delivery to finished, and whether it was as expected;
- `[otel trace]`: each trace as a tree with durations and attributes, `[otel log]`: the audit events as OpenTelemetry log records, and `[otel metrics]` every 15 s: the `sdh.*` metrics as running totals.

The apps export over OTLP/HTTP, through the production filters, to a receiver in the demo's JVM (`OtlpReceiver`), so what is shown is exactly what a collector would get. The demo follows each item by its audit events: the landing node's `item.landed` and `item.announced`, the split stage's `item.completed` or `item.failed`, then the convert stage's `stage.item_completed`. The apps trace an item separately, with no shared trace; the item ID joins them.

**At the end:** a summary table, then the downstream read-back for each pipeline. Every message is decoded with `connector-queue-reader` (decrypted, signature checked), and every record is read back out of the Iceberg tables. Converted documents are pretty-printed to `target/demo/output/<pipeline>/<item>/record-<n>.json`, with a 16-line excerpt of each on the console; unconverted ones are kept in their original form. Repeated message IDs are dropped, as a consumer would: a failing item re-announces its committed records (`publish.republish`), which is at-least-once delivery working as designed. A record with the same content as an earlier one has the same message ID (`messageId = recordId`, §10.1) and reaches downstream once: Artemis drops the repeat by `_AMQ_DUPL_ID`; Kafka delivers it and the consumer drops it. The count of distinct messages is checked against what the items should send.

**Kept for later review,** under `file-connector/target/demo/`:
- `telemetry/report.md`: every item through the pipeline, from its telemetry: a table of items, then for each item its audit events from every app in time order and its traces as trees; the refused pushes; and the apps' own events (starting, leases);
- `telemetry/<service>/traces.jsonl`, `logs.jsonl` and `metrics.jsonl`: the raw telemetry, as OTLP JSON;
- `logs/<pipeline>-landing.log`, `logs/<pipeline>-split.log` and `logs/<pipeline>-convert.log`: each app's console output;
- `output/`: the converted documents.

**What it found:** a document with an undeclared entity failed its whole file instead of being stored unconverted (§6.4); fixed.

### 15.4 Demo sandbox (`scripts/sandbox.sh`)

A cluster for showing the pipeline under realistic conditions rather than for testing it: three nodes, the shared services a customer runs, Vault for keys, network policies, the restricted Pod Security Standard and telemetry in Grafana, all on the sandbox disk. See [SANDBOX.md](SANDBOX.md) for its layout, the medallion layers, the place made ready for the FHIR stage, what isn't yet as in production, and what was checked: the pipeline end to end, each stage's bucket permissions, telemetry, and losing the active landing node's node.

## 16. Risks and verification items

These are checked first, in a build spike before the full implementation. Spike status as of 2026-10-28. All results come from `./mvnw install` on Java 25.0.4 (32 tests, all passing).

| # | Item | Status | Result |
|---|---|---|---|
| 1 | Java 25 with Iceberg/Parquet and Hadoop classes | **Passed** | Parquet write and read through Iceberg work on Java 25. A fully trimmed `hadoop-common` is not enough: `Configuration` needs Woodstox/StAX2, hadoop-shaded-guava and commons-collections4, and Parquet's read path needs `hadoop-mapreduce-client-core`. That is six jars in total, all with transitive dependencies excluded (§2). We don't use `HadoopFileIO`, so Hadoop's security code (`UserGroupInformation`/`Subject`, a known Java 23+ problem area) is never reached. `S3FileIO` against SeaweedFS **passed** in `FullStackIT`, once the AWS `kms` module was added (§2) |
| 2 | Camel 4.22 with Spring Boot 4.1.x | **Passed** | Spring Boot 4.1.2 with Camel 4.22.2: the context starts with all 7 broker components resolved, the file consumer picks up files oldest first, skips `completed/`/`failed/` and never moves or deletes files, and the Iceberg stack works on the same classpath. One fix needed: pin Jackson 2 to 2.22.2 (§2). Fat jar is about 184 MB with every broker client (190 MB once wired, with `iceberg-aws` and the S3 client; 208 MB with the GCS and ADLS clients as well). **Later finding:** the spike's oldest-first check passed only by directory order; `eagerMaxMessagesPerPoll=false` is needed (§5). **Later finding:** the packaged app exited right after starting, because Camel 4 reads `camel.main.run-controller`, not `camel.springboot.main-run-controller`; tests start the app in-process, so only `ContainerImageIT` (now `ServiceImageIT`) saw it (§14.1) |
| 3 | Azure emulators | **Passed** | Service Bus and Event Hubs emulators run under `-Pit` on minikube. They found two adapter bugs (§10.3): Camel's Service Bus producer can't set per-message sessions or IDs, and the Azure client reorders sends in flight together |
| 4 | Custom compaction | **Built** | Bin-pack via `RewriteFiles` + `validateFromSnapshot` through the fenced committer (§8.4). Findings: snapshot expiry must run standalone to delete files physically; and Iceberg deletes a removed file only once the snapshot that removed it has expired, so retention adds a marker commit to purge at once |
| 5 | Metadata growth | **Resolved** | Lease renewals no longer touch Iceberg (§9.3), and publish marks ride along with batch commits (§9.2). Commits are now roughly one per batch. Test: after 130 commits, at most 100 previous metadata files are kept, and the oldest is deleted (JDBC catalog; a REST server applies its own policy) |
| 6 | New: fencing on REST and JDBC catalogs | **Passed** | Plain Iceberg transactions are not fenced, which the control test demonstrates. The compare-and-swap committer with snapshot markers is (§9.3). Confirmed on a real REST server, Apache Polaris 1.8.0, in `PolarisIT` |
| 7 | New: Testcontainers suite | **Passed (partly)** | §15.1: SeaweedFS + `S3FileIO`, Postgres, and all seven brokers pass on minikube. KMS providers: AWS (local-kms), Azure (Lowkey Vault) and Vault pass; GCP runs against a fake only, and stays untested against the real service until customer demand requires it (§7.4). Apache Polaris (REST catalog) passes, including fencing. Google Cloud Storage (fake-gcs-server) and ADLS Gen2 (Azurite) pass; orphan cleanup on ADLS, which Azurite can't run, passes on a real storage account (`AdlsAzureIT`) once relative listed paths are resolved (§8.4). MinIO is not supported unless a customer pays for it (§8.1) |
| 8 | New: throughput on small records | **Open** | §13.1: about 24,000 records/s (CSV ≈ 7 MiB/s) with a P-256 recipient on 16 cores, bound by public-key crypto for every message. A 1 GiB CSV takes about 2.5 minutes. Whether that's enough depends on expected volumes; the options are in §13.1 |
| 9 | New: Kubernetes deployment | **Passed** | §15.2: the customer image, deployed from the README's manifest on Kubernetes 1.37 under the restricted Pod Security Standard, ingests, runs operator commands, fails over and refuses a second instance. The run found five README and configuration problems, and slow takeover after a crash (the restart delays of `CrashLoopBackOff` on top of the lease TTL); all fixed. Managed clusters (EKS, AKS, GKE) aren't covered |

**Spike follow-ups:** checking the Iceberg internals used by the fenced committer on every Iceberg upgrade is enforced by `IcebergUpgradeGuardTest` (§9.3).

## 17. Out of scope (for now)

- **MDM, semantic standardisation and a security labelling service (SLS)** (user, 2026-12-23): this project is the
  ingestion pipeline that produces FHIR data. The vendor may offer these as separate products; none is part of this
  one, or promised. What stays here: exact identifiers with no matching of patients across them; the code mapping a
  WSTL set needs to produce FHIR; and declared labels with the floor, and the empty `LabelSource` step where an SLS
  could be called ([DS4P-TAGGING.md](DS4P-TAGGING.md) §5.3).
- Multi-instance or high-availability operation. The lease enforces a single writer, and the directory claim keeps each inbound directory to one connector (§9.5).
- **Operator-defined pipelines:** defining the source type, endpoint and handling through a console or API, without editing configuration by hand. Planned with pipeline monitoring, management and remediation. It will need versioned definitions that apply between files, roles with approval for changes that redirect PHI, audit events for every change, secrets by reference only, and per-environment allow-lists of endpoints, destinations and queues (§5.3).
- **Several types of content in one pipeline,** or in one landing or splitter namespace (§5.3): each type gets its own pipeline.
- **Several landing nodes for one intake at once:** each intake has one active node and a standby (§5.3.5).
- **Host disk capacity:** space for the inbound directory, `completed/` and `failed/` records, and the encrypted local `failed/<itemId>.enc` fallback is the operators' responsibility, through normal system monitoring. The service doesn't reserve, measure or predict disk space.
- **MinIO:** not supported or tested. Support only if a customer pays for it, including the development and testing it needs (§8.1).
- **GCP Cloud KMS against the real service:** untested until customer demand requires it (§7.4).

## 18. Backup and restore as a whole (built 2026-11-24, revision (fc); the AWS drill not yet run)

Asked for by the user ("Backup and restore (P7)"): HIPAA.md §11.1 P7, §8.1 item 12; the contingency plan's data
backup and disaster recovery specifications, § 164.308(a)(7)(ii)(A)–(B), and the proposed rule's restore within
72 hours (HIPAA.md §7). The backups themselves are the operator's (HIPAA-OPERATIONS.md §7); what only the product
can give is **how to restore so that nothing is lost or stored twice, and a check that proves it.**

### 18.1 What a pipeline's state is, and where

| State | Where | Backed up by | If it goes back in time |
|---|---|---|---|
| Iceberg catalog (each table's current metadata), stage registries, checkpoints, leases, reconciler watermarks, append queue, control state (pauses, KEKs in force, retention, erase marks), operators' sealing keys, the audit journal | **One Postgres database a pipeline** (`deploy/reference/postgres.sql`: the catalog role owns the catalog's tables, each stage's role its own schema) | Point-in-time recovery (WAL archiving; RDS, Cloud SQL, Azure Flexible Server, or pgBackRest) | See §18.2 |
| Every table's data, manifests and metadata files: bronze (`landed_items`, `landing_ledger`), silver (`split_records`, `records`), gold | The object store | Versioning, with noncurrent versions kept past the backup window; object lock against deletion; replication to another region | Not rolled back (§18.3) |
| KEKs, signing and ID keys | The KMS | The KMS's own durability; keys never deleted (HIPAA-OPERATIONS.md §8); multi-region keys for region loss | A key gone is data gone |
| Messages in flight | Kafka | **Not backed up:** every one can be rebuilt from the tables by the reconcilers (STAGES.md §13) | Left as they are (§18.4) |
| Settings, secrets, manifests | The customer's configuration management | Theirs | |
| Exported audit events | The customer's audit store | Theirs | |

### 18.2 The key fact: one database, one consistent point

The catalog and the registries are in the same database, so a point-in-time restore of it to time T gives the
pipeline exactly the state it would have had **if every pod had crashed at T**, with the object store left as it
is. That is the case the pipeline is built and tested for: a commit made but not yet registered is found by
resume (DESIGN §9), a registry row is never ahead of the table it describes, and work after T is done again from
the tables, exactly once (STAGES.md §8, §13; the crash and failover runs of PERFORMANCE.md §13.1, §13.2). Files
written after T are not referenced, so they change nothing.

So **the restore is: Postgres to T, the object store left where it is**, and five things that a crash at T does
not have, each handled below:

1. the object store may have **deleted** files after T that the catalog at T still references (§18.3);
2. **landing** took items from the intakes after T, and the intakes deleted them (§18.5);
3. **messages** newer than T name work the registries at T don't know (§18.4);
4. **control changes** after T are undone: purges, erasures, key rotations and re-keys, retention (§18.6);
5. **keys** a restored file needs may have been disabled since (§18.6).

A customer who keeps the catalog in a database apart from the registries must restore both to the same T. The
check doesn't yet see a catalog newer than the registries: HIPAA-OPERATIONS.md §7 makes it a step of the
procedure.

### 18.3 The object store: kept, and repaired from its versions

The store is not rolled back: it is the newest copy of everything, and bronze is the only copy of what has
landed. But maintenance deletes files after T (snapshot expiry, compaction, retention, purges), and a catalog at T
may reference some of them. With versioning on, a deleted object is a delete marker over its last version, so the
check finds every file the catalog references that is missing and **brings back its last version** (on S3 by
removing the delete marker; GCS and Azure Blob have the same). A file whose version has gone too is reported by
name, table and snapshot, never by contents, and the restore stops: T must be later, or the backup older.

The same walk repairs the other case, the store damaged and the database whole (an operator's mistake, or
ransomware deleting or overwriting objects): each object is checked to exist and, with `--deep`, to open (GCM's tag
and the AAD, DESIGN §7.2); one that fails is restored to its last good version. Object lock in compliance mode keeps
those versions from whoever holds the write role. **Not built:** the repair brings back deleted files only; an
overwritten one, and `--deep`, are the store's tools for now.

**As built,** a file is brought back through Iceberg's `SupportsRecoveryOperations`, which only `S3FileIO`
implements (the newest version that isn't a delete marker, copied over the marker). On GCS or Azure Blob the check
names each missing file, and the operator restores them with the store's own tools before repairing again.

Requirement: versioning on for every bucket of the pipeline, and noncurrent versions kept at least as long as the
database's point-in-time window (DEPLOYMENT.md). The hipaa profile checks the first part as each table is opened
(`store-versioning`, §7.6, revision (fg)); the lifecycle rule for noncurrent versions stays a step of the
procedure (HIPAA-OPERATIONS.md §7).

### 18.4 Messages: left on the broker, and the rest rebuilt

**As built, messages are left as they are,** not dropped. Every message names files in the store and records by
their keyed IDs, and the repair keeps every file nothing references (§18.7), so a message from after T names files
that are still there: its record is processed once, as a new one, or found done. Dropping them would lose nothing
either, but needs each broker's admin rights, and the reconcilers rebuild what the registries at T lack anyway:

- a landed item with no split row is split by the split reconciler, which looks at every landed item at startup;
- records split or stored after T are found by the convert and transform reconcilers from their watermarks,
  which the restore brought back to T;
- an item end not yet announced at T is sent again by its sender (revision (do)).

The proposal dropped them for messages naming records the restored tables don't have; with orphans kept, the
files those records are in are still there. Records sent to gold readers after T are sent again,
with the same record IDs and versions: a gold reader must take a record ID and version it has seen as a
repeat, and D8 says so to their owners (to verify in building: what `connector-queue-reader` does with one).

### 18.5 Landing: brought forward, so nothing landed is lost

An item landed after T is in bronze, but the catalog at T doesn't point at it, and its intake has deleted it (a
bucket intake deletes the object, a queue intake has acknowledged the message, HTTP push has answered 200). Left
at T, **it would be lost**. So the landing tables alone are brought forward: for `landed_items` and
`landing_ledger` the check finds the newest metadata file in the table's location that descends from the
catalog's pointer at T (through its metadata log), checks that every file it references is there, and points the
catalog at it. Landing's own checkpoint is in the table, so it moves with it; its lease is only a lease.

Landing ahead of the registries is safe: an item the split registry doesn't know is a new item to it, split once.
If two newest metadata files are rivals (a commit the catalog never took), the check stops and names both; an
operator chooses, since either is complete.

**As built:** the newest is found by listing the table's `metadata/` prefix: the highest version whose file has the
same table UUID and no lower a sequence number than the catalog's. The catalog is re-pointed by dropping its entry,
keeping every file, and registering the table at that file. The landing node's commits are fenced by the lease epoch
the table records (`sdh.lease.epoch`), and the metadata brought forward may record a higher epoch than the restored
lease table has, so the repair raises every epoch below it in the lease table, while no lease is live; epochs only
grow, so no holder is wronged, even in a lease table shared with other stages.

### 18.6 Control changes and keys after T

A purge or an erasure after T would be undone by the restore: **the purged records would come back.** So each
control change, when it commits, is also written as a small object in a control prefix of the store (`_control/`,
versioned like the rest): its operation ID, kind, the item or stage it names, its time and its approver's ID, no
PHI. Each KEK a stage starts with is kept there too, once (revision (gc)), for erasure certificates. The store isn't rolled back, so these outlast the restore. The check lists every one after T and:

- **re-applies** purges and erasures, as the operation that was approved (audited as a replay of it, with its ID);
- **reports** rotations, re-keys and retention changes for the operator to run again, since each is a choice to
  make again with the keys as they are now; of each kind only the latest is reported, the others shown superseded;
- reports whether the stage is paused as restored. **As built,** pauses aren't kept in the store: they change no
  data, and the operator pauses or resumes as wanted before starting the stage.

**As built:** an object is written once the change is made in the database, named by its kind and operation ID, and
not written again if there (an operation that is retried writes it once). It holds the operation's ID, kind, scope,
time and principal and its own fields (an item ID, a ticket, KEK references, a retention): no document's value. A
purge is asked again with its operation's ID, so asking twice makes one purge; an erasure is marked again, so the
stage's pods refuse to start, and `erase` is asked again to drop its tables. The log is beside the tables (the
directory of the stage's table location), so an erasure, which drops the tables, leaves it.

**The lockbox's changes** (revision (kk), LOCKBOX.md §6.11) are kept in the transform stage's log too, and put
back by its repair: restrictions received or withdrawn, grants ended or reviewed; never a grant made since.

Every KEK that a file of the restored catalogs was written under is tried (a wrap and unwrap of a test key): one
disabled or destroyed is reported. After a re-key the custodians disable the old KEK but keep it, not delete it
(HIPAA-OPERATIONS.md §6.1, step 4), so a restore to before the re-key asks them to enable it again until the
re-key is run again. A pipeline erased after T
stays erased: its tables are dropped again and its KEKs are gone.

### 18.7 The check: `restore-check`, `restore-repair` and `restore-release`

**As built, three operations,** on each stage's control API (`GET /restore/check`, `POST /restore/repair`,
`POST /restore/release`) and its CLI, run on each stage after the database is restored and before any of its pods
starts; each refuses while a lease in the stage's lease table is live. `restore-check` changes nothing and reports;
`restore-repair` (four eyes and a ticket: it changes what the catalog points at) does the repair below and answers
the same report; `restore-release` (four eyes and a ticket), once the pipeline has caught up, removes each table's
hold on its orphans. The report says, per table, the files referenced, brought back and missing (the first 20 by
location), whether every manifest was seen, the orphans' count and bytes, and for the landing node where it is or
would be brought forward; then each control change kept and what became of it, each KEK and whether it can be
used, whether the stage is paused, and `whole`: whether the stage may start. As proposed, the repair:

1. walks every table's current metadata, manifest lists, manifests and data files, and brings back missing ones
   (§18.3);
2. brings the landing tables forward (§18.5);
3. replays the control journal after T (§18.6), and tries the KEKs;
4. lists files after T that nothing references (orphans), by table, count and bytes, and **keeps them**: they are
   PHI under the pipeline's keys, removed by the stage's maintenance only once the operator has released them
   (`restore-release`); as built, a table property, `sdh.restore.keep-orphans`, that orphan cleanup honours;
5. ~~moves the consumer groups to the end~~ (not built: §18.4), and is audited as its operation, with the scope,
   the ticket, the tables, files brought back, orphans kept and whether the stage is whole. T itself isn't known to
   the stage; the operator records it in the ticket.

Its report has names, counts and times only: no record, no value (HIPAA.md "No values in issues"). The audit journal is in the same database, so
it goes back to T too: what was audited between T and the restore is kept only in the exported events, which the
procedure requires (HIPAA-OPERATIONS.md §7). The harness's `restore` scenario checks the journal only for the calls
after the restore.

### 18.8 What it gives (to be measured, §18.10)

| Loss | Restore | Lost | Time |
|---|---|---|---|
| The database (corrupt, deleted, a bad migration) | Postgres to just before; the store as it is | **Nothing landed.** Work since T is done again | The database's restore, then the check's walk, then catching up |
| Objects in the store (deleted, overwritten, encrypted by an attacker) | Each to its last good version; the database as it is | Nothing, while the versions last | The walk with `--deep` |
| A region | Postgres from its cross-region copy; the store's replica, reached under the catalog's bucket names (on AWS, a Multi-Region Access Point; HIPAA-OPERATIONS.md §7.3; untried, and `store-versioning` doesn't follow it yet); multi-region keys | Items landed in the last replication lag (S3 Replication Time Control: 15 minutes) whose intake was in the lost region | As the first row, in the other region |
| Kafka | Topics made again | Nothing | The reconcilers' catch-up |
| A KEK | None | Everything under it | |

### 18.9 Order of building, once agreed

Built 2026-11-24 (revision (fc)): steps 1 to 4, but the versioning compliance check of step 1 (built since, revision
(fg)), the consumer groups
and `--deep` of step 2, and the sandbox and AWS levels of step 3 (the scenario skips a target whose store doesn't keep
versions, or that has no restore of its own yet). Step 5 is planned with the other infrastructure tests in one AWS
session (HIPAA.md §11.4), once the user approves its cost.

1. The control journal (`_control/` objects at each control change), and the compliance check of versioning.
2. `restore-check`: the walk and repair, landing brought forward, the replay, the KEK test, orphans, consumer
   groups, its audit event.
3. A harness scenario, `restore`, at all three levels: load, take the database's point at T mid-load, then
   maintenance deletes, a purge and more landing after T; restore, check, resume; every item exactly once in
   gold, the purged item still purged, nothing lost (H1's Testcontainers Postgres with WAL archiving and a
   recovery target time).
4. HIPAA-OPERATIONS.md §7 rewritten as the procedure, and D8 (HIPAA.md §11.2) from it: what to back up, the
   order of a restore, the RPO and RTO of §18.8.
5. An AWS drill at size, for the RTO: the PoC's Postgres has EBS snapshots at `down`, not point-in-time recovery,
   so it needs WAL archiving to S3 first (§18.11, 4).

### 18.10 Not covered

- A backup of Kafka, of settings and secrets, and of the audit store: the customer's.
- Restoring one pipeline's data into another, or to another product version: not supported.
- Rolling one table back alone: everything but landing goes back together.

### 18.11 For the user to decide

1. **Landing brought forward** at a restore, as proposed, or the intakes made to keep what they deliver for the
   database's point-in-time window (not possible for HTTP push or most queues).
2. **The control journal in the store** (`_control/`), as proposed, or re-applying purges and erasures from the
   customer's audit store by hand (the events are there, but a missed one brings PHI back).
3. **Orphans kept** until the operator removes them, as proposed, or removed by maintenance after a grace once the
   check has passed.
4. **The AWS drill:** WAL archiving added to the PoC's Postgres (a small S3 cost), or the restore proved at the
   Testcontainers and sandbox levels only.
