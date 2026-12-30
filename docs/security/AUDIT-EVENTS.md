# Audit event catalogue

Every audit event the pipeline emits and every field it can carry, for the security analyst who sets up the SIEM
and runs the activity reviews (§ 164.312(b), § 164.308(a)(1)(ii)(D)). It is HIPAA.md §11.2's document D7. What to
review and how often is HIPAA-OPERATIONS.md §3; this document says what each event means when it is found.

`AuditEventsCatalogueTest` checks that every event the source code emits is listed here (§8), so a new event
can't be left out.

## 1. How an event is recorded

Every audit event goes through one call, `Telemetry.audit`, `auditWarn` or `auditError` (`connector-core`), which
writes it three ways at once:

| Copy | Where | What it holds |
|---|---|---|
| **The journal** | the stage's Postgres schema: `sdh_audit_event`, chained per process in `sdh_audit_chain`, sealed in `sdh_audit_seal` (DESIGN.md §12.3) | `chain_id`, `seq`, `at`, `name`, `severity`, `attributes` (JSON), `hash`. Each chain row names its `source` and `pod` |
| **The OTLP export** | the operator's collector at `sdh.telemetry.otlp.endpoint`, as OpenTelemetry log records (only audit events: `AuditOnlyLogRecordExporter`) | event name `sdh.audit.<event>`, severity, body `<event>`, and the fields as attributes |
| **The console log** | the pod's standard output, logger `sdh.audit` | `<event> key=value …`, the keys without their `sdh.` prefix |

`audit-export` (HIPAA-OPERATIONS.md §3.3) prints the journal as JSON lines, one event each:

```
{"chain":"<uuid>","seq":42,"at":"2026-11-25T09:14:03.120Z","event":"sdh.audit.item.landed",
 "severity":"INFO","attributes":{"sdh.bytes":"18342","sdh.intake":"claims-sftp","sdh.item_id":"<uuid>",
 "sdh.kind":"file"},"hash":"<hex>"}
```

**Names.** This catalogue names events without their prefix, as the code and the console log do: `item.landed`
here is `sdh.audit.item.landed` in the journal and the export. A SIEM rule on `admin.*` matches
`sdh.audit.admin.*`.

**Severity** is `INFO`, `WARN` or `ERROR`. `INFO` is a normal step of the record (an item landed, an operator's
command that succeeded). `WARN` is something unusual that the product handled: a refusal, a retry, a recovery,
data held back. `ERROR` is something that needs a person: data that couldn't be taken in, a stage that stopped, a
setting refused. An event keeps one severity whatever stage emits it, except operators' commands (§6), whose severity
follows their result: `INFO` when it succeeded, `WARN` when it failed or was refused.

**What fields can hold.** Only the keys of §2 (the closed enum `Attr`; `Fields` accepts no other, and the
exporters drop any other key). Values are IDs, codes, counts, sizes, times, positions, digests, setting names and
principals. No field holds a document's content, a file name or object key, an exception's message, or a
setting's value (DESIGN.md §7.5). The two free-text fields an operator types, `sdh.action_reason` and
`sdh.ticket`, are limited to 200 characters from letters, digits, spaces and `. , : _ # / -`; operators must not
put PHI in them (HIPAA-OPERATIONS.md §1, "Reasons and tickets"; [DATA-FLOWS.md](DATA-FLOWS.md) §3).

**Before the journal opens.** Events from a process's first moments (the compliance check) are held in memory and
written to the journal once it opens, every one of them: none is dropped. A process opens its journal before any
work starts, so only a handful come first; past 10,000 the process warns, once, in its log, that it may have
forgotten to install one (`Telemetry.EARLY_WARNING`).

**Where the journal placed it.** Each exported copy of an event carries `sdh.chain_id` and `sdh.audit_seq`: the
chain and number the journal gave it, as `audit-export`'s `chain` and `seq`. A gap in one chain's numbers at the
SIEM is an event the export lost, to be found in the journal (HIPAA-OPERATIONS.md §3.2). Events held before the
journal opened are exported without them.

## 2. Fields

All the keys an audit event can carry. A key appears only on the events that set it (§4 to §6).

| Key | What it is | Values |
|---|---|---|
| `sdh.absent_count` | of a consent feed's full set, the feed's restrictions in force it left out: reported, never withdrawn (LOCKBOX.md §6.2) | a number |
| `sdh.action` | what an operator asked of an item | `RESUME`, `CLOSE` for a held split item (STAGES.md §15.6e) |
| `sdh.action_reason` | why a control API action was asked for, as its caller typed it | checked text, ≤ 200 characters (§1) |
| `sdh.approved_by` | the second principal who approved a four-eyes operation | a principal |
| `sdh.auth` | how the operator's name was proved | `jwt`, `mtls` (control API), `cli` |
| `sdh.attempts` | how many times workers have claimed a record | a number |
| `sdh.audit_seq` | an event's number in its journal chain, on its exported copy (§1) | from 1 |
| `sdh.basis` | the basis of the restriction a lockbox override grant overrides (LOCKBOX.md §6.1) | such as `ontario-phipa`, `gdpr-18` |
| `sdh.broker_message_id` | where a received message is on the broker | such as `topic/partition/offset`; never its content |
| `sdh.bytes` | a size | bytes |
| `sdh.case_id` | a debug case (DEBUG-ACCESS.md §6) | a UUID |
| `sdh.cause` | why an object was made again | `reprocess`, `correction` |
| `sdh.chain_id` | the journal chain an event is in, on its exported copy (§1) | a UUID |
| `sdh.changed_count` | of a consent feed file, the Consents that changed the register (LOCKBOX.md §6.2) | a number |
| `sdh.check` | a compliance check | a check ID ([CONFIGURATION.md](CONFIGURATION.md) §1) |
| `sdh.category` | whose a declined failure is to fix (STAGES.md §15.9) | `producer`, `set`, `pipeline`, `other` |
| `sdh.claims` | records or items a stage's pods hold claims on | a number |
| `sdh.consent_from` | who gave the consent a lockbox override grant records (LOCKBOX.md §6.6) | `person`, `substitute-decision-maker` |
| `sdh.control_scope` | what a pause, key or removal applies to | a stage's deployment, `<stage>/<connector ID>` |
| `sdh.copy_id` | an item that is an exact copy of an earlier one | a UUID |
| `sdh.correction` | an operator's correction's number for its failure | a number |
| `sdh.count` | how many of something | a number |
| `sdh.declared` | what an intake or facility is declared to be (DS4P-TAGGING.md T7) | `part2`, `specialty`, `none` |
| `sdh.declined_count` | an item's failures declined by an operator | a number |
| `sdh.decision` | whether an operator's call was let through | `allowed`, `approved`, `denied`, `unauthenticated`, `needs-approval`, `needs-break-glass`, `break-glass`, or a refusal code (§6.3) |
| `sdh.epoch` | the lease epoch, which rises each time an instance takes the lease | a number |
| `sdh.error_code` | what went wrong | an `ErrorCode` name (DESIGN.md §6.4) |
| `sdh.facility` | how a configured facility is told (DS4P-TAGGING.md §5.2), or, on `labels.facility_unknown`, the digest a record named | `organization <system>\|<value>` or `prefix <prefix>`, as configured; `prefix-` and 16 hex digits for a digest |
| `sdh.failed_count` | an item's records that failed, stored as they were | a number |
| `sdh.feed_id` | a consent feed file's ID in the transform stage's ledger (LOCKBOX.md §6.2) | a UUID |
| `sdh.files` | data files rewritten or removed | a number |
| `sdh.format` | the item's format | `ccda`, `x12`, `csv`, … |
| `sdh.from_state` | the state a failure was changed from | a failure state (STAGES.md §15.3) |
| `sdh.generation` | an item's generation | from 1 (STAGES.md §15.8) |
| `sdh.grant_id` | a grant in a debug case (DEBUG-ACCESS.md §7) | a UUID |
| `sdh.grant_phase` | the phase of a debug case a grant is for | `diagnose`, `fix-check`, `verify` |
| `sdh.grantee` | the principal a debug grant is for | a principal |
| `sdh.grantee_kind` | whom a lockbox override grant is for | `operator`, `reader` |
| `sdh.ground` | the ground a lockbox override grant is made on (LOCKBOX.md §6.6) | such as `express-consent`, `emergency-treatment` |
| `sdh.idempotent_replay` | the action was answered from its first answer, a retry with the same idempotency key | `true` |
| `sdh.intake` | a landing intake, by its configured name | such as `claims-sftp`; never a path or host |
| `sdh.item_id` | an item | a UUIDv7 |
| `sdh.kek`, `sdh.kek_from`, `sdh.kek_to` | a KEK, by reference; the KEKs of a re-key | a reference, never key material |
| `sdh.key_principal` | the principal a sealing key is registered for | a principal |
| `sdh.key_role` | which of a stage's message keys is being replaced | `inbox` (its own, which messages are sealed to), `upstream-signer` (the stage before's signing key) |
| `sdh.kid`, `sdh.kid_previous` | a message key, by the ID message headers name it by; the old key of a replacement | an ID, never key material |
| `sdh.kind` | what kind of item was landed | `file`, `message`, … |
| `sdh.label_codes` | an intake's or facility's configured security labels | HL7 v3 codes, such as `declared=part2 confidentiality=R policy=42CFRPart2 handling=NORDSCLCD` |
| `sdh.labels_digest` | the security labels in force at a start, reasons left out | SHA-256, hex |
| `sdh.labels_digest_received` | the label digest a record's message carried from the stage before, where it differs from the stage's own | SHA-256, hex |
| `sdh.labels_reason` | why an intake's labels are what they are, as its privacy officer configured it | text about the source, ≤ 200 characters |
| `sdh.let_in_by` | how a stage's release was let in | such as `drained` |
| `sdh.lineage` | where an object stands in its line of processing | such as `g2 r1.3` (STAGES.md §15.8.2) |
| `sdh.message_type` | a message's type | such as `item.result` |
| `sdh.minutes` | how long a grant lasts | minutes |
| `sdh.objects` | stored objects removed | a number |
| `sdh.offset` | a byte offset in the item | a number |
| `sdh.open_count` | an item's failures still open | a number |
| `sdh.operation_id` | a long operation's ID in the control API's record | a UUID |
| `sdh.operator` | who ran an operator command, or submitted a correction | an account name or principal |
| `sdh.overlap_until` | when an old message key stops being accepted (KEYS.md §5) | an ISO-8601 time |
| `sdh.outcome` | what came of an operation or an object reprocessed | per event: `stored`, `failed`, `plaintext`, `sealed`, `intact`, `list`, `find`, `awaiting-approval`; for an operator view refused by the lockbox, `lockboxed`; for settings, `first`, `same`, `changed`, `added`, `removed`; for a record read, `read`, `partial`, `restricted`; for a restriction's pass, `first`, `second`; for its test, `passed`, `ended`, `failed` |
| `sdh.override_id` | a lockbox override grant (LOCKBOX.md §6.6): the grant made, or the grants that opened a view or a read | a UUID, or a list of them |
| `sdh.restrictions` | the restrictions that held back some of a record read, or the one a pass or test was for | each `<id>/<version>`, comma-separated; never the patient |
| `sdh.parts` | sealed parts a control API answer sent | a number |
| `sdh.paused` | whether a stage is paused | `true`, `false` |
| `sdh.period` | an accounting period, by its start ([PIPELINE-ACCOUNTING.md](../PIPELINE-ACCOUNTING.md) §10) | an ISO-8601 instant |
| `sdh.permission` | the permission a control API call needed | such as `pipeline.view`, `phi.break-glass` |
| `sdh.position` | a byte position within a record | a number |
| `sdh.profile` | the compliance profile a process started under | `hipaa`, `none` |
| `sdh.purpose` | why a reader reads | an HL7 purpose of use, such as `TREAT` |
| `sdh.reader` | who read a stored record outside the stages | the reader's configured name |
| `sdh.reason` | why something happened | a code, a state name, or an exception's class name; never its message |
| `sdh.record_id` | a record | `base32(HMAC-SHA-256)` over its content (DESIGN.md §7.3) |
| `sdh.recipient_key` | the public key an export or lookup was sealed to | SHA-256, hex |
| `sdh.refused_count` | a reprocess run's objects refused | a number |
| `sdh.report_digest` | a closed accounting period's signed report ([PIPELINE-ACCOUNTING.md](../PIPELINE-ACCOUNTING.md) §12) | the SHA-256 of the signed report as kept, hex |
| `sdh.release` | a stage's release | a digest of its versions (STAGES.md §14.4a) |
| `sdh.request_id` | a control API request, also named in its answer | a UUID |
| `sdh.requested_by` | the principal who asked for a four-eyes operation | a principal |
| `sdh.result` | the outcome of an operation | `ok`, `failed`, `refused`, `replayed`, `not-found`, or a stage's item result |
| `sdh.retention` | how long a stage keeps its rows | an ISO-8601 duration, or `forever` |
| `sdh.rows` | rows changed | a number |
| `sdh.rule` | the rule ID of the check that failed a record, as its set's rule catalogue (`rules.json`) names it | capitals, digits and hyphens, such as `PATIENT-5`, checked |
| `sdh.run_id` | a reprocess run | a UUID |
| `sdh.same_output` | whether a reprocess's output matched what it superseded, by digest | `true`, `false` |
| `sdh.sealing_key` | a principal's sealing key, by fingerprint | SHA-256, hex |
| `sdh.set_digest` | the WSTL set a replay ran: the stage's own, or an unsigned one for a fix check; or a signed set not yet deployed that coverage ran | SHA-256, hex, as `set-digest` prints it |
| `sdh.set_signer` | who signed a WSTL set not yet deployed that coverage ran (DATA-FAULT-RUNBOOK.md §15) | `sha256:` and the first 16 hex digits of the SHA-256 of the signer's public key, as `transform.set_loaded` logs it |
| `sdh.selector` | what a reprocess run chose by | `item`, `record`, `made_by` |
| `sdh.seq` | a record's number in its item | from 0 |
| `sdh.setting` | a setting or JVM option, by name | such as `sdh.crypto.wrap-provider`; never its value |
| `sdh.settings_digest` | a process's settings at its start, the values `GET /settings` hides left out | SHA-256, hex; the same at two starts means the same settings |
| `sdh.sighting` | which sighting of its source an item was, as the ledger keys it | hex: a hash of the reference hash, size and version. Two items from one source with different ones came from different versions |
| `sdh.signer` | the key that signed a consent feed file (LOCKBOX.md §6.2) | `sha256:` and 16 hex digits |
| `sdh.snapshot_id` | an Iceberg snapshot of a table an intake reads | a number |
| `sdh.source_ref` | where an item came from, as its keyed hash, which the landing tables hold too | hex; two items with the same one came from the same path, key or message ID. Never the reference itself |
| `sdh.stage` | the stage | `intake`, `split`, `archive`, `convert`, `transform` |
| `sdh.state` | a checkpoint's, failure's, request's or run's state, or an accounting period's verdict | a state name; a verdict is `BALANCED`, `OPEN` or `UNEXPLAINED` |
| `sdh.stored_version` | the version a record's stored output was made with | a version digest |
| `sdh.superseded_by` | the lineage or generation that superseded an object | such as `g2` |
| `sdh.table` | an Iceberg table | its name |
| `sdh.tables` | tables dropped | a number |
| `sdh.kept` | the tables whose rows of a purged item were kept | table names, comma separated: the access log's subject register |
| `sdh.ticket` | the ticket an operator names for a step that needs one | checked text (§1) |
| `sdh.tier` | a debug grant's tier, or a tier 0 view's export form (DEBUG-ACCESS.md §5, §5.2) | `1`, `2`, `0x` |
| `sdh.sign_off` | the reference of the privacy official's sign-off of the tier 0x export form, as the buyer's records file it (DEBUG-ACCESS.md §5.2) | a record number |
| `sdh.version` | the version that decides a stage's output beyond the record | build, mapping and a settings digest (STAGES.md §6) |
| `sdh.version_count` | how many versions something names | a number |
| `sdh.boundary` | the regions and countries a pipeline's data may be in, as set (CONFIGURATION.md §1.1) | such as `CA` |
| `sdh.destination` | a destination allowed outside the data boundary | a host, a bucket or a service's name |
| `sdh.location` | the cloud region or country a destination is in | such as `us-east-2`, `US` |
| `sdh.data_kind` | what a crossing of the data boundary carries | `phi`, `pseudonymous`, `none` |
| `sdh.crossing_basis` | what allows a crossing of the data boundary, as configured, or as a request for a grant or export states it | a reference in the buyer's records |
| `sdh.viewer_location` | where someone who will be shown data is, as the request states it, never proved: a debug grant's grantee, or who gets a tier 0x export (DATA-BOUNDARY.md, B5) | such as `CA`, `us-east-2` |
| `sdh.location_standing` | how that location stands to the data boundary | `inside`, `outside` (then `sdh.crossing_basis` says what allows it), `no-boundary` |
| `client.address` | the network address a control API call came from: its connection's, or, through a proxy the operator named, the address that proxy saw. An address isn't a person or a country | an IP address, or `unknown` |
| `network.peer.address` | the named proxy a control API call came through | an IP address |
| `sdh.waiver_reason` | why a compliance check was waived, as configured | text about the deployment |

`Attr` has keys that only metrics, traces and logs use, never audit events: `sdh.archive`,
`sdh.causes`, `sdh.duty`, `sdh.phase`, `sdh.severity`, `sdh.sql_state`, `sdh.thrown_at`, `sdh.thrown_from`.

## 3. Reading this catalogue

§4 lists the pipeline's own events, by area; §5 the landing node's; §6 operators' commands. Each row gives the
event, its severity (I, W, E), the modules that emit it, its fields, and what it means. **Review** marks an event
HIPAA-OPERATIONS.md §3.1 asks the analyst to look at each day, or one that should raise an alert.

## 4. Pipeline events

### 4.1 Starting, stopping and compliance

| Event | Sev | Emitted by | Fields | Meaning |
|---|---|---|---|---|
| `connector.started` | I | landing, split, convert, transform | `stage`, `intake`, `format`, `epoch` | a process has started and taken its place |
| `connector.fatal` | E | all (`FatalExit`) | `reason` | a process stopped itself because it couldn't go on safely, such as a lost lease or a store that can't be written. **Review:** possible attack or fault |
| `compliance.checked` | I | all | `profile`, `count` | the compliance profile passed at startup; `count` checks were run |
| `compliance.waived` | W | all | `profile`, `check`, `setting`, `waiver_reason` | a check was waived, at every start, for each waiver. **Review:** each must match the security official's record |
| `compliance.off` | W | all | `profile` | the process started with no compliance profile (`none`). **Review:** never for real PHI |
| `compliance.refused` | E | all | `profile`, `check`, `setting` | a check failed and the process refused to start (sent to the collector, not in the journal; only in the pod's log when the collector or the data boundary is what was refused); also when a table's bucket has no versioning (`StoreVersioningGuard`). **Review** |
| `compliance.boundary` | I | all | `outcome` (`set`, `unset`), `boundary`, `count` | at each start: the data boundary, and how many destinations the settings name; or that none is set |
| `compliance.crossing` | W | all | `destination`, `location`, `data_kind`, `crossing_basis` | at each start, for each destination allowed outside the data boundary. **Review:** each must match the buyer's assessment or contract it names |
| `compliance.location_unanswered` | W | all | `destination` | at each start, for each bucket or key the cloud provider wouldn't tell of, or of its copies, that the operator's declaration stands for (CONFIGURATION.md §1.1) |
| `compliance.location_changed` | I, W | all | `destination`, `location` (`unknown` if not told), `outcome` (`inside`, `crossing`, `outside`, `unknown`, `gone`) | a running stage's daily check found a bucket, a key or a copy of one in a new place, or gone from one. `outside` and `unknown` are warnings. **Review:** each; `outside` is raised as `SdhDataOutsideBoundary` too |
| `compliance.boundaries_differ` | W | all | `control_scope`, `boundary` (this process's, or `unset`), `count` | a process found that the pipeline's running stages have `count` different data boundaries, none counting as one; once, until they agree again. **Review:** unless a new boundary is being set. Raised as `SdhDataBoundariesDiffer` after an hour |
| `settings.checked` | I | landing, split, convert, transform | `settings_digest`, `count`, `outcome` (`first`, `same`, `changed`) | at each start: a digest of the process's settings, the values `GET /settings` hides left out, compared with the last start's ([UPGRADES.md](UPGRADES.md) §3.5) |
| `labels.configured` | I | split, convert, transform | `labels_digest`, `count`, `outcome` (`first`, `same`, `changed`); then one more for each labelled intake and facility: `labels_digest`, `intake`, `facility` (a facility's only), `declared`, `label_codes` | at each start: the security labels in force ([DS4P-TAGGING.md](../DS4P-TAGGING.md) §5.7), reasons left out. The same digest at two stages means they treat every intake alike |
| `labels.changed` | I, W | split, convert, transform | `intake`, `outcome` (`added`, `raised`, `lowered`, `removed`), `labels_reason` (a lowering's) | an intake's labels differ from the last start's. A lowering or removal is a warning. **Review:** each lowering against the privacy officer's decision |
| `labels.mismatch` | W | convert, transform | `stage`, `labels_digest` (the stage's own), `labels_digest_received` (the stage before's) | once per digest a stage receives on a record message that differs from its own `sdh.labels` digest: the stages were started with different label settings, so a declared intake may have been treated as ordinary at the stage before ([DS4P-TAGGING.md](../DS4P-TAGGING.md) §5.4). **Review:** give every stage of the pipeline the same `sdh.labels` setting, then reprocess the items stored in between if the stage before had fewer labels |
| `labels.prefix_not_applied` | W | split | `stage`, `kind` (`push`, `message-batch`, `table-file`, or `unknown`) | once per kind of item that arrives in an intake with facilities told by prefix, though its name isn't a path a prefix can tell: a push's is its producer's to choose. Its records get the intake's labels alone ([DS4P-TAGGING.md](../DS4P-TAGGING.md) §5.2). **Review:** tell such a facility by organization, or give it an intake of its own |
| `labels.facility_unknown` | W | convert, transform | `stage`, `facility` (a digest, `prefix-` and 16 hex digits, never the prefix) | once per facility digest a record names that the stage's setting has no facility for: its records are labelled by the intake alone (DS4P-TAGGING.md §5.2). **Review:** a prefix renamed or removed while records were in flight; a `part2` facility can't be removed without `labels-lowering` refusing start |
| `labels.lowering_refused` | E | split, convert, transform | `intake`, `outcome`, `check` (`labels-lowering`) | the stage refused to start: an intake declared `part2` at the last start has its labels lowered or removed, and `labels-lowering` isn't waived. **Review** |
| `settings.changed` | W | landing, split, convert, transform | `setting`, `outcome` (`added`, `changed`, `removed`) | a setting differs from the last start's, by name, never its value. **Review:** each against its change ticket |

### 4.2 Leases

The landing node and the split stage's duties run under a lease, so only one instance acts at a time (DESIGN.md
§9).

| Event | Sev | Emitted by | Fields | Meaning |
|---|---|---|---|---|
| `lease.acquired` | I | `LeaseKeeper` | `epoch` | this instance took the lease |
| `lease.released` | I | `LeaseKeeper` | `epoch` | this instance gave the lease up, as it stopped |
| `lease.lost` | E | `LeaseKeeper` | `epoch`, `reason` | this instance lost the lease and stops: another took it, or renewing failed. **Review:** expected in a failover; otherwise a fault |
| `lease.fenced_table` | I | `FencedCommitter` | `epoch`, `table` | a table was marked with this instance's epoch, so an older holder's late commits are refused. **Review** when it follows a `lease.lost` elsewhere |

### 4.3 Splitting items

| Event | Sev | Emitted by | Fields | Meaning |
|---|---|---|---|---|
| `item.started` | I | split | `item_id`, `format`, `bytes`, `generation` | the split stage began an item |
| `item.resumed` | I | split, landing | `item_id`, `offset`, `seq`, `count`, `intake` | work on an item went on from its checkpoint after a restart |
| `item.restart_not_counted` | I | split | `item_id`, `count` | an attempt ended because a service it needs was down, so its restart isn't counted toward the limit (DESIGN.md §9.2) |
| `batch.committed` | I | split | `item_id`, `seq`, `offset`, `count` | a batch of an item's records was committed to `split_records` |
| `batch.settled` | I | split | `item_id`, `seq`, `result` | after a restart or failover, the batch an earlier holder left pending was settled: `committed` if it reached the table, `dropped` if it didn't, to be written again |
| `publish.republish` | I | split | `item_id`, `seq`, `count` | records committed before a restart were sent on again |
| `record.failed` | W | split, convert, transform | `stage`, `item_id`, `seq`, `offset`, `position`, `error_code`, `format`, `rule` (the transform stage, when the check that failed it names one) | a record couldn't be processed. It is kept as it was, put in the fail store, and not sent on (STAGES.md §15.1) |
| `item.split` | I | split | `item_id`, `count` | an item was split into `count` records |
| `item.failing` | W | split | `stage`, `item_id`, `offset`, `error_code`, `reason` | an item failed as a whole and is being ended as failed |
| `item.failed` | E | split | `stage`, `item_id`, `offset`, `seq`, `error_code` | an item ended failed: its records up to the failure are kept, the rest weren't cut. **Review:** each needs a decision (STAGES.md §15) |
| `item.completed` | I | split | `item_id`, `count`, `bytes` | the split stage finished an item |
| `item.progress` | I | split, convert, transform | `stage`, `item_id`, `generation`, `count`, `open_count`, `declined_count`, `result` | an item's progress was announced |
| `stage.item_completed` | I | split, convert, transform | `stage`, `item_id`, `count`, `failed_count`, `result` | a stage finished an item. The same event at every stage, so one query finds an item lost between two (STAGES.md §13.2) |
| `stage.generation_started` | I | split | `stage`, `item_id`, `generation`, `cause`, `run_id` | a new generation of an item began, from a reprocess or a correction |
| `split.generation_interrupted` | W | split | `item_id`, `generation`, `offset`, `count`, `superseded_by` | a generation was stopped because a newer one began |
| `split.interruption_unknown` | I | split | `item_id`, `reason` | whether a newer generation exists couldn't be read; it is checked again |
| `split.completions_numbered` | I | split | `count` | ended items recorded before completions were numbered were numbered, once, at startup (STAGES.md §15.6f) |
| `split.version_held` | W | split | `item_id`, `seq`, `version`, `stored_version` | an item was held: its stored records were made by another version of the stage. It waits for an operator (`release`) |
| `split.release_requested` | I | split | `item_id`, `action`, `operator` | an operator asked for a held item to be resumed or closed |
| `split.released` | W | split | `item_id`, `seq`, `version`, `stored_version`, `operator` | a held item was resumed under this version |
| `split.release_refused` | W | split | `item_id`, `action`, `state` | a release was refused: the item isn't held |
| `split.item_closed` | W | split | `item_id`, `seq`, `stored_version`, `operator` | a held item was closed by an operator, without its remaining records |
| `split.rejected` | E | split | `intake`, `error_code`, `reason` | a landed-item message was refused, such as one not signed by the landing node. **Review** |
| `split.unreadable_version` | E | split | `intake`, `error_code`, `reason` | a message from a newer version of the landing node, held until this stage is upgraded |
| `split.recovered` | W | split (`SplitReconciler`) | `intake`, `item_id`, `reason` | an item landed but never started at split was found, and started |

### 4.4 Record stages (convert, transform) and the stage runtime

| Event | Sev | Emitted by | Fields | Meaning |
|---|---|---|---|---|
| `stage.message_rejected` | E | split, convert, transform | `stage`, `message_type`, `error_code`, `intake`, `reason` | a message was refused: not signed by the stage it should come from, unreadable, or naming storage this stage doesn't read. **Review:** possible attack or fault |
| `stage.unreadable_version` | E | convert, transform | `stage`, `error_code`, `message_type`, `reason` | a message from a newer version of the stage before; it waits until this stage is upgraded |
| `stage.message_unwanted` | I | convert, transform | `stage`, `message_type`, `reason` | a message this stage doesn't act on, acknowledged |
| `record.duplicate` | I | convert, transform | `stage`, `item_id`, `seq`, `broker_message_id`, `version`, `stored_version`, `attempts`, `state` | a record already processed arrived again; its output is sent again, not made again |
| `record.version_differs` | W | convert, transform | as `record.duplicate` | a record arrived again whose stored output was made by another version of the stage |
| `record.claim_lost` | W | convert, transform | `stage`, `item_id` | a worker's claim expired while it was stalled; the worker that took it over stores and sends the record |
| `stage.batch_failed` | W | convert, transform | `stage`, `error_code`, `message_type`, `reason` | a batch failed and will be tried again |
| `stage.claims_left` | E | convert, transform | `stage`, `error_code`, `count` | a batch was about to be acknowledged with some of its records still claimed by its own pod, so it is tried again. **Review:** report it |
| `stage.placement_unknown` | W | convert | `stage`, `item_id`, `seq`, `error_code` | a failed record reached by reconciling, not by its message, so the producer's result can't name the message it came in (DESIGN.md §5.3.16) |
| `convert.record_skipped` | W | convert | `item_id`, `seq`, `format`, `error_code` | a record failed conversion on every attempt and was stored in its original form with the error |
| `transform.record_skipped` | W | transform (the transformer repository) | `item_id`, `seq`, `format`, `error_code` | a record failed mapping on every attempt, or its format isn't mapped, and was stored as it was with the error |
| `stage.result_not_sent` | W | convert | `stage`, `item_id`, `reason` | the producer's `item.result` couldn't be made for an item |
| `stage.results_twice` | W | convert | `stage`, `item_id` | an item's result was already sent; not sent again |
| `results.sent` | I | landing, convert | `item_id`, `message_type` | a receipt or result was sent to the producer |
| `stage.item_total_missing` | W | convert, transform | `stage`, `item_id`, `count` | an item's end never arrived; the stage before is asked for it again |
| `stage.item_total_unreadable` | W | convert, transform | `stage`, `error_code`, `item_id`, `reason` | an item's end couldn't be opened |
| `stage.item_end_resent` | W | split, convert, transform | `stage`, `item_id` | an item's end was sent again to the next stage, which never had it |
| `stage.total_superseded` | I | convert, transform | `stage`, `item_id`, `generation`, `superseded_by` | an item's end for a superseded generation was ignored |
| `stage.item_reopened` | I | convert, transform | `stage`, `item_id`, `reason` | a completed item was opened again, such as when a declined failure is reopened (`failure_reopened`) |
| `stage.records_recovered` | W | convert, transform (`RecordReconciler`) | `stage`, `item_id`, `count` | records never received from the stage before were found in its table, rebuilt and processed (STAGES.md §9) |
| `stage.claims_recovered` | W | convert, transform (`RecordReconciler`) | `stage`, `item_id`, `count` | records whose claims expired with nothing stored, such as when their pod stopped, were processed again from their stored rows |
| `stage.item_completion_recovered` | W | convert, transform (`RecordReconciler`) | `stage`, `item_id`, `count` | an item whose records were all in, but never completed, was completed |
| `stage.reconcile_catching_up` | W | convert, transform | `stage`, `count` | the reconciler is behind, checking days older than its window |
| `stage.reconcile_caught_up` | I | convert, transform | `stage`, `count` | the reconciler has caught up |
| `stage.reconcile_deferred` | I | convert, transform | `stage`, `reason`, `count` | a reconcile run was put off, such as while a backlog drains |
| `stage.reconcile_deferral_capped` | W | convert, transform | `stage`, `count` | a reconcile run was put off as long as it may be, and runs now |
| `stage.completions_numbered` | I | convert, transform | `stage`, `count` | completions recorded before they were numbered were numbered, once, at startup |
| `stage.totals_numbered` | I | convert, transform | `stage`, `count` | item ends recorded before they were numbered were numbered, once, at startup |
| `stage.registry_pruned` | I | convert, transform | `stage`, `count` | finished entries past their retention were removed from the stage's registry |
| `stage.version_blocked` | W | convert, transform | `stage`, `release`, `count`, `version_count` | a new release is kept out until the stage drains the versions it can't read |
| `stage.version_changed` | I | convert, transform | `stage`, `release`, `let_in_by`, `count`, `version_count` | a new release was let in |
| `stage.version_forced` | W | convert, transform | `operator`, `stage`, `release`, `version_count` | an operator accepted a new release without a drain (`version --accept`); its reason is in the fail store, encrypted |
| `stage.reprocess_queued` | I | convert, transform (`ReprocessStore`) | `stage`, `run_id`, `item_id`, `seq`, `cause`, `lineage` | an object was queued to be made again by a reprocess run (STAGES.md §15.8.4) |
| `stage.reprocess_refused` | I | convert, transform | as `stage.reprocess_queued`, and `reason` | an object a reprocess run chose was refused, such as one already superseded |
| `stage.reprocessed` | I | convert, transform | `stage`, `item_id`, `seq`, `run_id`, `generation`, `cause`, `outcome`, `lineage`, `same_output` | an object was made again: `stored` or `failed`, and whether its output matched what it supersedes |
| `stage.reprocess_done` | I | convert, transform | `stage`, `run_id`, `count`, `failed_count`, `refused_count` | a reprocess run ended |
| `message.unsupported_type` | W | landing (an Artemis intake) | `intake` | a JMS message of a type that isn't read as text or bytes; it is taken as empty |

### 4.5 Failures and corrections

The fail store's events (STAGES.md §15), at every stage. Each names the failure by `stage`, `item_id` and `seq`;
the reasons and corrected content are encrypted in the fail store, never in the event.

| Event | Sev | Fields | Meaning |
|---|---|---|---|
| `failure.failed` | W | `stage`, `item_id`, `seq`, `error_code`, `rule`, `lineage` | a record's failure was put in the fail store |
| `failure.declined` | I | `stage`, `item_id`, `seq`, `state`, `from_state`, `operator`, `error_code`, `category` | an operator declined to correct a failure (`decline`), naming whose it is to fix |
| `failure.reopened` | I | as above | a declined failure was opened again (`reopen`) |
| `failure.resolved` | I | `stage`, `item_id`, `seq`, `state`, `from_state`, `operator`, `error_code`, `reason` (`RESEND`), `superseded_by` | an operator resolved a failure by the document its producer confirmed resent it, once that passed the stage (`resolve`); the ticket is kept encrypted, never audited |
| `failure.closed` | I | as above, `reason` `AGREEMENT`, no `superseded_by` | an operator closed a failure as agreed with its producer (`close --agreed`) |
| `failure.retry_submitted` | I | as above, `run_id` for a bulk retry run | an operator asked for a failure to be tried again as it was (`retry`, or `retry-run`, naming the run) |
| `failure.correction_submitted` | I | as above | an operator submitted corrected content for a failure (`correct`, withdrawn 2026-12-13; kept for corrections submitted before) |
| `failure.retried` | I | `stage`, `item_id`, `seq`, `correction`, `operator`, `lineage`, `error_code`, `run_id` (a bulk retry run's) | a retry passed |
| `failure.retry_failed` | I | as above | a retry failed again |
| `failure.corrected` | I | as above | a correction passed: the corrected record is stored and sent on |
| `failure.correction_failed` | I | as above | a correction failed; the failure stays open |
| `failure.superseded` | I | `stage`, `item_id`, `seq`, `state`, `lineage`, `superseded_by`, `reason` | a failure was superseded by a correction's revision, a newer generation, or a producer's resend that passed (`reason` `RESEND`, `superseded_by` the resent document `<itemId>:<seq>`, or the item resent whole; STAGES.md §15.9); kept, linked to what replaced it |
| `failure.resent` | I | `stage`, `item_id`, `seq`, `state`, `copy_id`, `operator`, `error_code` | an exact copy of an item reached the stage; each open failure of the earlier item is flagged, naming the copy (STAGES.md §15.5a). The copy is processed on its own |
| `failure.states_moved` | I | `stage`, `count`, `failed_count` | at startup, failures in states an earlier build used were moved to the current ones, once (STAGES.md §15.8.5) |

### 4.6 Keys, removal and maintenance

| Event | Sev | Emitted by | Fields | Meaning |
|---|---|---|---|---|
| `keys.kek_active` | I | every stage, landing included (`KekWatch`) | `control_scope`, `kek` | the stage now wraps new data with this KEK, after a rotation |
| `keys.kek_refused` | W | every stage | `control_scope`, `kek`, `reason` | a KEK asked for couldn't be used; the stage keeps the one it had. **Review** |
| `keys.rekeyed` | I | every stage (`RekeyPass`) | `control_scope`, `operation_id`, `kek_from`, `kek_to`, `files`, `rows` | stored data was re-wrapped from one KEK to another |
| `keys.rekey_failed` | W | every stage | `control_scope`, `operation_id`, `kek_from`, `kek_to`, `reason` | a re-key failed. **Review** |
| `keys.overlap_started` | I | split, convert, transform (`KeyMaterial`) | `key_role`, `kid`, `kid_previous`, `overlap_until` | at a start: the stage opens messages with the new key `kid`, and still with the old one, `kid_previous`, until `overlap_until` (KEYS.md §5). **Review:** each against the key replacement's change ticket |
| `keys.previous_key_read` | I | split, convert, transform (`KeyOverlapAudit`) | `key_role`, `kid`, `count` | messages were opened with an old key during an overlap: the first at once, then a count at most once a minute for each key, and what is left when the stage stops or the overlap ends. None for a while means the old key can go |
| `keys.overlap_ended` | I | split, convert, transform | `overlap_until`, `reason` (`until_passed`) | the overlap's time has passed: the old keys open nothing more. Audited at the first message after it |
| `keys.overlap_expired` | W | split, convert, transform | `overlap_until` | the stage started with an overlap already over: the old keys weren't loaded. Its settings are to be removed |
| `data.purged` | I | every stage (`PurgePass`) | `control_scope`, `operation_id`, `item_id`, `files`, `rows`, `count`, `ticket`; `kept` where a table kept the item's rows | an item's data was removed from the stage's tables, its corrections deleted and its failures' reasons cleared (D9); at split and transform with the access log on, the subject register keeps the item's rows (`kept` names it) unless `sdh.access-log.purge: remove` (ACCESS-LOG.md §7) |
| `data.purge_adopted` | I | split, convert, transform (`PurgePass`) | `control_scope`, `operation_id`, `item_id`, `ticket`, `requested_by` | the stage took up a purge asked for, and approved, at the landing node: the pipeline's (RETENTION.md §2.4) |
| `data.purge_failed` | W | every stage | `control_scope`, `operation_id`, `item_id`, `reason` | a purge failed. **Review:** the data is still there |
| `item.purged` | I | landing (`GivenUpItems`) | `intake`, `item_id` | the partial rows of an item given up during landing were removed |
| `item.purge_refused` | W | landing | `intake`, `item_id`, `reason` | an item given up wasn't purged, because it had been landed after all (`LANDED`): a landed item is never removed this way |
| `maintenance.retention` | I | every stage (`TableMaintenance`) | `table`, `count`, `reason` | rows older than the retention were deleted: which table, how many files, and the first day kept |
| `maintenance.orphans_deleted` | I | every stage | `table`, `count` | files no snapshot refers to were deleted |

### 4.7 Readers of gold

| Event | Sev | Emitted by | Fields | Meaning |
|---|---|---|---|---|
| `access_log.produced` | I | the transform stage's `access-log` (CLI or control API) | `stage`, `kind` (`patient` or `span`), `format` (`phipa` or `balp`, the form given), `item_id` (the run's ID, under which the people it showed are recorded in the transform stage's register), `count` (rows), `rows` (people shown), `recipient_key`; `operator`, `requested_by`, `approved_by`, `ticket`, `operation_id`, `action_reason` when given | an access log was produced and sealed (ACCESS-LOG.md §6.3). It names no patient; a later log of a patient it showed lists it as a view. **Review:** each against a request on the privacy official's log; each `span` against its ticket |
| `reader.record_read` | I | `connector-queue-reader` (`TelemetryReadAudit`) | `reader`, `purpose`, `table`, `item_id`, `seq`, `record_id`, `outcome` (`read`, `partial`: some resources held back by the lockbox; `restricted`: none of it given), `restrictions` (for `partial` and `restricted`, each `<id>/<version>` that held some back; absent for a record closed by its labels that nothing opened) | a gold record was read outside the stages (HIPAA.md §4.3), or the lockbox refused it, before anything was decrypted (LOCKBOX.md §6.4). No patient is named. **Review:** a reader not registered, or a purpose not expected; refusals to a reader that should have been let in |
| `restriction.rematched` | I | `connector-record-stage` (`ConsentCommands`), the transform stage | `count` (versions put back to resolving), `operator`; the operation's own event names the restriction, or `all` (LOCKBOX.md §6.11). No patient named |
| `restriction.received` | I | `connector-record-stage` (`ConsentCommands`, `ConsentFeed`), the transform stage | `restrictions` (`<id>/<version>`), `outcome` (`new_version`, `unchanged`, `withdrawn`, `already_withdrawn`, `unknown`), `intake` (`operator`, or the consent feed's name, `sdh.stage.consent-feed.name`), `operator` (who added it by hand). No patient named |
| `consent_feed.taken` | I; W if the profile refused a Consent or a full set left restrictions out | `connector-record-stage` (`ConsentFeed`), the transform stage | `feed_id`, `intake` (the feed's name), `objects` (the file's name), `signer`, `count` (Consents), `changed_count`, `refused_count`, `error_code` (the profile's refusals, by code), `outcome` (`full_set`, `changes`), `absent_count` (a full set). No Consent quoted, no patient named |
| `consent_feed.refused` | W | `connector-record-stage` (`ConsentFeed`), the transform stage | `feed_id`, `intake`, `objects`, `outcome` (`unsigned`: no signature within `sdh.stage.consent-feed.settle`; `bad_signature`: none the trusted keys make; `too_large`; `not_a_bundle`). The file is left where it is. **Review:** a refused file is a restriction not yet in force |
| `consent_feed.absent` | W | `connector-record-stage` (`ConsentFeed`), the transform stage | `feed_id`, `absent_count`, `restrictions` (the first 100 names). Reported, never withdrawn (LOCKBOX.md §6.2). **Review:** each is withdrawn by an `inactive` Consent or `restriction-withdraw`, or the feed corrected |
| `restriction.matched` | I | `connector-record-stage` (`RestrictionPasses`), the transform stage | `restrictions` (the version, `<id>/<version>`), `outcome` (`first`, `second`: which pass over the patient index), `count` (gold records it was found to cover some of) | a pass over stored records for a restriction still resolving (LOCKBOX.md §6.3). No patient or record is named. **Review:** a count far from what the custodian expects for the person; a restriction with no second pass after two maintenance intervals |
| `restriction.tested` | I; W if it failed | `connector-record-stage` (`RestrictionPasses`), the transform stage | `restrictions`, `outcome` (`passed`: made active; `ended`: its period over, made active with nothing to decide; `failed`: left resolving, its records still held back from every reader, and tried again within minutes) | a restriction matched twice was tested as a reader it covers would see it (LOCKBOX.md §6.3). **Review:** every `failed`: the restriction contradicts itself (an exception lifting it for the reader it names) or the matching and the reader disagree |
| `restriction.rekeyed` | I | `connector-record-stage` (`RestrictionPasses`), the transform stage | `stage`, `count` (sealed Consents and consent feed files moved) | the restriction duty moved what the register keeps sealed under another KEK to `sdh.crypto.keys.restrictions-kek` (LOCKBOX.md §6.9); each version moved is kept in the store's control log again |
| `restriction.accessed` | W | `connector-core` (`TelemetryReadAudit`), each application reading gold | `reader`, `purpose`, `outcome` (`accessed`: a restriction in force over the record doesn't apply to this reader, for its purpose or as an exception the person made; `overridden`: read under an override grant), `restrictions` (`<id>/<version>`, or `override/<id>`). Emitted before the read's own `reader.record_read`. No patient named (LOCKBOX.md §6.7; IPC Decision 102). **Review:** the privacy official's, with the custodian's list of locked patients |
| `restriction.overridden` | W | `connector-record-stage` (`OverrideCommands`), the transform stage | `override_id`, `ground`, `basis` (for a restriction), `grantee_kind`, `grantee`, `minutes`, `operator` (who put it in force), `consent_from` (on consent). No patient named. **Review:** the custodian's privacy official, for the notices the law gives (PHIPA s. 55.7(7), 42 CFR 2.51(c), EHDS Art. 11(5)); each grant stays on the review list until reviewed |
| `restriction.override_ended` | I | `connector-record-stage` (`OverrideCommands`, `RestrictionPasses`), the transform stage | `override_id`, `ground`, `outcome` (`revoked`, `expired`) |

## 5. Landing events

### 5.1 Intakes

| Event | Sev | Fields | Meaning |
|---|---|---|---|
| `intake.changed` | W | `count` | at a start, `count` of the intake's settings (`sdh.landing.`) differ from the last start's: its type, host, bucket, path or access, say; each is a `settings.changed` too. **Review:** against the change ticket and the risk assessment of the new source (UPGRADES.md §3.5) |
| `intake.reachable` | I | `intake` | an intake that was unreachable can be reached again |
| `intake.unreachable` | E | `intake`, `error_code`, `reason` | an intake's source can't be reached. **Review** if it lasts: items aren't being taken |
| `intake.not_writable` | E | `intake`, `error_code` | a `read-write` intake can't change its source (delete, move or rename after landing), so it doesn't start |
| `connector.directory_claimed` | E | `error_code`, `reason` | the intake's inbound directory is claimed by another deployment, which `reason` names; this node releases its lease and stops (`INBOUND_DIR_CLAIMED`). **Review:** two deployments configured on one directory |
| `landing.last_item_removed` | W | `intake`, `item_id` | at a start, an item of the last commit isn't in the landed items any more, so it isn't announced again. **Review:** it must be on record as purged, or past retention |
| `ledger.repaired` | I | `intake` | the landing ledger was repaired from the landed items after a restart |
| `ledger.memory_low` | W | `intake`, `count`, `bytes` | the ledger's index is near the memory set aside for it |
| `ledger.too_large` | E | `intake`, `count`, `bytes`, `error_code` | the ledger's index doesn't fit the memory set aside; the node doesn't start |

### 5.2 Items

| Event | Sev | Fields | Meaning |
|---|---|---|---|
| `item.landed` | I | `intake`, `item_id`, `kind`, `bytes`, `source_ref`, `sighting` | an item was taken in and committed to `landed_items` |
| `batch.landed` | I | `intake`, `item_id`, `count` | a batch of queue messages was landed as one item |
| `batch.skipped` | I | `intake`, `count` | a batch held no messages to land |
| `item.announced` | I | `intake`, `item_id` | the item's `item.landed` message was sent to the split stage |
| `item.finished_at_source` | I | `intake`, `reason`, `source_ref`, `sighting` | a `read-write` intake finished with the item at its source (deleted, moved or renamed), or found it already in the ledger |
| `item.left_at_source` | I | `reason` | an object was left at its source because it had `changed` since it was landed, or was `gone`; a changed one is landed afresh |
| `item.changed` | W | `intake`, `item_id` | an item changed while it was being landed; what was written is discarded and it is landed again |
| `item.abandoned` | W | `intake`, `item_id` | an unfinished item was given up, as its source was gone after a restart; its partial rows are purged |
| `item.cleared` | I | `intake`, `item_id` | an unfinished item's checkpoint was cleared, for its rows to be purged |
| `item.duplicate_content` | W | `intake`, `item_id`, `count`, `reason`, `source_ref`, `sighting` | an item has the same content as one landed before. It is still landed (no data is dropped); the receipt names the earlier item |
| `item.replaces_ignored` | W | `intake`, `reason` | an item named one it replaces that this intake doesn't know, or named it badly; landed as a new item, with no link |
| `item.resubmitted` | I | `intake`, `item_id`, `operator`, `reason` | an operator's resubmission was landed as a new item linked to the one it replaces |
| `resubmit.refused` | W | `intake`, `item_id`, `operator`, `reason` | a resubmission was refused |
| `push.too_large` | W | `intake`, `item_id`, `bytes` | an HTTP push was larger than the intake allows and was refused |
| `push.broken` | W | `intake`, `item_id`, `bytes` | an HTTP push's body ended early or didn't match its declared length; refused |
| `push.rate_limited` | W | `intake` | a sender pushed past `pushes-per-minute` and was answered `429` with `Retry-After`; once a run, until a push of that sender's is let through again (each is counted in `sdh.push.requests` as `limited`) |
| `push.busy` | W | `intake` | an HTTP push waited `max-wait` for the one before it and was answered `503` with `Retry-After`; the sender tries again |
| `push.replayed` | I | `intake`, `item_id` | an HTTP push with a key already landed was answered with the first receipt |
| `push.unknown_replaces` | W | `intake` | an HTTP push named an item it replaces that isn't known |

### 5.4 Accounting periods

The landing node closes each accounting period ([PIPELINE-ACCOUNTING.md](../PIPELINE-ACCOUNTING.md) §12) while it
holds its intake's lease.

| Event | Level | Fields | Meaning |
|---|---|---|---|
| `accounting.period_late` | W | `period`, `state` (its verdict), `count` (the reasons its report gives) | a period was found past its deadline and not closed: something in it is still in progress, or a stage hasn't counted it. Once a period; it is counted until it closes, and the `SdhAccountingPeriodLate` alert stays on while any period is late |
| `accounting.period_closed` | I | `period`, `state` (`CLOSED` or `CLOSED_WITH_EXCEPTIONS`), `count` (the items landed in it), `report_digest` | a period closed: its report was signed with the pipeline's accounting key and kept in the audit archive's locked store, and the SHA-256 of the signed report is the digest given. Once a period |
| `accounting.period_amended` | I | `period`, `state` (the standing after: `CLOSED` once no exception is left, else `CLOSED_WITH_EXCEPTIONS`), `count` (the failure changes it takes), `report_digest` (the SHA-256 of the signed amendment) | failures of a period closed with exceptions changed after it closed (a retry or resend that passed, a decline, a reopen); they were signed into its next amendment, kept beside its report and chained to it ([PIPELINE-ACCOUNTING.md](../PIPELINE-ACCOUNTING.md) §13). The report itself is never rewritten |
| `accounting.manifest_read` | I | `intake`, `count` (the files it names), `source_ref`, `sighting` | the landing node read a producer's manifest and kept what it declares, matching the files it names that landed already ([PIPELINE-ACCOUNTING.md](../PIPELINE-ACCOUNTING.md) §14). The manifest is never landed |
| `accounting.manifest_refused` | W | `intake`, `reason` (what isn't valid, never the content), `source_ref`, `sighting` | a manifest wasn't valid: it declares nothing, so its files count as undeclared, and it is finished with at the source |
| `accounting.batch_closed` | I | `intake`, `count` (the requests declared) | a producer closed a push batch, declaring the requests it sent; once a batch |
| `accounting.batch_header_refused` | W | `intake`, `item_id`, `count` (the messages) | queue messages carried `sdh_batch` or `sdh_batch_count` that weren't valid: they were landed all the same, in no batch |

### 5.3 Table intakes

Events of an intake that reads an Iceberg table (DESIGN.md §5.3.18). Each also carries the snapshot it concerns as
`sdh.snapshot_id`.

| Event | Sev | Fields | Meaning |
|---|---|---|---|
| `intake.table_history_lost` | W | `intake`, `snapshot_id` | the snapshot the intake had read up to has expired, or the table was rolled back past it. Every snapshot still kept is followed, but appends between the mark and the oldest kept are lost. **Review:** ask the producer to send them again |
| `intake.table_rewrite` | W | `intake`, `snapshot_id`, `reason` | an `overwrite` or `delete` snapshot, which can't be expressed as new items; nothing is landed for it (a compaction is passed over without an event) |
| `intake.table_file_skipped` | W | `intake`, `snapshot_id`, `reason` | a data file couldn't be read: its format (`FORMAT`) or encryption (`ENCRYPTED`) |
| `intake.table_file_missing` | W | `intake`, `snapshot_id`, `reason` | a data file a snapshot names is missing |

## 6. Operators' commands

Every operator command is audited, through the CLI as `admin.<command>` and through the control API as
`control.<operation>`, with `-` in the command's name written `_`: `drain-check` is `admin.drain_check`.

### 6.1 Commands

| Command | Stages | Needs four eyes | Fields it adds (§6.2 and §6.3 for the rest) |
|---|---|---|---|
| `status` | all | | `stage`, `item_id`, `count`, `state` |
| `stuck` | all | | `stage`, `count` |
| `drain-check`, `drain` | all | | `stage`, `release`, `count`; `control_scope`, `claims` |
| `version` | all | | `stage`, `release`; with `--accept`, also `stage.version_forced` |
| `control-state`, `pause`, `resume` | all | | `control_scope`, `paused` |
| `keys`, `rotate` | all | | `control_scope`, `kek` |
| `rekey` | all | yes | `control_scope`, `operation_id`, `kek_from`, `kek_to`, `files`, `rows` |
| `retention`, `retention-set` | all | | `control_scope`, `retention` |
| `health`, `settings`, `compliance`, `locations`, `support-bundle` | all | | — |
| `purges`, `purge` | all | `purge`: yes | `control_scope`, `operation_id`, `item_id`, `files`, `rows`, `ticket` |
| `erase` | all | yes | `control_scope`, `tables`, `objects`, `ticket` |
| `restore-check`, `restore-repair`, `restore-release` | all | `restore-repair`, `restore-release`: yes | `control_scope`, `tables`, `files`, `objects`, `ticket`, `result` |
| `failures`, `waiting`, `decline`, `reopen`, `resolve`, `close`, `retry`, `retry-run`, `export`, `producer-report` | all | | `stage`, `item_id`, `seq`, `state`, `from_state`, `superseded_by`, `correction`, `count`, `bytes`; `export`: `recipient_key`; `retry-run` (`admin.retry_run`): `count` (failures chosen), `error_code` (if chosen by it), `run_id`, `state` (`dry_run` or `submitted`), never the reason; `producer-report` (`admin.producer_report`): `selector` (the span), `recipient_key` (the producer's key), `count` (documents listed); with `--warnings`, `warned_count` (the records listed with warnings); `export` of a record a person's restriction holds back is refused, `outcome` `lockboxed` (LOCKBOX.md §6.4) |
| `shape` | convert, transform | | `stage`, `item_id`, `seq`, `bytes` (the record's), `format` (`xml`, `json`, `text`), `count` (paths in the view), `recipient_key`; `outcome` (`restricted`) when a record with a restrictive security label is refused. Over a span (DEBUG-ACCESS.md §13.3): `kind` `sum`, `selector` (the span), `error_code` (if given), `bytes` (all records'), `count` (records summed), `refused_count` (restricted records left out), `outcome` (`too-few`) when fewer than 11 were left to sum. Each record's read is a `reader.record_read`. A record a person's restriction holds back (LOCKBOX.md §6.4) is refused, `outcome` `lockboxed`; over a span, left out unread and counted in `refused_count`. **Review:** the view is handled as PHI (DEBUG-ACCESS.md §5.1) |
| `coverage` | transform | | `stage`, `item_id`, `seq` (if one record was asked for), `count` (records mapped again), `recipient_key`; `outcome` (`restricted`) when an item with a restrictive security label is refused. With a signed set not yet deployed: `kind` `candidate`, `set_digest`, `set_signer`. Over a span: `kind` `sum`, `selector`, `count` (records mapped again), `refused_count` (restricted items left out), `outcome` (`too-few`). Each record's read is a `reader.record_read`. A record a person's restriction holds back (LOCKBOX.md §6.4) is refused, `outcome` `lockboxed`; over a span, left out unread and counted in `refused_count`. **Review:** the report is handled as PHI (DEBUG-ACCESS.md §5.1) |
| `find-items` | all | | `stage`, `selector` (the span, if given), `outcome` (`patient`, `patient-indexed`, `resource`), `count` (records read), `rows` (records found), `recipient_key`. The identifiers and the resource are never in the event. Each record's read is a `reader.record_read`. Records a person's restriction holds back (LOCKBOX.md §6.4) are left out unread and unlisted, counted in `refused_count`. **Review:** each run should match a reported fault (DEBUG-ACCESS.md §4) |
| `lineage` | split, convert, transform; through the control API only | | `stage`, `item_id`, `seq` (if one record was asked for), `case_id`, `grant_id`, `tier`, `count` (forms given), `bytes` (their content, as stored), `recipient_key`; a refusal's `decision` is `no-active-grant` when no grant lets the read. Each form's read is a row of the grant's reads (`sdh_debug_reads`, in the case's summary), and each record's a `reader.record_read`; the item as landed (split) is read as `restore` reads it. Refused, `outcome` `lockboxed`, if a person's restriction holds the record, or any of the item's records, back (LOCKBOX.md §6.4). **Review:** each against its case and grant; each grant that read something owes its attestation (DEBUG-ACCESS.md §9) |
| `replay` | transform; through the control API only | | `stage`, `item_id`, `seq` (if one record was asked for), `case_id`, `grant_id`, `grant_phase`, `tier` (`2`), `kind` (`own`, or `unsigned` for a fix check's set), `set_digest` (the set replayed), `count` (records replayed), `bytes` (their traces), `recipient_key`; a refusal's `decision` is `no-active-grant` when no grant lets it (an unsigned set needs a fix check's), `set-not-loaded` for a set that won't load, `replay-refused` while another replay runs. Each record's read is a row of the grant's reads and a `reader.record_read`. Refused, `outcome` `lockboxed`, if a person's restriction holds the record back (LOCKBOX.md §6.4). **Review:** each against its case and grant; each `unsigned` digest against the fix that was later signed; each grant that read something owes its attestation (DEBUG-ACCESS.md §8.2, §9) |
| `reprocess` | all | | `stage`, `run_id`, `selector`, `state`, `count` |
| `patients` | all | | `stage`, `item_id`, `count`, `outcome` (`list`, `find`, `find-indexed`), `recipient_key`. **Review:** each run must match a request on the privacy official's log |
| `patients-index` | transform | | `stage`, `count` (records read; each read is a `reader.record_read`). **Review:** each run must match a change ticket |
| `audit-verify`, `audit-export` | all | | `outcome` (`intact` or changed), `count` |
| `audit-find` | all | | `count`, `recipient_key`. **Review:** each run must match a request on the privacy official's log |
| `access-log` | transform | for a span | `stage`, `outcome` (`patient` or `span`), `format` (`phipa` or `balp`), `count` (rows given), `rows` (people shown), `run_id`, `recipient_key`, `ticket` (a span); each run also emits `access_log.produced` (§4.7). A review (`--review`): `outcome` `review`, `count` (findings), `rows` (events reviewed), `recipient_key`; it shows no patient and emits no `access_log.produced`. The identifiers are never in the event. **Review:** each run must match a request on the privacy official's log; each span its ticket |
| `audit-prune` | all | yes | `count` |
| `accounting-count` | all | | `stage`, `period`, `count` (the points counted: two at transform, its own and gold's) |
| `accounting` | all | | `stage`, `period`, `state` (the period's verdict) |
| `accounting-periods` | all | | `stage`, `count` (the periods listed) |
| `accounting-report` | all | | `stage`, `period`, `state` (the period's verdict) |
| `accounting-verify` | landing; in the pod only | | `stage`, `period`, `outcome` (`intact` or `changed`: a signed document missing or wrong). **Review:** a `changed` is an incident |
| `accounting-bucket` | all | | `stage`, `period`, `count` (the identifiers found) |
| `accounting-drill` | all | | `stage`, `period`, `item_id` (the item left out), `ticket`, `state` (`caught` or `missed`). **Review:** each against its drill ticket; a `missed` is a fault to report to the vendor |
| `accounting-gold` | transform | | `stage`, `period`, `count` (the records listed) |
| `accounting-delivered` | transform | | `stage`, `period`, `count` (the receipts that changed a record's outcome) |
| `accounting-acknowledge` | landing | yes, where the period had an unexplained line | `stage`, `period`, `ticket`, `state` (`acknowledged`, or `unchanged` if it already was); `approved_by` with four eyes. **Review:** each against its ticket; one with an unexplained line must have the privacy official's breach assessment (HIPAA-OPERATIONS §3.5) |
| `restore` | split | with `--plaintext`: yes | `item_id`, `table`, `offset`, `bytes`, `outcome` (`plaintext`, `sealed`), `recipient_key`, `ticket`. Refused, `outcome` `lockboxed`, if a person's restriction holds back any record split from the file (LOCKBOX.md §6.4). **Review:** every `plaintext` must have its ticket (HIPAA-OPERATIONS.md §5) |
| `release` | split | | `item_id`, `action`, `correction` |
| `resubmit` | landing | | `intake`, `item_id`, `table`, `state`, `reason` |
| `operator-keys`, `operator-key-register`, `operator-key-revoke` | control API only | | `key_principal`, `sealing_key`, `count` |
| `debug-cases`, `debug-case` | control API only | | `case_id` (one case), `count` (cases listed) |
| `debug-case-open`, `debug-case-approve`, `debug-case-reject`, `debug-case-review`, `debug-case-waive`, `debug-case-close` | control API only | the case's own: approved by someone other than its opener (DEBUG-ACCESS.md §7) | `case_id`, `ticket`, `count` (items, on opening; grants, on closing), `check` (`debug-separate-verifier`, on a waiver); a refusal's `decision` is the case's code (`not-for-yourself`, `separation-of-duties`, `attestation-owed`, `case-not-open`, …). **Review:** each opening against its ticket; each waiver; each case closed, with its summary, against the ticket (HIPAA-OPERATIONS.md §9) |
| `debug-grant-request`, `debug-grant-approve`, `debug-grant-reject`, `debug-grant-revoke`, `debug-grant-attest` | control API only | the grant's own: not by its grantee; tier 2 not by whoever asked | `case_id`, `grant_id`, `grantee`, `tier`, `grant_phase`, `state`; `count` (reads under the grant, on attesting). **Review:** each grant approved; each ended grant that read something has its attestation (DEBUG-ACCESS.md §9) |
| `overrides`, `override-request`, `override-approve`, `override-reject`, `override-revoke`, `override-review` | transform; control API only | the grant's own, on grounds other than consent and the emergencies: neither who asked nor the grantee approves; nor do they review | `override_id`, `ground`, `grantee_kind`, `grantee`, `state`; `count` (grants listed). No patient named. **Review:** every grant on the review list (LOCKBOX.md §6.6) |
| `restrictions`, `restriction-add`, `restriction-withdraw`, `consent-feed` | transform | | `restrictions` (the version, `<id>/<version>`), `outcome` (`new_version`, `unchanged`, `withdrawn`, `already_withdrawn`, `unknown`, `refused`), `error_code` (the profile's refusal), `count` (records its first pass found; restrictions listed). No patient named |
| `restriction-rematch` | transform | | `restrictions` (the restriction, or none for `all`), `count` (versions put back to resolving); never its scope or Consent (LOCKBOX.md §6.11) |

### 6.2 Through the CLI: `admin.<command>`

| Event | Sev | Fields | Meaning |
|---|---|---|---|
| `admin.<command>` | I | `operator`, `result` (`ok`), and the command's fields | the command ran and succeeded |
| `admin.<command>` | W | `operator`, `result` (`failed`), `reason` (an exception's class), and the fields gathered so far | the command failed |
| `admin.<command>` | W | `operator`, `decision` (`needs-approval`), `result` (`refused`) | a four-eyes command was refused, as the CLI can't prove two people (HIPAA-OPERATIONS.md §3.3) unless `cli-four-eyes` is waived |
| `admin.<command>` | W | `operator`, `decision` (`needs-break-glass`), `result` (`refused`) | under the `hipaa` profile, a command that does more than view the stage's state was refused without `--break-glass` ([IDENTITY.md](IDENTITY.md) §3.2) |
| `admin.break_glass` | W | `operator`, `decision` (`break-glass`), `action_reason` | an operator declared a break-glass to run such a command through the CLI; its `admin.<command>` event follows, with the same decision and reason. **Review:** each one, against its incident and the `pods/exec` audit |

`sdh.operator` is the name given to the CLI, which is self-asserted: match each `admin.*` event to the Kubernetes
audit of `pods/exec` by time and pod (HIPAA-OPERATIONS.md §2.4, §3.1). **Review:** every `admin.*` event.

### 6.3 Through the control API: `control.<operation>`

Each call carries `operator` (the authenticated principal), `auth`, `request_id`, and `permission` where one is
needed. Actions add `action_reason` and, where needed, `ticket`.

| Event | Sev | Fields | Meaning |
|---|---|---|---|
| `control.<operation>` | I | `decision` (`allowed`), `result` (`ok`, `not-found`), the command's fields; `parts`, `sealing_key` for sealed answers; `operation_id` for a long operation | the call was allowed and answered |
| `control.<operation>` | I | `decision` (`allowed`), `idempotent_replay`, `result` (`replayed`) | a retried action, answered from its first answer |
| `control.<operation>` | W | `decision` (`allowed`), `result` (`failed`), `reason` | the call was allowed and failed |
| `control.<operation>` | W | `decision`, `result` (`refused`) | the call was refused. `decision` says why: `denied` (no permission), `needs-approval`, `bad-request`, `not-found`, `in-progress`, `key-reused`, `not-on-this-stage`, `not-your-request`, `result-gone`, `sealing-key-not-yours`, `wrong-state`, `held` (the pod's release is held, `control.version_held`), or the command's own refusal code. **Review:** repeated `denied` |
| `control.<operation>` | I | `outcome` (`awaiting-approval`), `operation_id` | a four-eyes operation was asked for and waits for a second person |
| `control.<kind>` | I or W | `decision` (`approved`), `operation_id`, `requested_by`, `approved_by`, `action_reason`, `ticket`, `result` | an approved four-eyes operation ran, by the control pod |
| `control.operations` | I or W | `permission`, `decision`, `result` | operations were listed, or one looked up |
| `control.operation_approve`, `control.operation_reject`, `control.operation_cancel` | I or W | `operation_id`, `decision`, `result` | a second person approved or rejected an operation, or its requester cancelled it. The requester can't approve their own |
| `control.operation_result` | I or W | `permission` (`phi.break-glass`), `operation_id`, `decision`, `result`, `bytes` | a break-glass result was fetched, once. **Review:** each must match its approved operation and ticket |
| `control.unauthenticated` | W | `auth`, `request_id`, `decision` (`unauthenticated`), `result`, `reason` (its class: `no-credential`, `signature`, `keys-unavailable`, `issuer`, `audience`, `expired`, `lifetime`, `mfa`, `principal`, `not-listed`, `other`; [IDENTITY-PROVIDER.md](IDENTITY-PROVIDER.md) §7) | a call whose caller couldn't be authenticated. **Review:** repeated ones |
| `control.network_refused` | W | `client.address`, `network.peer.address`, `request_id`, `decision` (`network-not-allowed`), `result` | a call from outside `sdh.control.allowed-networks`, refused before its caller was looked at (CONTROL-API-DEPLOYMENT.md §2.4). **Review:** each source; many mean a wrong setting or someone trying |
| `control.version_held` | W | `stage`, `release` | a control pod's release is neither its workers' current release nor the one before, nor one accepted since the current one was let in, so its `/readyz` answers `503`, its API refuses every call but the release listing (`decision` `held`), and it takes up no approved operation (UPGRADES.md §3, step 5). **Review:** each; deploy the control Deployment from the workers' release, or, after a restore, accept it (HIPAA-OPERATIONS.md §7 step 4) |
| `control.version_matched` | I | `stage`, `release`, `let_in_by` (`current`, `previous`, `accepted`, `not-checked`) | a held control pod's release became its workers', or was accepted, and it serves again. **Review:** each `accepted` must match a `stage.version_forced` and its ticket |

### 6.4 Debug cases and grants that end on their own

Ended by whichever control pod sweeps first (once a minute), audited once, with no operator:

| Event | Sev | Fields | Meaning |
|---|---|---|---|
| `debug.case_expired` | I | `case_id` | a case wasn't approved within `sdh.control.approval.ttl` |
| `debug.grant_lapsed` | I | `case_id`, `grant_id`, `grantee` | a grant wasn't approved within `sdh.control.approval.ttl` |
| `debug.grant_expired` | I | `case_id`, `grant_id`, `grantee`, `count` (reads under it) | a grant ran its length. **Review:** one with reads owes its attestation (DEBUG-ACCESS.md §9) |
| `debug.case_review_overdue` | W | `case_id` | an open case's review fell due (`sdh.control.debug.review`, at most 30 days); it gives no grant until reviewed. **Review:** each |

## 7. Not audit events: the journal's own health

The journal writer reports on itself in the stage's log (logger `JdbcAuditJournal`), not as audit events, since it
can't journal its own failure. HIPAA-OPERATIONS.md §3.1 asks the analyst to watch for them in the stage logs:

| Log event | Level | Meaning |
|---|---|---|
| `audit.journal_started` | INFO | a chain was opened (`chain_id`) |
| `audit.journal_waiting` | WARN | events are waiting to be written: the database is slow or down. While the journal can't be written, operator commands other than those that only read, and read no PHI, are refused |
| `audit.journal_write_failed` | WARN | a write failed and will be tried again |
| `audit.archive_failed` | WARN | copying the journal to its archive failed, each minute while it does: the store is unreachable or refusing writes, and new entries rest on the journal alone until it is fixed (HIPAA-OPERATIONS.md §3.4) |
| `audit.journal_index_building`, `audit.journal_index_built` | INFO | after an upgrade, an index by item or record is being added to a journal that has entries (`index`, `seconds`); writes go on meanwhile |
| `audit.journal_index_dropped` | INFO | an index a stopped build left unfinished was dropped, to be built again |
| `audit.journal_index_failed` | WARN | an index couldn't be built, and will be tried again in 10 minutes. Lookups are slow until then, nothing is lost |
| `audit.archive_gap` | WARN | the archiver found a gap in a chain it was copying: `audit-verify` reports it as a change |
| `audit.journal_seal_failed` | WARN | a seal couldn't be made; the chain's tail is unsealed until the next |
| `audit.journal_closed` | INFO or WARN | a chain was closed at stop (`entries`); WARN when an event arrived after closing |
| `audit.journal_close_failed` | WARN | a chain couldn't be closed: `audit-verify` will show it `UNCLOSED` |
| `audit.journal_not_closed` | ERROR | events were left unwritten at stop (`unwritten`): they are in the export and console log only |

## 8. Keeping this catalogue complete

`AuditEventsCatalogueTest` (`connector-stage`) reads the main sources of every module, and of the
healthcare-data-transformer checkout when it is beside this repository, and fails if:

- an event named in a call to `Telemetry.audit`, `auditWarn` or `auditError`, or to a helper that audits for
  its caller (`RecordReconciler`'s `Recovery`, `StageRegistry`'s `number`, `IcebergTableSource`'s `report`),
  isn't a row of its own here (`` | `name` | ``);
- a name is built, or given in a variable, at a call site it doesn't know: the families `admin.`, `control.` and
  `failure.` are listed here by hand (§4.5, §6), so a new site must be catalogued, then added to the test;
- a control API operation isn't in §6.1's table of commands.

Without the transformer's checkout beside it, the test can't see the transform stage's one event,
`transform.record_skipped` (§4.4): run it with both checked out before a release.

## 9. Findings

- **Fixed 2026-11-28** (DESIGN.md revision (fp)): the OTLP export now carries `sdh.chain_id` and `sdh.audit_seq`
  (§1), and no event held before the journal opens is dropped from it (the cap of 1,000 is gone).
- **Some operator fields are free text** (`sdh.action_reason`, `sdh.ticket`): see §1 and DATA-FLOWS.md §3.

## Sources

| Statement | Source |
|---|---|
| One call path, three copies; event name prefix | `connector-core` `Telemetry` (`audit`), `AuditJournal`; `connector-runtime` `AuditOnlyLogRecordExporter` |
| Journal tables and columns | `connector-core` `AuditTables`, `JdbcAuditJournal` |
| Export lines | `connector-stage` `AuditCommands` (`audit-export`), `connector-core` `AuditTrail.export` |
| Fields | `connector-core` `Attr`, `Fields` |
| Operator events | `connector-stage` `AdminCli`, `AuditRecord`, `ControlService`, `ControlConfiguration`, `ControlRoute` |
| Four-eyes commands | each command's `approval` (`AuditCommands`, `DataCommands`, `KeyCommands`, `RestoreCommands`, `file-connector` `RestoreCommand`) |
| Failure events | `connector-core` `FailureStore`, `CorrectionStore` |
| Journal health | `connector-core` `JdbcAuditJournal` |
