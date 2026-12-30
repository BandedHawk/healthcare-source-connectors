# Upgrades and patching

For the platform administrator who deploys a release, the operators who pause and resume the pipeline around it,
and the security official who sets how quickly fixes are taken. It covers what a release changes, what keeps data
whole across it, how to take one, how to go back, and how to take patches to the parts the customer runs. It is
HIPAA.md §11.2's document D12, for the customer's patch management (§ 164.308(a)(1)(ii)(B), (a)(5)(ii)(B)) and
for keeping data whole while the system changes (§ 164.312(c)(1)). The design behind it is DEPLOYMENT.md,
"Upgrading" and "Changing a stage's version", and STAGES.md §14.4a; each kit's README has a section "Changing the
version". It also covers testing a new WSTL set (§3.4) and changing a pipeline's configuration (§3.5), such as
moving an intake from a directory to SFTP, which HIPAA treats as an operational change: evaluate again
(§ 164.308(a)(8)) and update the policies and procedures (§ 164.316(b)(2)(iii)). What the vendor commits to (how
soon fixes are released, how to report a vulnerability) is [VENDOR-COMMITMENTS.md](VENDOR-COMMITMENTS.md) (D11, a
draft).

It describes a pipeline deployed from `deploy/reference/` and the kits' READMEs, with the `hipaa` compliance profile
on. **A release never loses or rewrites data on its own.** Every record is stamped with the version of the stage
that made it, a new release starts work only once nothing is part way under another version, tables only gain
columns, and a message no stage can read yet waits on the broker rather than being dropped.

## 1. What a release changes, and what keeps data whole

Every new build is a new release at every stage, even one that changes nothing a stage does: the build is part of
the version each record is stamped with (STAGES.md §14.2).

| What changes | What keeps data whole | Where |
|---|---|---|
| **The stage's version:** the build, the splitter or the format's mapping, the WSTL set, and a digest of the settings that change the output | the **drain check:** a pod of a new release waits, not ready and taking no work, while any item is part way under a version it wouldn't stamp; the old pods finish those items. An item is made under one version | `DrainGate`; §3 |
| **The messages between the stages:** the contract version, now `3.0` | a reader takes any minor version of its major, and ignores fields it doesn't know. A later major version waits on the broker, unacknowledged, until the stage is upgraded; an earlier one, which no upgrade reads, is rejected and its item recovered by the reconcilers | `ContractVersion`; §3.1 |
| **The database's tables** (registries, fail store, control tables) | each pod makes its tables at startup, and a release only **adds:** a table, a column, an index, or drops a default, a `NOT NULL` or, once (§3.31), a key too narrow for what it kept. So the old pods, still running through the rollout, and the release before, after a rollback, read them | `SchemaChanges`; §4 |
| **The Iceberg tables** | only optional columns are added, at startup; a reader that doesn't know one ignores it | `IngestTables` |
| **Settings** | a setting that changes the output is in the version's digest, so it is a new release, held by the drain check like a new build. Under the `hipaa` profile a release may add compliance checks: a pod that fails one refuses to start, naming the check (CONFIGURATION.md) | §3.3 |
| **Keys** | a release changes no key, and reads what earlier releases sealed | KEYS.md |

## 2. Before taking a release

1. **Verify it.** Check the tarball's signature, the image's signature and its SBOM attestation, with the release's
   `cosign.pub` (each kit's README, "Verify what you received"). Deploy images by digest, never by tag, and admit
   only signed ones (HARDENING.md).
2. **Scan it yourself,** with your own scanner, from the image's SBOM. The release was scanned before it was signed
   (DESIGN.md §14.5): no High or Critical vulnerability with a fix available, and each accepted finding written down
   with a reason. Vulnerabilities published since then are only found by scanning again.
3. **Read what the release says changed:** a new contract major version, a table change, a new compliance check, a
   setting renamed (§7: there are no release notes yet).
4. **Take a backup point** of the database (HIPAA-OPERATIONS.md §7), and record it. A release that changes a table
   or the registries is followed by a restore test (HIPAA-OPERATIONS.md §7).
5. **Check each queue's retention** against the time the pipeline will be paused (Kafka and Pub/Sub 7 days by
   default, SQS 4). Messages waiting longer than that are lost, and only the reconcilers find their items again.
6. **Try it first** on a pipeline that isn't production, with synthetic data: `scripts/harness.sh` runs the control
   harness's scenarios against a throwaway pipeline (CONTROL-API-DESIGN.md, H1 to H3).

## 3. Upgrading a pipeline

The whole pipeline, with nothing part way anywhere:

1. **Pause the landing node** (`pause`, `pipeline.operate`; HIPAA-OPERATIONS.md §7.1). It lists nothing more, and
   answers pushes `503` with `Retry-After`, so senders try again later. What it has landed goes on through the
   stages.
2. **Wait until each stage is empty:** `drain-check` in a pod of each of the split, convert and transform stages
   lists nothing part way, and each input queue has no lag. Open failures, held split items, pending corrections
   and queued reprocessing never hold a release: each is made, when it runs, under the version running then.
3. **Deploy the stages last first:** transform, convert, split, then the landing node. A stage is always upgraded
   before the one that sends to it, so no stage receives a message newer than it reads (§3.1).
4. **Check each stage's new pods are ready:** each audits `stage.version_changed` with how it was let in
   (`drained`). A pod held back audits `stage.version_blocked` (how many items hold it, never which), and
   `drain-check` in it says what holds it.
5. **Deploy each stage's control Deployment** with its workers, from the same release. The control pods take no
   work, and the drain check doesn't hold them; but a control pod of a release its workers haven't let in, or have
   moved two releases past, isn't ready, refuses its API's calls and runs no approved operation until they match,
   or until an operator accepts its release (`version --accept`, which lets in its workers too) (§7).
6. **Resume the landing node.**

How each stage takes a new release:

| Stage | Deployment strategy | Held by the drain check | During the rollout |
|---|---|---|---|
| Landing | two replicas, active and standby; `strategy: { type: Recreate }` with an HTTP push intake (a standby is never ready) | no: it stamps no version | with Recreate, pushes are refused until the new active node takes the lease, within about a minute |
| Split, convert, transform | `rollingUpdate: { maxSurge: 1, maxUnavailable: 0 }`: a new pod first | yes | the old pods go on; a new pod is ready only once let in. A new pod that fails to start (a refused compliance check, say) never takes an old one down |

**Why the stage before is paused, not the stage itself.** A paused stage takes nothing from its queue. At the
convert and transform stages an item is part way while some of its records are stored and others are still on
the queue; pausing the stage itself (`drain`) leaves them there, so its new pods stay held until it is resumed. A
`drain` is for stopping a stage with nothing in a pod, not for changing its version. Pausing what feeds the stage
lets it empty its queue and finish its items.

**How long it takes:** the time the stages take to empty their queues, plus a rollout per stage. In the sandbox a
held pod was let in at its next check, within the minute (SANDBOX.md, the drain check, 2026-11-10); a held pod
checks every `sdh.stage.version-check-interval`. The time at production size has not been measured (§7).

| Setting | Default | What it does |
|---|---|---|
| `sdh.stage.version-check-interval` | 1m | how often a pod held back by the drain check checks again |

### 3.1 The contract between the stages

Every message carries its contract version, `"v": "<major>.<minor>"`; this release writes `3.0`.

- **A minor version** only adds optional fields. Stages of different minor versions work together, in either order.
- **A later major version** than a stage reads is not dropped: the stage audits `split.unreadable_version` (or
  `stage.unreadable_version`) and leaves the message unacknowledged, so it is delivered again, with a growing pause,
  until the stage is upgraded. The messages behind it wait. The split stage still finds the items by reconciling.
- **An earlier major version,** a message the release before sent and still queued, is never read, so it isn't held:
  it is rejected and acknowledged (`split.rejected` or `stage.message_rejected`, reason `EARLIER_VERSION`), and its
  item is recovered by the reconcilers or by a reprocess at the split stage.

With the pipeline emptied first (§3), no message of another major version is in flight when the stages change.

### 3.2 One stage only

A new WSTL set at the transform stage, a mapping at the convert stage, or a setting in the version's digest changes
that stage's version alone. Pause the stage before it, wait until its `drain-check` lists nothing part way, deploy
it, check `stage.version_changed`, and resume. At the convert stage, a change to one format's mapping waits only on
that format's items.

### 3.3 When it can't wait

If a new pod is held and the change can't wait, an operator accepts its release in that pod (`version --accept`,
with the reason on standard input, kept encrypted): audited `stage.version_forced`, and the pod is let in
(`forced`) at its next check. An acceptance counts only until another release is let in (since 2026-12-02,
DESIGN.md (hi)): to roll back to a release accepted before, accept it again. An item then made under two versions is recorded as such: the convert stage audits
`record.version_differs`, and the split stage holds an item whose stored records another version made
(`split.version_held`) until an operator releases it (`release`). Nothing is lost, but the item is no longer made
under one version: record why in the ticket.

**After an outage, restart on the same release, let it drain, then upgrade** (PERFORMANCE.md §8). A new release
started straight after an outage is held until the old version's items are finished, and no old pod is left to
finish them.

### 3.4 Testing a new WSTL set

A WSTL set decides what goes into gold: a mistake in one maps records wrongly, or leaves a field out, without an
error. The stage checks only that the set loads (a set that won't load stops the stage's start, before it takes any
message, so no record fails) and puts the set's digest in its version. Whether the output is right is the customer's
test, before production.

A set your own team made with the WSTL set kit (its guide, `wstl-set guide`) comes as a bundle (`.wstlset`) that
its reviewer checked and signed: the kit has already run step 1's review record and, on the set's cases, steps 3
and 4. Verify it first, against your reviewers' public keys: `wstl-set verify <bundle> --signers <keys>` checks that
the set is the one checked, the check passed and a reviewer signed it. Then steps 2 to 5 as for any set, on a
corpus rather than cases, and deploy it with `render.sh`'s `WSTL_BUNDLE` and `WSTL_SIGNERS` (deploy/reference/README,
"Deploying"), which pin and check its signature for you:

1. **Review the change as code.** Keep the set in version control, have each change reviewed by someone other than
   its author, and raise the `version` in its `wstl-set.json`. Record the set's name and version in the change
   ticket.
2. **Run it on a pipeline that isn't production,** with synthetic or de-identified documents only, never real PHI.
   Land a corpus under the current set, deploy the new one (§3.2), and reprocess what the current set made:
   `reprocess --made-by <current version>` at the transform stage, with `--dry-run` first (STAGES.md §15.8.4).
   `reprocess --status --run <id>` gives each record's outcome, `same`, `different` or `failed`. Every `different`
   should be one the change meant, and every `failed` explained: each is an open failure with its code.
3. **Check that it is deterministic:** reprocess again what the new set made (`--made-by <new version>`). Any
   `different` means the set doesn't give the same output for the same input (a clock, a random number or a UUID
   in it), which the stage can't otherwise detect. Don't deploy such a set (STAGES.md §17.10.2).
4. **Validate the bundles** against the profile the set says it makes (`makes`; US Core 6.1 for C-CDA), with the
   validator your gold readers rely on.
5. **Pin it, and deploy it in production** as §3.2. `set-digest` prints the set's digest as the stage computes it
   (the transform stage's README, "The WSTL set"); give it to the stage as `sdh.transform.wstl-digest`, and the
   stage refuses to start with any other set (`transform.set_not_loaded`, naming both digests). Under the `hipaa`
   profile the pin or a signature is required: without either the stage doesn't start (`wstl-unpinned`,
   CONFIGURATION.md §1). To sign it, the reviewer signs the line `set-digest` prints (`cosign sign-blob
   --tlog-upload=false`, or `openssl dgst -sha256 -sign`), and the stage, given the reviewers' public keys as
   `sdh.transform.wstl-signers` and the signature as `sdh.transform.wstl-signature`, loads only a set one of them
   signed (the transform stage's README, "Or sign it"). Put the set in a
   new immutable ConfigMap named for it, and change the Deployment's ConfigMap and pin together: a new set is then
   always a change of the Deployment, which `kubectl rollout undo` takes back with the set. Check that the release
   `stage.version_changed` names, and `version` lists, carries the set's name, version and digest as tested.
   Records already in gold stay as the old set made them; to map them again under the new one, reprocess them
   (`--made-by`), which keeps the old ones, superseded (§4, "Its data").

**Who may change it.** The set is a ConfigMap mounted read only, not part of the signed image (STAGES.md §17.10.2),
so whoever can change it, or the Deployment, can change how PHI is mapped. Give write access to both only to those
who may deploy the stage (Kubernetes RBAC). With the pin, a set can't be swapped without the Deployment being
changed too, which the API server's audit log records; a version change that no ticket accounts for is a security
incident to look into (HIPAA-OPERATIONS.md §6). With a signature, the pin's deployer no longer decides what runs:
only a set signed by a reviewer's key loads, so keep the signing keys with the reviewers (in a KMS, ideally),
out of reach of those who deploy, and the signers' ConfigMap as guarded as the Deployment, since whoever can
change it can add a key. **Never edit a set's ConfigMap in place:** a mounted ConfigMap
changed in place is changed under the running pods, which go on with the set they loaded, while each new pod (KEDA
scaling out, a restart, a node drained) loads the new one, a new release the drain check holds back, not ready, so
the stage quietly loses the pods it scales to. An immutable ConfigMap refuses the edit.

**Why not send a set to running pods.** A set is code that decides what PHI goes into gold, and the stage's
guarantees rest on a pod's set being fixed for its life: an item made under one version, the drain check, and
reprocess outcomes compared by version. A way to load a set into a running pod would break those, and would be a
way into pods that hold decrypted PHI, needing its own permission, signature check, approval and audit: what a
Deployment change already has. A new set needs no new image, only a rollout.

### 3.5 Changing a pipeline's configuration

A change to a pipeline's settings, Secrets or manifests that isn't a new release still changes how PHI is
received, held or sent. What the product notices of one:

| What changes | What the product records | What it doesn't |
|---|---|---|
| A split, convert or transform setting that changes the output (one in the version's digest) | a new version: held by the drain check, audited `stage.version_changed` | |
| A WSTL set | a new version, by the set's digest (§3.4) | |
| A compliance waiver | `compliance.waived` at every start, with its reason | |
| Any other stage setting: a broker, a database, a key, a limit | `settings.checked` at every start, with a digest of the settings; `settings.changed` for each that differs from the last start's, by name | its value before or after: `GET /settings` (the control API's `settings`) shows what is set now; a secret's change (a password, a key's content), since secrets are left out of the digest |
| The landing node's intake: its type (a directory to SFTP, say), host, bucket, path or access mode | the same, and `intake.changed`, for review, when any of `sdh.landing.` differs | its credentials' change, as above |

So the product records *that* a setting changed, and which, never what it was or who changed it. The rest of the
record is the customer's: the change ticket, the manifests in version control, and the Kubernetes API server's
audit log of who changed a ConfigMap, Secret or Deployment. Keep the output of `GET /settings` (secrets removed)
from before and after the change with the ticket, and match each `settings.changed` to one.

**What HIPAA asks.** The Security Rule has no standard named change management, but a change of this kind is an
"operational change" under two of them: the evaluation is to be done again in response to it (§ 164.308(a)(8)),
and the documentation reviewed and updated (§ 164.316(b)(2)(iii)). The risk analysis and risk management are
ongoing (§ 164.308(a)(1)(ii)(A)–(B)), and the change must keep the audit controls (§ 164.312(b)), integrity
(§ 164.312(c)(1)) and transmission security (§ 164.312(e)(1)). The proposed Security Rule (90 FR 898, not final;
HIPAA.md §2) would also require a technology asset inventory and a network map, reviewed at least every 12 months
and whenever the environment or operations change.

**Changing an intake** (a directory to SFTP, a bucket to HTTP push, a new sender's server):
1. **Assess it first,** with the security official: the new transport's risks in the risk analysis; the sender's
   agreement (a BAA where the sender's server, or a third party's, now holds the PHI on its way); the network map
   (NETWORK.md §7) and asset inventory; and who now holds which credentials.
2. **Set it up to CONFIGURATION.md's requirements** for the transport: an SFTP server's host key pinned in
   `known-hosts`; SMB 3 with encryption; TLS and the sender's authentication for a push. The compliance profile
   refuses the plaintext endpoints it knows of, and checks nothing else about the new source.
3. **Empty the old source first.** Let the landing node land everything on it (with `access: read-write`, nothing
   is left there), then pause it (§3, step 1).
4. **Prefer a new intake name** (`sdh.landing.intake`) for a new kind of source. The name keys the landing lease,
   the checkpoint and the ledger, and an item's source reference is the intake name with the item's path relative
   to the source. Under a new name the ledger starts empty, so a file found on both sources is landed again, as a
   duplicate (`item.duplicate_content`; nothing is dropped). Under the same name, a file at the same relative
   path is taken for one already landed only if its size and version are the same as each source reports them: a
   directory and SMB report a file's time in milliseconds, SFTP in whole seconds, and an object store adds the
   object's ETag or generation. So a file moved from a directory to SFTP with its time kept is taken for the one
   landed if that time has no fraction of a second, and landed again (a duplicate, nothing dropped) if it has one
   or its time wasn't kept; a file moved to an object store is always landed again (tested for a directory and
   SFTP, §7). That is why step 3 empties the old source first.
5. **Deploy and resume,** then check: `connector.started` from the new pod, no `intake.unreachable`, and an item
   followed through to gold. Record in the ticket the settings before and after, when, and who approved it.
6. **Retire the old source:** revoke its credentials, remove its firewall rules and network policies, and dispose
   of anything left on it under your disposal policy (HIPAA-OPERATIONS.md §8).

### 3.6 Moving to a database role per stage

Before 2026-11-28 (DESIGN.md revision (fq)), `deploy/reference/postgres.sql` gave each stage a login role that
acted as the pipeline's catalog role, which owned everything, and the landing node kept its tables in `public`.
Now each stage's role owns a schema of its own and reaches the rest only as IDENTITY.md §2.3 says. The new release
works on a database laid out the old way, with the old settings. The new settings need the new layout: a landing
node started with them on the old one would make an empty schema of its own, and land its source again. Changing
it is a one-off, with the pipeline stopped:

1. **Stop every stage** of the pipeline (scale each to 0, control pods too), and back up the database
   (HIPAA-OPERATIONS.md §7).
2. **Deploy the new release's settings** with each stage's lease table in its own schema
   (`sdh.lease.jdbc.table`: `landing_<p>.sdh_lease`, `split_<p>.sdh_lease`, `convert_<p>.sdh_lease`,
   `transform_<p>.sdh_lease`, as `deploy/reference/*-application.yml` have them), still scaled to 0.
3. **Run `deploy/reference/postgres-stage-roles.sql`** as a superuser or the managed service's administrator,
   with `-v pipeline=<p>`. It moves the landing node's tables from `public` to `landing_<p>`, gives each stage's
   tables to its role, and makes the grants (the next stage's `stage_item`, and the landing node's purges for the
   stages after it, which `sdh.maintenance.purges-from` reads). It deletes nothing; a table it can't move (one by
   the same name already in `landing_<p>`) stays in `public`, reached by no stage, for the customer to keep or
   remove under their policy.
4. **Start the stages** and check: each reaches `connector.started`, `audit-verify` passes on each stage's chain,
   and an item goes through to gold.

Going back is restoring the backup of step 1. Leases are the one thing not carried over for the record stages:
their old rows stay with the landing node's table, and each stage takes a new lease in its own table at start.

### 3.7 Indexing gold's records for the patient lookup

From 2026-11-30 (DESIGN.md revision (ha)) the transform stage keeps a patient index beside gold, made at its first
start on that release, and indexes every record it stores from then. Records stored before, and those stored by
pods of the release before while the upgrade rolled out, aren't in it, so the lookup doesn't find them through it.
Once the last such pod has stopped, a data admin indexes them, under a change ticket, a span at a time, backwards
from the time `patients` prints ("holds every record from"), with the first span's end after the rollout finished:
`patients-index --from <date> --to <date>` (HIPAA-OPERATIONS.md §4.1). It reads every FHIR record of the span, so
plan it as a reprocess of that span is planned: off the busiest hours. Going back to a release without the index
leaves the index as it is; records stored meanwhile aren't indexed, so index their span after coming forward again.


### 3.8 Sharing sealing keys and debug cases across a pipeline's stages

Before 2026-12-08 (DESIGN.md revision (hy)), each stage's control API kept the principals' sealing keys and the
debug cases beside its own audit journal, so a case opened at one stage was unknown at the others
(DEBUG-ACCESS.md §13.7). Now they're kept in the pipeline's shared control schema, `control_<p>`, which every
stage's control API reads and writes. Nothing stops: the stages' workers don't use it.

1. **Close any open debug case** at the stage it was opened at: one left open stays where it is, unreached, with
   its grants and reads, for the audit.
2. **Lay the database out again:** run `deploy/reference/postgres-relayout.sql` with `-v pipeline=<p>`, as a
   superuser or the managed service's administrator. It makes `control_<p>` and its tables, owned by the catalog
   role, and grants every stage's role their use; it changes nothing else.
3. **Set `sdh.control.shared-schema: control_<p>`** in the control APIs' settings (`deploy/reference/k8s/
   control-application.yml` has it), and restart each stage's control pods.
4. **Register the sealing keys again** (`POST /operator-keys`, `keys.admin`): those registered before stay in each
   stage's schema, where no control API reads them now.

Going back: unset `sdh.control.shared-schema` and restart the control pods; the keys and cases made since stay in
`control_<p>`.

### 3.9 Taking the release that archives the audit journal

From this release, every stage and control API copies its audit journal to a locked object store
(HIPAA-OPERATIONS.md §3.4; DESIGN.md (jc)), and under the `hipaa` profile **a stage refuses to start** without
one (`audit-archive`), or with one whose store doesn't say it locks what is written (`audit-archive-lock`). So,
before the upgrade, not after:

1. **Agree the archive's retention with counsel** (six years from creation, by default) and where it lives: a
   bucket or container in a separate account or subscription is recommended (HIPAA-OPERATIONS.md §3.4).
2. **Make the store** with Object Lock (S3, or an S3-compatible store that has it, SeaweedFS among them), a locked
   retention policy (GCS), or a locked time-based immutability policy (Azure, whose check is waived with that
   reason: §3.4). On AWS the reference's `platform/` makes it (`audit` bucket, `audit_archive_retention_days`).
3. **Give the stages' and the control APIs' identities** write and read on it, never delete: on AWS the
   reference's stage policies (`AuditArchiveBucket`, `AuditArchiveObjects`); elsewhere the store's equivalent.
4. **Add the settings** to each stage's: `sdh.telemetry.journal.archive.location` and the store's settings under
   `sdh.telemetry.journal.archive.properties`, as for a catalog (`deploy/reference/*-application.yml`). The
   settings are in the version's digest: the change is held by the drain check like the new build, with which it
   goes.
5. **Upgrade as §3,** then check: each stage's log has no `audit.archive_failed`, and within a few minutes
   `audit-verify --archive` reports `changed: 0` on every stage. Entries written before the upgrade are copied too,
   chain by chain, within the first minutes; a large journal takes longer, `sdh.audit.archive_lag` falling as it
   goes.
6. **Route the new alert,** `SdhAuditArchiveBehind` (`deploy/reference/prometheus-rules.yaml`), to the people who
   answer it.

Going back to the release before (§4) leaves the archive as it is: the older release doesn't write to it, so
`audit-verify --archive` after a later upgrade reports `UNARCHIVED_TAIL` for the gap until the new release copies
it. Under the `hipaa` profile, the release before starts without the archive, since it has no such check.

### 3.10 Taking the release that counts the pipeline's accounting

From this release (docs/PIPELINE-ACCOUNTING.md §10, part AC1), each stage counts its own point of each accounting
period, and keeps the count in `control_<p>.sdh_accounting_count`, in the pipeline's shared control schema. The split
stage and the record stages also note, with each item's end, how many records it passed on (a `passed` column on
`split_item` and `stage_item`, added by the stages themselves at startup).

1. **Lay the database out again** before the upgrade: run `deploy/reference/postgres-relayout.sql` with
   `-v pipeline=<p>`, as for §3.8. It makes the table, owned by the catalog role, and grants every stage's role its
   use. It changes nothing else.
2. **Upgrade as §3.**
3. **Account from the first whole period after the upgrade.** Items whose end was sent before it carry no passed
   count, so a period they belong to can't balance and would show them as unexplained. Count only periods that
   start after the upgrade.
4. **Give every stage's workers the shared control schema,** `sdh.control.shared-schema: control_<p>`, as each
   stage's control API already has it, and the `sdh.accounting.*` settings, the same at every stage (the reference
   `*-application.yml` show both, at their defaults). The stages then count every 15 minutes (PIPELINE-ACCOUNTING.md
   §11; HIPAA-OPERATIONS.md §3.5). The first periods counted after the upgrade include the one under way and the one
   before it, which step 3 says can't balance: read from the first whole period after.

5. **Closing periods (AC3, PIPELINE-ACCOUNTING.md §12).** Run the relayout of step 1 again from this release: it
   also makes `control_<p>.sdh_accounting_period`, which every stage reads and the landing node alone writes. Have
   the key custodians make the accounting key (`aws_kms_key.accounting` in `deploy/reference/aws/terraform/keys`,
   INSTALL-AWS.md §4.3; elsewhere an EC P-256 signing key the landing node alone may sign with), and give the
   landing node `sdh.accounting.key` (`kid`, `key-ref`). The audit archive must be set at the landing node, its
   lock retention at least six years: with the key and no archive, the landing node refuses to start. Without the
   key, nothing changes: periods are counted but never closed. Where a record stage's registry is pruned, its
   `sdh.stage.retention.after` must now be at least `sdh.accounting.deadline` and a day (25 hours by default), or
   it refuses to start; and its items' rows are kept until their period closes. Pipelines with no transform stage
   set `sdh.accounting.stages: [landing, split, convert]` at every stage, or their periods never close. The
   periods counted from before step 3's first whole period will close `CLOSED WITH EXCEPTIONS`, for want of the
   passed counts: note them as such in the pipeline's records.

6. **Amendments and acknowledgement (AC4, PIPELINE-ACCOUNTING.md §13).** Run the relayout of step 1 again from this
   release: it adds the columns of `control_<p>.sdh_accounting_period` and makes `sdh_accounting_change` and
   `sdh_accounting_open`, with their grants (split, convert and transform write; the landing node reads and marks).
   Add `accounting.acknowledge` to `sdh.control.permissions` in every stage's `control-application.yml`, mapped to the
   accounting reviewers' group (`sdh-accounting-reviewers` in the reference), at least two people: the acknowledging
   itself is served at the landing node. Optionally set `sdh.accounting.acknowledge-within` at the landing node (3
   days by default) and add the reference rule `SdhAccountingPeriodUnacknowledged`. A period closed with exceptions
   before this release has no open failures or unexplained line recorded (the columns are new), whatever its report
   says: it isn't watched for amendments, and it can be acknowledged by one person. Its failures are still in the
   stages' failure lists. Each such period is alerted as unacknowledged once `acknowledge-within` has passed: read its
   report, and acknowledge it once under the upgrade's ticket.
7. **What producers declare (AC5, PIPELINE-ACCOUNTING.md §14).** Run the relayout of step 1 again from this
   release: it adds the columns `undeclared` and `mismatched` to `control_<p>.sdh_accounting_count` and makes
   `sdh_accounting_batch` and `sdh_accounting_declared`, with their grants (the landing node writes; split reads).
   Nothing else is needed: by default (`sdh.landing.declarations: allowed`) nothing is required of producers, and
   items no producer declared are counted as undeclared and balance. A file named `*.sdh-manifest` is from this
   release read as a manifest, never landed, where the shared control schema is set: if a producer already sends
   files with that ending as data, rename them before the upgrade. To have producers declare what they send, agree
   the form with each (HIPAA-OPERATIONS.md §3.5) before setting `required`. A push with `SDH-Document-Count` but no
   `SDH-Batch` is refused `400` from this release.
8. **The buyer's delivery (AC6, PIPELINE-ACCOUNTING.md §15).** Run the relayout of step 1 again from this release:
   it makes `control_<p>.sdh_accounting_receipt`, with its grant (the transform stage reads and writes), and adds
   `record_id` to `sdh_accounting_change`. Add `accounting.deliver` to `sdh.control.permissions` in every stage's
   `control-application.yml`, mapped to the loader's service identity only (`sdh-fhir-loader` in the reference); it
   is served at the transform stage. Nothing else is needed: by default (`sdh.accounting.receipts: optional`) a
   period closes without receipts, its delivery shown as not reported. Periods counted before the upgrade have no
   delivery point; from the first count after it, the transform stage counts one for every period it counts. From
   this release the landing node amends any closed period with changes pending, not only those closed with
   exceptions.
9. **The people and the schedule (AC7).** Put at least two people in `sdh-accounting-reviewers`, route the
   accounting alerts, and add the daily review, the privacy official's weekly review and the quarterly drill to the
   buyer's calendar (HIPAA-OPERATIONS.md §1.1, [ACCOUNTING-RUNBOOK.md](../ACCOUNTING-RUNBOOK.md); on AWS,
   INSTALL-AWS.md §5.5). Once the first period after the upgrade closes, run the drill at every stage on it
   (ACCOUNTING-RUNBOOK.md §7) and keep the answers with the upgrade's record. The drill and `accounting-bucket` need
   no new permission or table.

With set signing on, the transform stage's version also names its set's signer from this release
(PIPELINE-ACCOUNTING.md §10.6). The build is part of every version, so an upgrade changes the version anyway, and
the drain check of §3 treats it as it would any upgrade.

Going back to the release before (§4) leaves the tables and columns as they are; the older release neither reads nor
writes them (one before AC4 reads only the period table's first six columns). One before AC5 lands a manifest as any
other file, and ignores the batch headers.

### 3.11 Taking the release that limits the catalog and checks revocation anew

From this release (DESIGN.md (jl), (jm)):

1. **The catalog's row security.** Run `deploy/reference/postgres-relayout.sql` with `-v pipeline=<p>`, as for
   §3.8, before or after the upgrade; it may run with the stages up. It turns on row-level security on the Iceberg
   catalog's two tables, so each stage may change only its own tables' rows. A pipeline whose catalog names,
   namespaces or table names differ from the reference settings gives its own as psql variables (`catalog_name`,
   `gold_catalog_name`, `landing_namespace`, `records_namespace`, `gold_namespace`, `split_table`,
   `records_table`), or a stage's commits are refused. Going back: `ALTER TABLE public.iceberg_tables DISABLE ROW
   LEVEL SECURITY` and the same for `iceberg_namespace_properties`, as the administrator.
2. **Revocation of client certificates.** Nothing to do for a control API or push intake with a lists' file, OCSP,
   or both: they work as before, through the stage's own trust manager now. Two changes show: a good OCSP answer is
   reused until its next update (at most `ocsp-cache-max`, 24 h), so the responder is asked far less and a
   certificate revoked since is let in until then; and the reloads log `<listener>.crl_reloaded` as before but are
   no longer a Tomcat reload. To use what is new, set `crl-urls`, `crl-fetch`, `ocsp-responder` (CONTROL-API-
   DEPLOYMENT.md §3.2; NETWORK.md §3 for the connections). `soft-fail` is refused under the `hipaa` profile unless
   waived by name.

### 3.12 Taking the release that holds the restrictions register

From this release (DESIGN.md (kd), LOCKBOX.md LB1): run `deploy/reference/postgres-relayout.sql` with
`-v pipeline=<p>`, as for §3.8, before or after the upgrade. It makes the role `restrictions_reader_<p>`, for gold's
readers, with the transform stage's schema; the transform stage grants it the register's readable columns at its
next start. Until a reader is given that role nothing changes, and nothing writes the register until its intake and
operation (LB2, LB6); `sdh.crypto.keys.restrictions-kek` (KEYS.md) is needed then, not now. Going back: the
register's two tables, `sdh_restriction` and `sdh_restricted_record`, are left in the transform stage's schema, and
the release before neither reads nor minds them.

### 3.13 Taking the release that applies the lockbox to readers

From this release (DESIGN.md (ke), LOCKBOX.md LB3), every application that reads gold with
`connector-queue-reader` must say whether the lockbox applies to it, or `build()` fails: `restrictions(dataSource,
schema)` with its `purpose`, as a login given `restrictions_reader_<p>` (§3.12), or `unrestricted()`. Change each
reader before taking the library; the stages' own readers need nothing. Two things change for every reader,
restricted or not: a record its source blocked (`NOAUTH`, `NODSCLCD`, `NODSCLCDS` on the record) is held back unless a
consent opens it (`RecordRestrictedException`), and `reader.record_read` gains `outcome` and `restrictions`. Records
written before this release carry no block codes on their rows, so they read as before until reprocessed. The
transform stage keeps the three codes on the rows it writes from now on. Going back: the release before ignores the
codes in `policy`, and its readers don't apply the register.

**From the release after** (DESIGN.md (kv)), a transform stage with a register marks its table at its next start, and
a reader built `unrestricted()` is refused there. Change such readers to `restrictions(...)` first. The mark stays
when going back, and the release before doesn't mind it. The reference's Terraform also closes the gold bucket's
objects to all but the transform stage and `gold_reader_role_arns`: **list every approved reader's role before
applying it,** or its reads fail.

### 3.14 Taking the release that matches restrictions to records

From this release (DESIGN.md (kf), LOCKBOX.md LB2), a transform stage given `sdh.crypto.keys.restrictions-kek` matches
records to restrictions: it adds three columns to `sdh_restriction` at its next start (`passes`, `matched_at`,
`tested_at`), reads the register for each record it stores whose patient a restriction names, and fails the batch,
to be tried again, if the register can't be read. Without the KEK nothing changes. Readers of this release hold a
purpose a restriction lists in its stored form (`system|code`) to it; before, a restriction listing purposes applied
to no reader (DESIGN.md (kf)). Going back: the columns are left, and the release before neither reads nor minds them.

### 3.15 Taking the release that keeps restricted records from operators

From this release (DESIGN.md (kg), LOCKBOX.md LB4), run `deploy/reference/postgres-relayout.sql` with
`-v pipeline=<p>`, as for §3.8: it gives `restrictions_reader_<p>` to the split and convert logins. A transform stage
given `sdh.crypto.keys.restrictions-kek` adds `item_id` and `seq` to `sdh_restricted_record` at its next start, with
an index, and its operator views ask the register from then on. Nothing puts a restriction in the register before
LB6, so no row lacks the two columns. Then set `sdh.stage.restrictions-schema` on split and convert
(CONFIGURATION.md). Going back: the columns and the role are left, and the release before neither reads nor minds
them.

### 3.16 Taking the release that adds lockbox override grants

From this release (DESIGN.md (kh), LOCKBOX.md LB5), a transform stage given `sdh.crypto.keys.restrictions-kek` adds
`sdh_restriction_override` beside the register at its next start, and grants its plain columns to
`restrictions_reader_<p>`; nothing else changes. Map the new permissions `restriction.override` and
`restriction.review` to roles (`sdh.control.permissions`, IDENTITY.md §4.1) only once the privacy official is ready to
review grants. A reader of gold on this release audits `outcome` `overridden` for a record a grant opened; a log
consumer that knows only `read`, `partial` and `restricted` should take it. Going back: the table is left; the release
before neither reads nor minds it, and its grants then open nothing.

### 3.17 Taking the release that adds the consent feed and operation

From this release (DESIGN.md (ki), LOCKBOX.md LB6), a transform stage given `sdh.crypto.keys.restrictions-kek` adds
`sdh_consent_feed` and `sdh_consent_feed_chunk` beside the register at its next start; nothing is read until
`sdh.stage.consent-feed.location` is set. Map the new permission `consent.manage` (IDENTITY.md §4.1) to the role that
adds and withdraws restrictions by hand: until then only the feed can. A log consumer will see the new events
`restriction.received`, `consent_feed.taken`, `consent_feed.refused` and `consent_feed.absent`. Going back: the tables
are left; the release before neither reads nor minds them, and restrictions already in the register keep working.

### 3.18 Taking the release that adds the lockbox's jurisdictions and checks

From this release (DESIGN.md (kj), LOCKBOX.md LB7), `sdh.compliance.jurisdictions` also takes `hipaa` and `eu-gdpr`,
and only `ontario-phipa` and `eu-ehds` turn the access log on, as before. A transform stage given
`sdh.crypto.keys.restrictions-kek` adds `sdh_restriction_policy` beside the register at its next start and writes it
at each start. Under any jurisdiction the hipaa profile refuses a transform stage without that KEK
(`restrictions-register`). Readers built with the register check themselves against the policy as they are built:
under both `ontario-phipa` and `eu-ehds` a reader must set `notice(...)`, a reader closing Part 2 records needs
`sdh.stage.part2-counsel` set on the transform stage and the transform stage's Part 2 sources, and a reader that
can't reach the register now refuses at build rather than at its first read. Upgrade the transform stage first, then
the readers. Going back: the table is left, and the release before neither reads nor minds it.

### 3.19 Taking the release that keeps the lockbox in the store

From this release (DESIGN.md (kk), LOCKBOX.md §6.11), the transform stage adds a `journaled` column to
`sdh_restriction` and to `sdh_restriction_override` at its next start, and its restriction duty writes every version
and grant state already held to its control log in the store (`_control/`, beside its tables) once: one small object
each. A new operation, `restriction-rematch`, comes under `consent.manage`, and a log consumer will see
`restriction.rematched`. Going back: the columns and objects are left; the release before neither reads nor minds
them, but a restore taken while it runs puts back nothing of the lockbox.

### 3.20 Taking the release that counts purged documents

From this release (DESIGN.md (lb)): run `deploy/reference/postgres-relayout.sql` with `-v pipeline=<p>`, as for §3.8,
**before the upgrade**; it may run with the stages up. It adds the column `purged` to
`control_<p>.sdh_accounting_count`, which every stage reads and writes from this release on. A period's report then
gives the documents and records purged by request apart. Periods already closed keep their signed reports. Going back:
the column is left, and the release before neither reads nor minds it.

### 3.21 Taking the release that indexes the audit journal

From this release (DESIGN.md revision (lh)) each stage's audit journal has two indexes, by item and by record, so that
the access log and `audit-find` needn't read every event of a span. Nothing is to be run for them: the first pod of the
new release adds them after it starts, while the stages go on writing.

1. **Allow the disk space:** measured at about 64 MB for a million events, in the stages' database.
2. **Upgrade as §3,** at a quiet hour if the journal is large: a build reads the whole journal once. Until it is done a
   lookup works as before, slowly.
3. **Check:** one pod's log of each stage has `audit.journal_index_built` twice, and none has
   `audit.journal_index_failed`.

Going back to the release before leaves the indexes in place; it writes them without using them.

### 3.22 Taking the release that times a restriction's second pass by the batches

From this release (DESIGN.md (lj)) each record stage adds a column, `claimed_at`, to its `stage_record` at its next
start: no row is rewritten. Nothing is to be run. While pods of the release before still run, a restriction's second
pass may wait as long as it did. Going back: the column is left, and the release before neither reads nor writes it.

### 3.23 Taking the release that counts the duties' runs

From this release (DESIGN.md (lk)) every stage sends `sdh.duties.runs`. Load the alert rules again
(`deploy/reference/prometheus-rules.yaml`) once every stage runs it, for `SdhDutiesStopped`. If a stage's reconcile or
maintenance interval is set above 30 minutes, lengthen the rule's two times first. Nothing else is to be run.

### 3.24 Taking the release that checks the data boundary

From this release (DESIGN.md (ll)) a stage can be told where its data may be (`sdh.compliance.boundary`,
CONFIGURATION.md §1.1). Unset, nothing changes but one more audit event at each start, `compliance.boundary`. To turn
it on, set the boundary and the locations on every stage; one that would send data outside, or whose destination has no
known location, then doesn't start and names each setting. Try it on one stage's new pod first: the old pods go on.
A release from before this one ignores the settings.

### 3.25 Taking the release that asks where buckets and keys are

From this release (DESIGN.md (lm)) a stage with a data boundary set asks its cloud provider where its buckets, keys and
their copies are, and doesn't start if one is outside or isn't told of. **Give the rights first,** or the stage is
refused: `s3:GetReplicationConfiguration` in each stage's IAM policy, and `kms:DescribeKey` in each key's own policy
(the reference Terraform's `platform/` and `keys/`, the second applied by the key custodians). Load the alert rules
again, for `SdhDataOutsideBoundary` and `SdhDataLocationUnknown`. With no boundary set, nothing is asked and nothing
changes.

### 3.26 Taking the release that reports where data is

From this release (DESIGN.md (ln)) every stage and control API keeps where its data goes in a new table of the shared
control schema, `sdh_data_location`. **Lay the database out again first:** `deploy/reference/postgres-relayout.sql` with
`-v pipeline=<p>`, as in §3.8 step 2. It adds the table. Without it the stages run, but log
`compliance.locations_not_kept` every 5 minutes, and `GET /locations` shows one process's settings only. A report is
whole once every stage and control API runs this release. Load the alert rules again, for `SdhDataBoundariesDiffer`. A
release from before this one ignores the table.

### 3.27 Taking the release that records where control API calls come from

From this release (DESIGN.md (lo)) a debug grant keeps where its grantee said they would be, in four new columns of
`sdh_debug_grants`. **Lay the database out again first:** `deploy/reference/postgres-relayout.sql` with
`-v pipeline=<p>`, as in §3.8 step 2. Without it a control API whose login doesn't own the table doesn't start. A
release from before this one ignores the columns.

- **With a data boundary set,** a grant asked for without `granteeLocation`, or a tier 0x export without
  `recipientLocation`, is now `400`. Tell the debuggers first. A grant asked for before the upgrade keeps no location.
- **Behind an ingress,** set `sdh.control.trusted-proxies` to its addresses, or every call is audited as coming from
  the ingress (CONTROL-API-DEPLOYMENT.md §2.4). Until then nothing else changes.
- `server.forward-headers-strategy` no longer has any effect on a control API.

### 3.28 Taking the set kit that checks privacy

From this release (DESIGN.md (lr)) `wstl-set check` refuses a set whose `kit.json` doesn't say how its records are
protected. **A set already deployed keeps running, and its bundle still verifies:** nothing is asked until the set is
next checked with the new kit. Then:

- add the `privacy` part to its `kit.json`, as the guide's section 9 describes, once the customer's privacy officer has
  decided it. Each column named needs a value in some case;
- to block rows, `kit::Handling` is needed: take `lib/kit.wstl` from a new workspace, and add `KIT-9` to `rules.json`.
  This changes the set's digest, so raise its version;
- the report's steps are renumbered: validation is 8 and the pack 9.

**Check every deployed CSV set again, even if nothing else changes:** an earlier kit passed sets whose patients no
restriction can find.

### 3.29 Taking the release that checks a CSV file's header

From this release (DESIGN.md (ls)) the split stage can refuse a CSV file whose header isn't the one its set was made
for. **Under the HIPAA profile, a split stage of CSV files with a header doesn't start without it** (`csv-columns`). Before
upgrading:

1. check each CSV set with the new kit. It prints `Split setting: csv.columns=...`. If it refuses the cases
   (`case.columns_differ`), some were made from files with other columns: find out which the sender uses now;
2. compare that with the first line of a recent real file. They must be the same, or every file will be refused;
3. add it to `sdh.split.options`, beside `csv.header`.

**When a sender changes its columns later,** the header isn't kept with each row, so rows split under the old header
would be read by the new set's places. Unless the change only adds columns at the end:

1. let the pipeline finish every file it has taken, with the sender's new files refused or held back;
2. deploy the new set and the new `csv.columns` together;
3. retry the refused files;
4. **never reprocess files taken before the change with the new set.** Use the old one.

### 3.30 Taking the release that checks patients can be found

From this release (DESIGN.md (lt)) the transform stage checks that a restriction could find each record's patients.

1. **Load the alert rules again** (`prometheus-rules.yaml`): `SdhPatientsUnfindable` is new. It may fire on feeds that
   were always like this: PRIVACY-RUNBOOK.md §8.
2. **Upgrade the transform stage and its control API before giving them a set made with the new kit.** Its manifest has
   the new field `patients`, and an earlier stage refuses to load such a set. Going back to the earlier release means
   going back to the earlier set too.
3. **Existing sets run as before,** with a warning on each such record. To have a CSV set's records fail instead, add
   `"patients": "identified"` to its `wstl-set.json`, raise its version, and check, sign and deploy it as any change.
   The new kit asks for the field at the set's next check.
4. **Records already stored aren't checked.** Reprocess a sensitive sender's to have them checked.

### 3.31 Taking the release that holds back every copy of a record

Until this release (DESIGN.md (lu)), a record that reached the pipeline twice, in two files or documents, was held back
from operators in the first only, and a purge of the first opened the second to gold's readers (LOCKBOX.md §6.4). **If
the transform stage keeps the lockbox's register** (`sdh.crypto.keys.restrictions-kek`):

1. **Before upgrading, purge no item** unless you know no restricted record of it came twice.
2. Upgrade the transform stage first, then its control API. At its start it widens the key of `sdh_restricted_record`.
3. **Match every restriction again:** `POST /api/v1/restrictions/rematch {"reason": "...", "restriction": "all"}`
   (PRIVACY-RUNBOOK.md §5.7). The earlier release never wrote the second copies' rows; this writes them. Wait until
   each is `active` again.
4. If an item was purged before the upgrade, the match puts back what that purge opened. Whether a reader was given such
   a record meanwhile is in the read audit (`reader.record_read`): the privacy official decides what follows.

**Every application that reads gold with `connector-queue-reader`** takes this release's too, lockbox or not. An earlier
one can refuse a whole record as damaged (`ChunkIntegrityException`, "Row does not match the record's location") if the
record was made twice, after a crash or a restore, and its file has since been compacted. Nothing is lost: read it again
with the new one.

### 3.32 Taking the release whose alerts don't go quiet

1. **Upgrade every stage, then load the alert rules again** (`prometheus-rules.yaml`, DESIGN.md (lw)). Nine are new, and
   most of them read metrics only this release sends; loaded first, those stay quiet.
2. **Keep at least 3 days in Prometheus,** which three rules look back over. A stage stopped or removed on purpose now
   alerts for 3 days: silence it.
3. **Expect certificate warnings at once** if any has under 30 days left, an old CA still in a trust file included: take
   that CA out of the file. Set the thresholds for certificates that live 90 days or less.
4. **`sdh.duties.runs` now has `sdh.result`.** A dashboard or rule of your own that reads it without summing gets three
   series for each duty.

### 3.33 Taking the release with one trace a document

Nothing need be done: a document's trace is whole once every stage runs this release (DESIGN.md (lx)). Convert and
transform now send traces, so the trace store takes more: see OBSERVABILITY.md §6.2 for how much, and for keeping a share.
If you had set a share under a half, landing and split keep that share as before, now the same documents at each.

### 3.34 Taking the release with security alerts and delivery

No stage changes. Load `prometheus-rules.yaml` again, for the heartbeat. Before you do, route `severity="heartbeat"` to a
service that alarms when it stops: an existing route would send it as an alert that never ends. The security rules and
`alertmanager.yml` are new and optional (OBSERVABILITY.md §6.4, §6.5; DESIGN.md (ly)).

### 3.35 Taking the release whose alerts were tried on a running pipeline

Upgrade every stage, then load `prometheus-rules.yaml` and the dashboard again (DESIGN.md (lz)).

- `SdhTelemetryMissing` no longer fires for the collector's own metrics, or any other series without a pipeline.
- `sdh.audit.archive_lag` now rises when no copy has succeeded since the pod started. If the archive has never worked,
  `SdhAuditArchiveBehind` starts to fire: it is right to.
- A start refused over its compliance settings now sends its `compliance.refused` events to the collector before the pod
  exits, so `SdhStartRefused` can fire. It waits 5 seconds at most.
- The dashboard's "Failures open" counted a stage once for each of its pods. It now shows a lower, correct number.

## 4. Going back

**The release current before is always let in** (`previous`), whatever is part way: `kubectl rollout undo`, stage
by stage, the reverse of §3 (landing first, then split, convert, transform), with the landing node paused.

- **Its tables:** a release only adds to them, so the release before reads them; `UpgradeGuideTest` checks that no
  stage's code drops, renames or retypes a column or table (§6). One change did more: the fail store's primary key
  was widened on 2026-11-09 (STAGES.md §15.8.2), before any release; a release from before that can't write
  failures to a store changed by it.
- **Its messages:** a release going back to an earlier contract major version holds the later major's messages its
  stages can't read, unacknowledged, until it is upgraded again. Go back only to a release of the same major
  version, or empty the pipeline first.
- **Its data:** records made by the newer release stay, stamped with its version. Going back doesn't remove them.
  To make them again under the release before, reprocess their items.

Going back further than one release is a new change: the drain check holds it until nothing is part way.

## 5. What the audit trail shows

| Event | When |
|---|---|
| `stage.version_changed` | a release was let in, with how: `first` (the stage's first), `previous` (a rollback), `in_flight` (a rollout already begun), `drained` (nothing part way under another version), `forced` (accepted by an operator). A pod of the current release, `current`, audits nothing |
| `stage.version_blocked` | a pod of a new release is held: how many items hold it |
| `stage.version_forced` | an operator accepted a held release |
| `split.unreadable_version`, `stage.unreadable_version` | a message of a later contract major version waits for this stage's upgrade |
| `split.rejected`, `stage.message_rejected` (`EARLIER_VERSION`) | a message of an earlier contract major version was rejected; its item is recovered |
| `record.version_differs`, `split.version_held` | an item was made under two versions (§3.3) |

`version`, in any pod, lists the releases let in, newest first: the stage's record of what ran when. Keep these
events with the change ticket.

## 6. Patching

**What the vendor's releases carry** (DESIGN.md §14.4, §14.5):
- **Base images,** pinned by digest in `docker/base-images.env`; a new build of a pinned tag is taken by one pull
  request (Renovate), and a release isn't signed on a stale base.
- **Java libraries,** with security overrides in the parent POM where a library brings an older version.
- **A vulnerability scan** of the jars' and images' SBOMs before signing: it fails on any High or Critical finding
  with a fix available.

A fix reaches a pipeline only as a new release, taken as §3 sets out. There is no patch applied in place: the images
are read-only and have no shell.

**What the customer patches** (shared responsibility, HIPAA.md §10):

| Component | What a patch does to the pipeline |
|---|---|
| Kubernetes nodes and control plane | a drained node's pods stop gracefully and start elsewhere; a stage's claims are taken over (STAGES.md §10). Keep the landing node's two replicas on different nodes |
| PostgreSQL, PgBouncer | a restart is an outage: pods wait and retry, and the reconcilers find what was in flight. The harness's `outages` scenario pauses each dependency for 30 s with an item on its way, and nothing needs reprocessing after |
| The broker | the same; topics keep their messages across a rolling restart |
| The object store, KMS, Vault | the same, for a managed service's own maintenance |
| KEDA, the ingress, the CNI | while KEDA is down a stage keeps its pods; while the ingress is down the control API and pushes are unreachable, and senders retry |

A major version of PostgreSQL or the broker is a change of its own: back up first, and try it on a pipeline that
isn't production. DEPLOYMENT.md, "Transports: what has been tested", lists what the product has been run against.

**How quickly.** HIPAA leaves the schedule to the covered entity's risk analysis (§ 164.308(a)(1)(ii)(B)). The
proposed Security Rule (90 FR 898, proposed § 164.308(a)(4)(ii)(B)–(C), checked 2026-11-25) would require
patches within 15 calendar days of identifying the need for a critical risk and 30 for a high one (or of a patch
becoming available, where none is yet), and a review and test of the patch policy every 12 months; it is not
final (HIPAA.md §2, §7). Set the windows in your policy, by severity, and measure them from the release that
carries the fix. How quickly the vendor releases a fix is D11's.

## 7. Findings

- **No release notes.** Nothing yet tells a customer what a release changes: a contract major version, a table, a
  compliance check, a setting. The product needs a release-notes document with those headings, kept with each
  release (§2).
- **Going back across a table change was untested** until 2026-11-30 (DESIGN.md (gw)): the tables only gain
  columns, and `UpgradeGuideTest` holds the code to that, but nothing ran the release before against tables a
  newer release made. On the sandbox (`scripts/sandbox.sh images-before` and `going-back`; SANDBOX.md, "Going
  back"), the release of 2026-11-28 before the vendor gaps A1 to A12 ran over the current release's tables, a
  Postgres table and two columns newer than it, and processed the samples as the current one did; it was let in
  `drained`, and the current one `previous` after. Still untried: an Iceberg column added by a newer release, going
  back with items part way, and the stages' own database roles.
- **A whole-pipeline upgrade has not been timed at size.** The sandbox shows a held release let in within a
  minute; no run at the AWS PoC's size has timed a pause, empty, deploy and resume (PERFORMANCE.md §8 saw only
  a release held after an outage).
- **The control Deployments are checked for version** since 2026-11-29 (DESIGN.md (ge)): a control pod whose
  release is neither its workers' current release nor the one before answers `/readyz` with `503`, so it takes no
  calls, and audits `control.version_held`, looking again each minute. The landing node keeps no releases, so its
  control pods aren't checked. **Since 2026-12-02 (DESIGN.md (hi))** the hold is the API's too, not the Service's
  alone: a held pod reached another way (a port-forward) answers every call but `GET /version` with `503 held`,
  and takes up no approved operation (one running when it is held finishes). And a release an operator accepted
  after the current one was let in serves, so the current release's control pods can check a database restored
  to before it (HIPAA-OPERATIONS.md §7 step 4); an older acceptance counts for nothing.
- **The documents said to drain a stage before changing its version.** HIPAA-OPERATIONS.md §7.1 told operators to
  drain the stage itself before an upgrade, which at the convert and transform stages leaves its new pods held
  while it is paused (§3). Corrected there.
- **Fixed 2026-11-28** (DESIGN.md revision (fp)): a change outside the version, the landing node's intake among
  them, left no trace in the audit trail. Each start now records the settings' hashes, secrets left out, in
  `sdh_settings_seen` in the stage's schema, and audits `settings.checked`, `settings.changed` and
  `intake.changed` (§3.5). The hashes are plain SHA-256, not keyed: of what `GET /settings` already shows a
  `pipeline.view` holder, never of a secret. A type change under the same name is recorded, not refused.
- **Changing an intake's type under the same name was untested** until 2026-11-29 (DESIGN.md (gh)):
  `SftpSourceTest` serves a directory's files over SFTP and shows a file with a whole-second time keeps its ledger
  key, and one with a fraction doesn't (§3.5, step 4). The other pairs (SMB, the object stores) are read from the
  code, not tested.
- **Fixed 2026-11-29: a customer can build its own WSTL set** (DESIGN.md revisions (gn) to (gt)): the WSTL set
  kit, an image and an archive with a template, a sandboxed check (cases, determinism, coverage, offline
  validation), signing, a handover bundle and a guide (§3.4). Only CSV (`csv-row/2`) has a template so far, and no
  delivery team has yet used the kit or its guide.
- **Fixed 2026-11-28 and 2026-11-29** (DESIGN.md revisions (fr), (fz)): a WSTL set wasn't signed, an unpinned
  stage loaded any set, and nothing required the pin under the `hipaa` profile. The profile now requires the pin
  or signers (`wstl-unpinned`), and a set can carry a detached signature (§3.4). A set larger than a ConfigMap
  (1 MiB) has no way in yet (KNOWN-GAPS.md §5).
- **The vendor's commitments are unanswered** (D11, drafted as [VENDOR-COMMITMENTS.md](VENDOR-COMMITMENTS.md)):
  how soon a fix for a High or Critical vulnerability is released, how long a release is supported, and how to
  report a vulnerability. The release registry and where releases are published are not set up yet (DESIGN.md
  §14.4).

## Sources

- **Code:** `DrainGate` and `StageReleases` (the drain check), `ContractVersion` and `PayloadCodec` (the contract),
  `SchemaChanges`, `FailureStore.ddls` and `IngestTables` (the tables), `StageProperties`
  (`version-check-interval`), `LandingRuntime` (`connector.started`) and `SourceRef` (an item's source reference).
- **Documents:** DEPLOYMENT.md, "Upgrading" and "Changing a stage's version"; STAGES.md §14.2, §14.4a, §15.8.4,
  §17.10.2; CONFIGURATION.md; NETWORK.md §7; DESIGN.md
  §10.2, §14.4, §14.5; each kit's README, "Changing the version" and "Verify what you received"; SANDBOX.md, the
  drain check; PERFORMANCE.md §8; HIPAA-OPERATIONS.md §6, §7, §7.1, §8.
- **The rule:** 45 CFR § 164.308(a)(1), (a)(8), § 164.312(b), (c)(1), (e)(1), § 164.316(b)(2)(iii)
  (https://www.ecfr.gov/current/title-45/subtitle-A/subchapter-C/part-164/subpart-C); the proposed rule, 90 FR 898
  (https://www.federalregister.gov/documents/2025/01/06/2024-30983).
- **The test:** `UpgradeGuideTest` (connector-stage) checks that this document names every way a release is let in,
  the contract version written, and the drain check's setting with its default; that every stage Deployment in the
  kits' READMEs adds a pod first and takes none away; and that no stage's code drops, renames or retypes a table or
  column.
