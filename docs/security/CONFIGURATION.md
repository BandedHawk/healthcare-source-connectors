# Security configuration guide

Every setting that bears on HIPAA, its safe value, and what it does: HIPAA.md §11.2's document D6. Start from
`deploy/reference/`, which has every safe value below in place for one pipeline on AWS, and change only what this
guide says is the deployment's own. The procedures that use these settings are HIPAA-OPERATIONS.md §2; where PHI
is and what protects it is [DATA-FLOWS.md](DATA-FLOWS.md).

**The rule of thumb:** run the `hipaa` compliance profile with nothing waived. It refuses to start a stage whose
settings would break most of what follows (§1), so a stage that starts under it is already safe on those points.
The rest of this guide is what the profile can't see: the values within a safe setting, and what lies outside the
stages.

## 1. The compliance profile

`sdh.compliance.profile` is `hipaa` unless set otherwise (DESIGN.md §7.6). At startup each stage checks its own
settings, and refuses to start with a message naming the check and the setting, never its value. Each check can be
waived on its own with `sdh.compliance.waive.<id>: <reason>`; every waiver is logged and audited at every start,
and the control API's `compliance` view lists it (HIPAA-OPERATIONS.md §2.1). **Waive nothing for real PHI**
unless the security official has written down why, and what stands in for the check.

| Check (`<id>`) | Refuses | Safe setting | § 164 |
|---|---|---|---|
| `transport-plaintext` | a plaintext endpoint: `http://`, `ws://`, `amqp://`, Artemis without TLS, an Azure connection string over HTTP or to an emulator | `https://` and the TLS form of each URI | .312(e) |
| `transport-database` | a Postgres connection that doesn't verify the server | `sslmode=verify-full` (or `verify-ca`) with `sslrootcert` | .312(d), (e) |
| `transport-broker` | a broker without TLS or authentication: Kafka without `SSL` or `SASL_SSL`, RabbitMQ without `spring.rabbitmq.ssl`, SQS at a plaintext endpoint, Pub/Sub without authentication | Kafka `securityProtocol=SASL_SSL` with SCRAM (or `SSL` with a client certificate) | .312(d), (e) |
| `transport-unchecked` | a connection the profile can't judge: a Camel component or JDBC driver it doesn't know | use a component it knows; waive only with the transport's security shown another way | .312(e) |
| `keys-local` | keys in a local keystore or PEM file | `sdh.crypto.wrap-provider` and `sign-provider`: `aws-kms`, `gcp-kms`, `azure-keyvault` or `vault-transit` | .312(a)(2)(iv) |
| `audit-export` | no audit export | `sdh.telemetry.otlp.endpoint` set to the operator's collector | .312(b) |
| `audit-journal` | the durable audit journal off | `sdh.telemetry.journal.enabled: true` (the default) | .312(b), .414(b) |
| `audit-archive` | no archive of the audit journal outside the database | `sdh.telemetry.journal.archive.location` set, in a store that locks what is written (DEPLOYMENT.md, "The audit archive") | .312(b), .312(c)(1), .316(b)(2) |
| `audit-archive-lock` | the archive's store doesn't lock what is written, or can't say | S3: Object Lock with a default retention, and `s3:GetBucketObjectLockConfiguration` for the stage's role; GCS: a locked retention policy and `storage.buckets.get`; Azure: waive it, naming the container's locked immutability policy | .312(c)(1), .316(b)(2) |
| `storage-no-auth` | object storage without authentication | the platform's workload identity, or keys from a secret | .312(d) |
| `store-versioning` | a table whose bucket doesn't keep versions, or whose versioning can't be read | versioning on, and `s3:GetBucketVersioning` (or the store's equivalent) for the stage's role (DEPLOYMENT.md, "Object store versions") | .308(a)(7)(ii)(A) |
| `jvm-dumps` | a JVM that may write memory to disk or let a tool read it | the image's options: `-XX:-HeapDumpOnOutOfMemoryError`, `-XX:-CreateCoredumpOnCrash`, `-XX:ErrorFile=/dev/null`, `-XX:+DisableAttachMechanism` | .310(d), .312(a)(1) |
| `memory-swap` | memory, and so PHI, that may be swapped to a disk: the host has swap other than zram and the container's cgroup doesn't hold it to none, or either can't be read. Found from the host (`/proc/swaps`, `/sys/fs/cgroup/memory.swap.max`), not from a setting | no swap on the node (the kubelet's `failSwapOn`), or `memory.swap.max` 0; encrypted swap, with a key made at each boot, is a reason to waive it ([HARDENING.md](HARDENING.md) §3) | .310(d)(1), .312(a)(2)(iv) |
| `control-tls` | a control API without TLS | `sdh.control.tls.enabled: true` (the default) with a certificate and key | .312(e) |
| `control-token-lifetime` | a control API that accepts tokens issued for longer than 90 minutes | `sdh.control.auth.jwt.max-lifetime` at most `90m`: `1h` is the default, `90m` Entra ID's longest default token ([IDENTITY-PROVIDER.md](IDENTITY-PROVIDER.md) §4.1) | .312(a)(2)(iii), (d) |
| `control-mfa` | a control API taking tokens that doesn't check they come from a multi-factor sign-in | `sdh.control.auth.jwt.mfa.acr` or `.amr`, as the provider shows MFA ([IDENTITY-PROVIDER.md](IDENTITY-PROVIDER.md) §4); not needed with client certificates (`mtls`) | .312(d) |
| `control-revocation` | a control API taking client certificates without a revocation check, so a revoked one is let in until it expires | `sdh.control.auth.mtls.crl`, the CAs' CRLs, kept current, or `crl-urls` or `crl-fetch: true` to fetch them, or `sdh.control.auth.mtls.ocsp: true`, or any of them together ([CONTROL-API-DEPLOYMENT.md](CONTROL-API-DEPLOYMENT.md) §3.2) | .308(a)(3)(ii)(C), .312(d) |
| `push-revocation` | an HTTP push intake taking producer certificates without a revocation check, so a revoked producer lands PHI until its certificate expires | `sdh.landing.http.mtls.crl`, the CAs' CRLs, kept current, or `crl-urls` or `crl-fetch: true` to fetch them, or `sdh.landing.http.mtls.ocsp: true`, or any of them together (the landing node's README, "Revoked producer certificates") | .312(d), .312(e)(1) |
| `revocation-soft-fail` | a control API or push intake that lets in a client certificate whose revocation status can't be had, while the CA's lists and responder can't be reached, so a revoked one may get in (audited) | leave `sdh.control.auth.mtls.soft-fail` and `sdh.landing.http.mtls.soft-fail` unset; or waive by name with the reason the buyer accepts it (`sdh.compliance.waive.revocation-soft-fail`; DESIGN.md (jm)) | .312(d) |
| `retention` | a stage with no longest retention (`sdh.maintenance.retention-bounds.maximum` unset), or with maintenance, which applies retention, off: its rows would be kept for ever | `retention-bounds.maximum` from the records policy, and the stage's own retention within it (§8); with a maximum, a stage without a retention of its own doesn't start | .310(d)(2)(i), .504(e)(2)(ii)(J) |
| `wstl-unpinned` | a transform stage whose WSTL set is neither pinned nor signed: another set would start without notice | `sdh.transform.wstl-digest`, the set's digest as `set-digest` prints it, or `sdh.transform.wstl-signers`, the keys whose signature it must carry, or both ([UPGRADES.md](UPGRADES.md) §3.4) | .312(c)(1) |
| `provenance-off` | a transform stage with `sdh.transform.provenance.enabled: false`: its FHIR outputs wouldn't say which organization transformed them, with which set, from which item, or which output a revised one replaces | leave it on (the default) and set `sdh.transform.provenance.organization.name` and `.identifier`, which the stage needs while it is on ([TRANSFORM-PROVENANCE.md](../TRANSFORM-PROVENANCE.md) §2.3) | .312(b), .312(c)(1) |
| `access-log-register` | with `sdh.compliance.jurisdictions` set, a split or transform stage with no `sdh.crypto.keys.access-subjects-kek`: its log couldn't name the patient. Waiving it doesn't help: the stage can't write the register without its key | the register's own KEK (§4) |
| `access-log-accountable` | with a jurisdiction set, a transform stage with no `sdh.stage.access-log.accountable`: a stage's own handling would name no one answering for it | an organisation and role (§5) |
| `access-log-journals` | with a jurisdiction set, a transform stage naming no other stage's journal in `sdh.stage.access-log.journals`: its log would show only its own events | each other stage's registry schema (§5) |
| `access-log-subject-columns` | with a jurisdiction set, a CSV split stage with no `sdh.stage.subject-columns`: every row would be unresolved | the columns naming the patient; or waive it, with the reason, when the rows hold no patient |
| `csv-columns` | a CSV split stage whose files have a header row (`csv.header`), with no `csv.columns`: if the sender moves a column, a label or a patient's identifier is read from the wrong one with no error. Not asked for files with no header, which can't be checked | `sdh.split.options."[csv.columns]"`, the column names in order, as the WSTL set kit's `check` and `verify` print them; or waive it, with the reason ([CSV-PRIVACY.md](../CSV-PRIVACY.md) §7) | .312(c)(1) |
| `access-log-retention` | with a jurisdiction set and `sdh.access-log.retention` given, a register kept for less time than the audit archive's lock, or a store that won't say for how long it locks. Checked as the archive is opened | leave the retention unset (kept until removed), or at least the archive's lock period (§8) |
| `restrictions-register` | with `sdh.compliance.jurisdictions` set (any of `ontario-phipa`, `eu-ehds`, `hipaa`, `eu-gdpr`), a transform stage with no `sdh.crypto.keys.restrictions-kek`: a person's restriction couldn't be taken or kept (LOCKBOX.md §6.8). Waive it only where the custodian enforces restrictions elsewhere, with the reason | the register's own KEK (§4) |
| `labels-codes` | **under every profile, and never waived:** a malformed `sdh.labels` setting on split, convert or transform: a code outside the pinned HL7 Terminology lists (`hl7.terminology.r4#5.0.0`, DS4P-TAGGING.md T6), a setting name it doesn't know, or a facility told neither by `organization` nor by `prefix`, or both, or two `prefix` facilities of one intake one of which starts the other (an item would match both); and on transform, labels configured while the stage can't name its own intake (neither `sdh.landing.intake` nor `sdh.telemetry.pipeline`). Separately, the transform stage doesn't start when its intake has facilities told by `organization` and its WSTL set's manifest names no `facility` rule (DS4P-TAGGING.md §5.2). A facility told by `prefix` is matched by split against the path or key of a file or object the item landed from, and carried on every record by a digest, so split, convert and transform label its records alike; it needs no set rule. A pushed item, a message batch or a table's data file is never matched (`labels.prefix_not_applied`): a push's name is its producer's to choose. A prefix tells a facility only as well as the store keeps other writers out of its folder. The message names the setting, never the code | codes from the lists only: confidentiality `U` to `V`; sensitivity from v3 ActCode's information-sensitivity policies; policy from its privacy laws (`42CFRPart2`); handling from its obligation and refrain policies (`NORDSCLCD`) |
| `labels-part2` | a transform stage with an intake or facility `declared: part2` lacking `42CFRPart2` in `policy`, `NORDSCLCD` or `NORDSCLCDS` in `handling`, or `confidentiality` of at least `R`. A facility's labels count with its intake's | all three ([DS4P-TAGGING.md](../DS4P-TAGGING.md) §5.1) | .308(a)(1) |
| `labels-specialty` | a transform stage with an intake or facility `declared: specialty` lacking a `sensitivity` code or `confidentiality` of at least `R` | both |
| `labels-reason` | a transform stage with an intake or facility given labels but no `reason` | who decided the labels, and why, in one line; audited, never put on a record |
| `labels-lowering` | at the start of split, convert or transform, an intake's or facility's labels lowered or removed when it was declared `part2` at the last start: its records would be stored less restricted than before ([DS4P-TAGGING.md](../DS4P-TAGGING.md) T5). Found against the labels the stage last started with (`sdh_labels_seen`) | raise them again; a correction of a mistaken declaration is made by waiving it with the reason, then removing the waiver once the stage has started |
| `data-boundary` | **under every profile where `sdh.compliance.boundary` is set, and never waived:** a destination in the settings that is outside it and that no crossing names (§1.1) | move it inside, or name the crossing with what allows it | .308(a)(1) |
| `data-location` | **under every profile where `sdh.compliance.boundary` is set:** a destination whose location the settings don't tell and `sdh.compliance.locations` doesn't declare, or declares otherwise than the settings tell (§1.1) | declare it | .308(a)(1) |
| `cli-four-eyes` | never refuses a start: under the profile the CLI refuses erasure, plaintext break-glass, re-keying and audit prune, which need two people, unless this is waived; and, waived or not, it runs anything but what views a stage's state only with `--break-glass <reason>` ([IDENTITY.md](IDENTITY.md) §3.2) | don't waive it: use the control API, which takes a second person's approval | .308(a)(3), (a)(4) |

**The security label checks** (`labels-*`, DS4P-TAGGING.md §5.6): `labels-codes` and `labels-lowering` at every
stage that reads `sdh.labels` (split, convert, transform), `labels-part2`, `labels-specialty` and `labels-reason`
at transform, where the floor is applied. Give the three stages the same `sdh.labels`. A stage applies the labels
of its own intake, the one `sdh.landing.intake` names, else `sdh.telemetry.pipeline` (the reference deployment
makes the two the same), so name the intake in `sdh.labels.intakes` exactly as the pipeline is named.

**Setting security labels** (DS4P-TAGGING.md §5.1; INTAKE-ONBOARDING.md §1 step 6 for when). A Part 2 program's
intake, and a facility within a regional feed told by the folder its files land from:

```yaml
sdh:
  labels:
    intakes:
      clinic-sud:                     # the intake, exactly as the pipeline is named
        declared: part2               # part2 | specialty | none
        confidentiality: R
        policy: [42CFRPart2]
        handling: [NORDSCLCD]
        reason: "Programme X is a Part 2 program (privacy officer, 2027-01-04)"
      regional-feed:
        declared: none
        facilities:
          - prefix: "inbound/hiv-clinic/"     # files or objects only; or organization: { system, value }
            declared: specialty
            confidentiality: R
            sensitivity: [HIV]
            reason: "The HIV clinic's extracts (privacy officer, 2027-01-04)"
```

- Put the same block in the split, convert and transform stages' settings (one ConfigMap shared by the three, or
  the same file in each). A stage given another reports `labels.mismatch` once per difference it sees, and its
  rows and gold are labelled by its own.
- After a change, start split and convert before transform, and check `labels.configured` at each start: the same
  `labels_digest` at all three. A change is `labels.changed` (raised or added at info, lowered or removed at
  warning); a `part2` declaration lowered or removed is refused at start (`labels-lowering`) until waived with the
  reason, and the waiver taken out once the stages have started.
- A facility told by organization needs a WSTL set whose manifest says where the organization is (`facility`:
  the US Core set names the custodian); without one, the transform stage doesn't start. A facility told by prefix
  needs no set rule, matches only files and objects landed from under the folder (never a push:
  `labels.prefix_not_applied`), and is only as sound as the source's control of who writes there. The landing
  source must reach the folder: `sdh.landing.source.recursive: true` and `include: "**/*"` (the default include,
  `"*"`, skips subfolders' files).
- Labels are never removed from records already in gold by a change: they apply to what is transformed after it.
  A record transformed again (a reprocess) is labelled by the setting then.

**The jurisdictions** (`sdh.compliance.jurisdictions`): `ontario-phipa`, `eu-ehds`, `hipaa`, `eu-gdpr`, any
together. Each says which bases the lockbox's register takes (LOCKBOX.md §6.8): `ontario-phipa` its lockbox;
`hipaa` agreed restrictions (§ 164.522, paid in full included) and Part 2 restrictions and consents; `eu-gdpr` Art. 18
and 21; `eu-ehds` Art. 8 and 10; and every one the consent directive that opens a record its source blocked. A
Consent on another basis is refused (`basis-jurisdiction`). None named, the register takes every basis. Set them on
the transform stage, which records them for its readers (`sdh_restriction_policy`).

**The access log's checks** (`access-log-*`, ACCESS-LOG.md §8) apply only where `sdh.compliance.jurisdictions`
names `ontario-phipa` or `eu-ehds`, and only at the stages that keep a subject register: split (with
`sdh.split.format`) and transform (with a WSTL set). Set the jurisdictions on those two stages; landing and convert
keep no register and are asked nothing, and a convert stage given the setting would ask for the register's key it
never uses. Under `none`, as with every check, nothing is checked.

`ReferenceConfigurationTest` (connector-runtime) runs each file in `deploy/reference/` through the profile with
its image's JVM options and expects nothing refused or waived; `ConfigurationGuideTest` checks that this table
names every check.

### 1.1 The data boundary

Where the pipeline's data may be held and handled. How to decide it, set it and keep it, step by step:
[DATA-BOUNDARY-GUIDE.md](DATA-BOUNDARY-GUIDE.md). Unset, nothing is refused:
the start audits `compliance.boundary` `unset`, and `GET /compliance` says none is set. Set, each stage checks at
startup every destination its settings name, then asks the cloud provider where its buckets, its keys and their copies
really are. Give every stage of a pipeline the same settings: stages whose boundaries differ are found, and alerted, but
not stopped.

```yaml
sdh:
  compliance:
    boundary: [CA]                       # cloud regions, or countries (ISO 3166-1, two letters)
    locations:                           # what the settings can't tell: destination=location
      - cluster=ca-central-1             # where the stage runs, and its cluster's *.svc services
      - "*.db.example.ca=ca-central-1"   # every host under a suffix
      - s3://bucket=ca-central-1         # a bucket with no region beside it
    crossings:                           # what may be outside, each with what allows it
      - { destination: otlp.vendor.example, location: US, data: pseudonymous, basis: PIA-2027-014 }
```

- **A boundary of a country** allows every cloud region in it. **One of a region** allows that region only: a
  destination declared as the country alone is then refused, so declare its region.
- **Where a destination is** comes from the settings where they tell it: the region beside a bucket or the KMS, the
  region in an AWS, Google Cloud or Azure host name, an ARN or a Google Cloud key's name. That wins over a declaration,
  and a declaration that differs is refused. Everything else is declared, `cluster` always. Hosts are written without
  their port, in any case.
- **What the provider says stands in place of the settings.** It is asked with the stage's own identity, before the stage
  opens anything:

  | Asked about | What it tells | The right it needs |
  |---|---|---|
  | An S3 bucket | its region, and each bucket its replication rules copy it to, with that one's region; a rule that is off counts, since its earlier copies may remain | `s3:ListBucket`, `s3:GetReplicationConfiguration` |
  | An S3 access point | each bucket it leads to, active or passive, asked as above | as for `store-versioning` (HIPAA-OPERATIONS.md §7.3) |
  | An AWS KMS key | its region, and those of a multi-Region key's primary and replicas | `kms:DescribeKey`, in the key's own policy (KEYS.md §4) |
  | A Google Cloud Storage bucket | its location, both regions of a dual-region | `storage.buckets.get` |

- **A copy is a destination too:** a replica bucket by its own name (`s3://<replica>`), a key's replica by the key's
  reference as the settings give it (`alias/<name>`). One outside the boundary needs a crossing.
- **What the provider won't tell of is refused** (`data-location`), naming the setting: grant the right, or declare the
  destination in `locations` (a key by its reference, or every key by `aws-kms`). Declared, the stage starts and audits
  `compliance.location_unanswered`. A provider that can't be reached at a start is the same: the stage doesn't start,
  and Kubernetes tries again. Behind an S3 endpoint whose policy lets through the pipeline's buckets only, as the
  reference one's does, S3 may not tell a replica's region: declare the replica.
- **Asked again each day while the stage runs** (`sdh.compliance.location-interval`, `24h`; at the latest after an hour
  when it didn't answer). A change is audited as `compliance.location_changed` and never stops the stage; what is outside
  raises `SdhDataOutsideBoundary`. **The next start of that stage is refused,** a pod added by scaling included.
- **An S3-compatible store or a KMS at another address isn't asked:** it is where its host is, which you declare. AWS
  behind a private endpoint is asked there.
- **A crossing** names one destination, or `*.<suffix>`, with its `location`, its `data` (`phi`, `pseudonymous` or
  `none`) and its `basis`, one line: your assessment's or contract's reference. It covers the destination only in that
  location. Each one used is audited at every start as `compliance.crossing`. Telemetry that carries item IDs is
  `pseudonymous`.
- **A region newer than the release** is added to `locations` as `<region>=<country>`.
- **What it can't see:** a mounted directory intake's share, the database's backups, an Azure account's second copy (a
  geo-redundant one's), a Vault's replicas, where a replica bucket is copied to in its turn, a KMS key's external key
  store, gold's readers, where operators connect from, and where a service forwards what it is sent (a collector's own
  back end). An in-cluster name that leads outside (`ExternalName`) counts as in the cluster unless declared by its
  own name. The identity provider is checked, the certificate authority's revocation lists aren't: neither is sent
  anything about a patient.
- **The location report:** `GET /locations` at any stage's control API, or `locations` on its CLI (`pipeline.view`; also
  in the support bundle), lists every stage's and control API's destinations: the region or country, who said so
  (`known`: `found` by asking the provider, `settings`, `declared`, `unknown`), its `standing` to the boundary
  (`inside`, `crossing` with its basis, `outside`, `unknown`, `no-boundary`), and what goes there (`data`). `data` is the
  crossing's, else the product's own reading: a collector `pseudonymous`, an identity provider or KMS `none`, any other
  `phi`. `copiesTold` is false where the provider didn't say whether there are copies. It is what a privacy impact or
  transfer assessment starts from, with `notSeen`, the list of what the product can't see.
- **How it is kept:** each stage and control API writes its own part in the pipeline's shared control schema
  (`sdh.control.shared-schema`) at its start and every 5 minutes, and marks one not seen for an hour as not running. A
  connector taken out of use stays listed so. `missing` names a stage of the four (`landing`, `split`, `convert`,
  `transform`) with none running. Without the schema, the report shows only what the answering process's settings tell,
  and says so.
- **Stages that differ:** a pipeline whose running stages have different boundaries, or only some have one, audits
  `compliance.boundaries_differ` and, after an hour, raises `SdhDataBoundariesDiffer`. Setting a boundary at one stage
  after another does so for a while; nothing is stopped.
- **From the environment:** `SDH_COMPLIANCE_BOUNDARY` and `SDH_COMPLIANCE_LOCATIONS` take commas between values, and
  a crossing is `SDH_COMPLIANCE_CROSSINGS_0_DESTINATION`, `_LOCATION`, `_DATA` and `_BASIS`.

## 2. Transport

| Setting | Safe value | What it does |
|---|---|---|
| Kafka URIs (`sdh.stage.input.uri`, `output`, `dlq`, `reprocess`, `sdh.queue.uri`, `sdh.results.queue.uri`) | `securityProtocol=SASL_SSL&saslMechanism=SCRAM-SHA-512&saslJaasConfig=RAW({{env:SDH_KAFKA_JAAS}})&sslTruststoreType=PEM&sslTruststoreLocation=/run/secrets/kafka-ca.crt` | TLS to the broker, verified against its CA; a login per stage, from the environment, never in the file (§3). The broker grants each login only its rights (`deploy/reference/kafka-acls.sh`, DEPLOYMENT.md "Broker rights") |
| JDBC URLs (`sdh.storage.catalog.uri`, `sdh.lease.jdbc.url`, the registries') | `?sslmode=verify-full&sslrootcert=/run/secrets/postgres-ca.crt`, in the pipeline's own database | TLS to Postgres (or PgBouncer), with the server's name checked |
| Object store | `https://` (or the SDK's default), with the bucket policy refusing plaintext requests | TLS to the store; the policy refuses a client that asks without it (AWS-POC.md §4) |
| Iceberg `io-impl` and client | `S3FileIO`, `GCSFileIO` or `ADLSFileIO` with the platform's identity | how the stage reads and writes table files |
| HTTP intakes | `sdh.landing.http.mtls.trusted-cas` and `mtls.subjects` (an allow-list of client certificates), or `oauth2.issuer-uri`, `audience` and `scope`; TLS passed through the ingress to the pod for mTLS | who may push items (DESIGN.md §5.3.1) |
| SFTP and SMB intakes | SFTP: the server's host key in the intake's `known-hosts` file (required; an unknown or changed key is refused); SMB 3 with encryption required | the transport from a share |
| `sdh.telemetry.otlp.endpoint` | the collector beside the stage; TLS from the collector on | telemetry and the audit export carry no PHI, so the profile allows plain HTTP inside the cluster (HIPAA-OPERATIONS.md §2.7) |

## 3. Secrets

- **Never in a settings file or a URI.** Passwords, Kafka logins and tokens come from the stage's Kubernetes
  Secret, as environment variables or mounted files: `SDH_LEASE_JDBC_PASSWORD`, `SDH_KAFKA_JAAS`,
  `SDH_CRYPTO_KEYS_INBOX_PASSPHRASE`, a Vault token file.
- **A written secret is refused.** A URI option holding a password, key, secret, token, JAAS login or connection
  string must be a `{{...}}` placeholder or a `#bean` reference, on every input and output URI; a written value
  stops the stage at startup, naming the setting and option, never the value (DESIGN.md revision (fd)).
- **Files:** a local keystore or private PEM readable by others, or writable by group, stops the stage; private
  PEMs must be encrypted PKCS#8 (DESIGN.md §7.4).
- **The settings view and support bundle** remove every secret by name and by form (HIPAA-OPERATIONS.md §9).

## 4. Keys

What each key is and who holds it is [KEYS.md](KEYS.md) (D3). The settings:

| Setting | Safe value | What it does |
|---|---|---|
| `sdh.crypto.wrap-provider`, `sign-provider` | a KMS (§1, `keys-local`) | where KEKs wrap data keys and signing keys sign; the KEKs never leave the KMS |
| `sdh.crypto.keys.landed-items-kek`, `records-kek`, and the transform stage's `sdh.stage.sink.kek` | a KEK of its own for each layer and pipeline (`alias/sdh-<p>-landed-items`, `-records`, `-fhir`) | which KEK protects each table, so each reader is given only its own (DATA-FLOWS.md §4) |
| `sdh.crypto.keys.access-subjects-kek` | a KEK of its own for the pipeline (`alias/sdh-<p>-access-subjects`), on split and transform | seals the access log's subject register (ACCESS-LOG.md §5); needed, and probed at start, once `sdh.compliance.jurisdictions` is set |
| `sdh.crypto.keys.restrictions-kek` | a KEK of its own for the pipeline (`alias/sdh-<p>-restrictions`), on the transform stage and its control API only | seals each Consent in the restrictions register (LOCKBOX.md §6.1); probed at start where set. **Set on the transform stage, it turns the lockbox's matching on** (LB2, LOCKBOX.md §6.3): the stage makes or lets in the register at each start, matches each record it stores to the restrictions in force for its patients, and runs two passes over stored records for each new restriction, the second one `sdh.maintenance.interval` after the first, then tests and activates it. Restrictions reach the register through its intake and operation (LB6). The transform stage's operator views ask its register too, once it is set (LB4, LOCKBOX.md §6.4) |
| `sdh.stage.restrictions-schema` | the transform stage's registry schema (`transform_<p>`), on the split and convert stages and their control APIs; unset by default | the register their operator views ask before showing a record (LB4, LOCKBOX.md §6.4): `export`, `shape`, `coverage`, `lineage`, `replay`, `find-items`, `restore` refuse, or leave out, a record a person's restriction holds back, at every form it takes. Read through `restrictions_reader_<p>`, which `postgres-layout.sql` gives the split and convert logins. **Set it once the transform stage has `restrictions-kek` and has started:** set before the register's tables exist, or with the register out of reach, every such view is refused (L8). Unset, these stages' views hold nothing back |
| `sdh.stage.consent-feed.location`, `.properties` | unset (no feed), on the transform stage; a bucket prefix of the custodian's own, such as `s3://consents/feed/`, its store's file IO settings as a catalog's (`client.region`, `s3.endpoint`, `io-impl`) | the custodian's signed feed of Consents into the lockbox's register (LOCKBOX.md §6.2, LB6): each `<name>.json`, a FHIR Bundle of Consents, with its detached signature `<name>.json.sig` beside it. Read in the restriction duty, every `sdh.maintenance.interval`. Needs `restrictions-kek`, else the stage doesn't start. The stage's role reads and lists the prefix; with `delete` it also deletes there. Object stores only: no push or SFTP feed yet |
| `sdh.stage.consent-feed.signers` | a PEM file of the public keys (ECDSA P-256, RSA or Ed25519) that may sign the feed, from a secret; more than one while a key is replaced | a file signed by none of them is refused and left where it is. Required with a location: an unsigned feed is never taken (PRIVACY-OPTIONS.md §8) |
| `sdh.stage.consent-feed.name`, `.settle`, `.delete` | the consent system's name (`consent-feed` by default); `5m`; `false` | `name`: what the register records the feed's restrictions as received by. `settle`: how long a file waits for its signature before it is refused as unsigned (a signature that comes later is still tried). `delete`: whether a file taken and its signature are deleted from the prefix; the stage keeps its own sealed copy either way |
| `sdh.stage.part2-counsel` | unset; once counsel has answered LOCKBOX.md §8 Q6, where the answer is kept, such as a ticket or a document's reference, on the transform stage | readers may close Part 2 records (`part2(true)`, LOCKBOX.md L9) only once it is set: the transform stage records it for them, and a reader closing Part 2 records refuses to build until it is (`restrictions-part2`). Never a value from a record |
| `sdh.stage.consent-override-max` | `8h` (the default), on the transform stage and its control API; at most `7d`, the window the IPC accepted in Decision 144 | how long a lockbox override grant on consent may last (LOCKBOX.md §6.6); 15 minutes to 7 days, else the stage doesn't start |
| `sdh.crypto.keys.signing` (`kid`, `key-ref`) | a KMS signing key of the stage's own | signs the stage's messages (ES256) |
| `sdh.crypto.keys.signing.retired` (`kid`, `pem`, `sha256` each) | the public halves of the signing keys the current one replaced, pinned | `audit-verify` checks older chains' seals with them, by `kid` ([KEYS.md](KEYS.md) §5) |
| `sdh.crypto.keys.recipient` (`kid`, `pem`, `sha256`) | the next stage's public key, its SHA-256 pinned | whom the stage seals its messages to; a key whose fingerprint doesn't match stops the stage |
| `sdh.crypto.keys.inbox` (`kid`, `pem`, `public-pem`, `sha256`, `passphrase`) | the stage's own key pair, the private half encrypted, its passphrase from the secret | opens the messages sent to the stage |
| `sdh.crypto.keys.overlap` (`until`; `inbox`: `kid`, `pem`, `passphrase`; `landing-signer`: `kid`, `pem`) | unset, except during a key replacement: the old keys, an `until` no later than the broker's retention after the switch, the old passphrase from the secret (`SDH_CRYPTO_KEYS_OVERLAP_INBOX_PASSPHRASE`) | the old inbox key and the stage before's old signing key still open messages until `until`; each read with them is audited ([KEYS.md](KEYS.md) §5) |
| `sdh.results.recipient` (`kid`, `pem`, `sha256`) | the producer's public key, pinned | seals results to the producer alone |
| `sdh.crypto.jose.provider` | `jdk`, or `accp` on AWS (`conscrypt` on Google Cloud and Azure) for speed | who does the elliptic-curve work; none is FIPS 140 validated (§9) |
| `sdh.crypto.jose.agreement-messages`, `agreement-lifetime` | `10000` and `60s` (the defaults); `1` for a key agreement a message | how many messages share one ephemeral key: fewer limits what one leaked ephemeral key opens, at a cost in speed (PERFORMANCE.md §13) |

## 5. Audit

| Setting | Safe value | What it does |
|---|---|---|
| `sdh.telemetry.otlp.endpoint` | the operator's collector | the audit export, for the SIEM (HIPAA-OPERATIONS.md §2.7, §3.1) |
| `sdh.telemetry.pipeline` | the pipeline's name, as in its namespace `sdh-<pipeline>` | sent as `service.namespace`, so the SIEM and dashboards can tell pipelines apart (OBSERVABILITY.md §2.2); a name that makes no valid namespace stops the stage |
| `sdh.telemetry.journal.enabled` | `true` | the durable journal in the stage's schema, hash-chained and sealed (HIPAA.md §8.1 item 1) |
| `sdh.telemetry.journal.seal-interval` | `60s` (the default) | how often the chain's head is signed; a shorter interval narrows what an undetected change could cover |
| `sdh.telemetry.journal.linger` | `0s` (the default) to `100ms` | how long events wait to be written together; never dropped either way |
| `sdh.stage.access-log.journals` (transform stage) | each other stage's registry schema, as `transform-application.yml` has them: `landing`, `split`, `convert` | the journals the pipeline's access log reads (ACCESS-LOG.md §6.1); a stage left out is left out of every patient's log. The transform stage's role reads them through `access_log_<p>` (IDENTITY.md §2.3) |
| `sdh.stage.access-log.accountable` (transform stage) | an organisation and role, such as `Clinic A, privacy officer`, never a person's name | named on every row of the access log as accountable for the stages' own handling (ACCESS-LOG.md §5.4) |
| A gold reader's `auditAs` and `purpose` | the application's service account and an HL7 purpose of use | names each read of gold in the audit (HIPAA-OPERATIONS.md §2.5) |

## 6. The control API

| Setting | Safe value | What it does |
|---|---|---|
| `sdh.control.mode` | `true` on the control Deployment only | serves the API; the workers don't |
| `sdh.control.tls.enabled`, `certificate`, `key` | on, with a certificate from the operator's CA | TLS for tokens and results (§1, `control-tls`) |
| `sdh.control.auth.jwt.issuer-uri`, `jwk-set-uri`, `audience` | the operator's identity provider, an audience of the API's own | whose tokens are trusted ([IDENTITY.md](IDENTITY.md) §3.1; D13) |
| `sdh.control.auth.jwt.max-lifetime` | `1h` or less; `90m` at most, for Entra ID | the longest-lived token accepted (§1) |
| `sdh.control.auth.jwt.mfa.acr`, `mfa.amr` | the `acr` values or `amr` methods only the provider's multi-factor sign-in gives | a token without one is refused (§1, `control-mfa`) |
| `sdh.control.auth.mtls.crl` | the client CAs' certificate revocation lists, current, one for each CA in the chain | a revoked client certificate is refused in the handshake (§1, `control-revocation`) |
| `sdh.control.auth.mtls.ocsp` | `true` where the CA runs an OCSP responder | a client certificate the responder says is revoked, or whose status can't be had, is refused (§1, `control-revocation`) |
| `sdh.landing.http.mtls.crl`, `sdh.landing.http.mtls.ocsp` | the producers' CAs' revocation lists, or `ocsp: true`, with `mtls` | a revoked producer certificate is refused in the handshake (§1, `push-revocation`) |
| `sdh.control.auth.mtls.crl-urls`, `crl-fetch`; `sdh.landing.http.mtls.crl-urls`, `crl-fetch` | the CAs' lists' addresses, or `crl-fetch: true` to fetch each certificate's distribution point, where the lists aren't mounted | lists fetched on a schedule and used while current (DESIGN.md (jm); CONTROL-API-DEPLOYMENT.md §3.2) |
| `sdh.control.auth.mtls.soft-fail`, `sdh.landing.http.mtls.soft-fail` | unset | a certificate whose status can't be had is refused (§1, `revocation-soft-fail`) |
| `sdh.control.permissions` | each permission mapped to the operator's roles, least privilege; `data.shape`, `phi.export`, `phi.break-glass`, `keys.admin`, `data.admin` and `audit.admin` to few | who may do what (CONTROL-API-DESIGN.md §3) |
| `sdh.maintenance.retention-bounds.minimum`, `maximum` | what law and contract allow | the range an operator may set retention to through the API, so a mistake can't remove what must be kept |

The API's network policy and Service come from each stage's README ("Control API"): reachable from the operators'
network only, never from the internet (D1).

## 7. Intakes and producers

| Setting | Safe value | What it does |
|---|---|---|
| `sdh.landing.source.access`, `after` | `read-write` with `after: delete` (or `move`) where the producer allows it; `read-only` otherwise | whether a landed item stays on the source, outside the pipeline's protection (DATA-FLOWS.md §2) |
| `sdh.landing.http.max-item-bytes` | the largest item the producer sends | refuses a push larger than that; unset, a push may be any size |
| `sdh.landing.http.pushes-per-minute`, `max-connections`, `accept-count` | the producers' peak with room to spare; defaults 600, 100, 20 | a sender past its rate gets `429`; connections past the caps wait, then are refused (NETWORK.md §9) |
| `sdh.landing.http.mtls.subjects` or `oauth2.subject` | exactly one sender when results are on | a producer gets results for its own items only; the node refuses to start otherwise (DESIGN.md §5.3.8) |
| `sdh.results.enabled`, `sdh.results.queue.uri` | on only where the producer has a key and a queue of its own | results carry the producer's own references, sealed to it |

## 8. Retention

How each removal works, and what it leaves, is [RETENTION.md](RETENTION.md) (D9); the settings, each unset by default (kept for ever):

| Setting | What it removes |
|---|---|
| `sdh.maintenance.retention.landed-items` | bronze items, whole days, at least 7 days old (DESIGN.md §5.3.13) |
| `sdh.maintenance.retention.records` | the split stage's `split_records` |
| `sdh.maintenance.retention` | the convert and transform stages' tables: silver `records`, gold `fhir` |
| `sdh.maintenance.retention.given-up` | the chunks of items given up part way, after a grace period |
| `sdh.maintenance.purges-from` | nothing itself: the landing node's schema, whose purges, the pipeline's, the split, convert and transform stages carry out too (RETENTION.md §2.4) |
| `sdh.access-log.purge` | `keep`, the default: an item purge leaves the item's rows in the subject register, so the log still says whose data was handled (ACCESS-LOG.md §7); `remove` only under `eu-ehds` alone, where the buyer's erasure policy asks for it (refused with `ontario-phipa`) |
| `sdh.access-log.retention` | the access log's subject register on split and transform, by the day it was written (ACCESS-LOG.md §7); unset, or no shorter than the audit archive's lock period, which `access-log-retention` checks against the store as the archive is opened |
| `sdh.stage.retention.after` | registry rows of finished items with no open failure, never data, the ledger, failures or the journal (DEPLOYMENT.md "Registry retention") |

Set them on every stage, from the customer's records-management policy, and set the control API's retention bounds (§6)
to match. The `hipaa` profile requires `sdh.maintenance.retention-bounds.maximum` on every stage (`retention`, §1); with
it, a stage whose own retention is unset doesn't start, and no one can set `forever`. `sdh.maintenance.enabled` (on by
default) must stay on for any of them to run, and the profile refuses it off. `deploy/reference/` leaves each period as
a placeholder to fill in from the policy.

## 9. Outside the stages

What the profile can't check, and a deployment needs:

- **Buckets:** versioning on, a lifecycle rule expiring noncurrent versions, default encryption, a policy refusing
  plaintext requests, and access only for the stage roles that use them (HIPAA-OPERATIONS.md §2.8, §7).
- **Broker:** no plaintext listener on the network, ACLs from `kafka-acls.sh`, a login per stage
  (HIPAA-OPERATIONS.md §2.6, "Securing the broker").
- **Postgres:** TLS only (`hostssl`, `hostnossl ... reject`), a database per pipeline with the roles of
  `deploy/reference/postgres.sql`, backups (HIPAA-OPERATIONS.md §7).
- **KMS key policies:** each stage may use only its own keys; nobody holds both administration and use (D3).
- **Kubernetes:** the Deployments from each stage's README, unchanged in their security context (non-root, a
  read-only root filesystem, no privilege escalation); network policies that deny by default (D1, D4).
- **FIPS 140:** not supported (DEPLOYMENT.md, "FIPS 140"), nor signed outputs, the provenance feature that would
  rely on it. A buyer that requires either can't use the product yet; both will be supported when there is
  commercial demand for them.

## 10. Checking a deployment

1. Start each stage with the profile on and nothing waived: a stage that starts has passed §1.
2. Read the control API's `compliance` view on each stage: the profile, and any waiver with its reason.
   With a boundary set, read `locations` on any one: every destination `inside` or a known `crossing`, `sameBoundary`
   true and `missing` empty.
3. Read the `settings` view (secrets removed) against this guide's §2 to §8.
4. Check §9 with the platform's own tools, and record the result in the risk analysis.

## Sources

| Statement | Source |
|---|---|
| The checks | `connector-runtime` `ComplianceCheck`, `ComplianceRules` |
| The safe values in place | `deploy/reference/*-application.yml`, checked by `ReferenceConfigurationTest` |
| Control API settings and defaults | `connector-stage` `ControlSettings` |
| Journal, sealing and retention settings | `connector-runtime` `CommonSettings` |
| Intake settings | DESIGN.md §5.3.1, §5.3.8, §5.3.15 |
| Registry retention | DEPLOYMENT.md, "Registry retention" |
