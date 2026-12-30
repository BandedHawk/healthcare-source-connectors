# Onboarding a producer or a source (D18)

The steps for letting a new sender's PHI into a running pipeline: a producer pushing to an HTTP push intake, or a
server, share, bucket or queue a landing node reads. Written 2026-11-30, from the landing kit's README
("Configure"), CONFIGURATION.md, KEYS.md, NETWORK.md and UPGRADES.md §3.5; **not yet followed end to end** with a
real sender. Changing an intake's type (a directory to SFTP, say) is UPGRADES.md §3.5, "Changing an intake"; a
new kind of content is a new pipeline (§5 here).

Each onboarding is a configuration change (UPGRADES.md §3.5): it gets a change ticket, the security official's
approval, and the gates of ENVIRONMENT-SETUP.md (D17) §10 run again: gates 5 to 7, and a penetration test if it
opens a new path in.

## 1. Before anything is set up

1. **The agreement.** A business associate agreement, or the covered entity's own authority, for this sender's
   PHI to come to the pipeline, and for any third party whose server holds it on the way (a clearinghouse, an SFTP
   host). For X12 transactions, the clearinghouse question first (CLEARINGHOUSE-PART2.md §1); for Part 2 records,
   a pipeline of their own (§2 and §3 there).
2. **The risk analysis.** The new path's risks: the transport, who holds which credential, what the sender can
   reach. Recorded with the risk analysis (HIPAA-OPERATIONS.md §1).
3. **The network map and asset inventory** (NETWORK.md §7): the sender's address ranges, the port, the direction.
4. **One pipeline, one kind of content** (DESIGN.md revision (bi)): a sender of another content type, or another
   standard, goes to its own pipeline (§5), never into this intake.
5. **Who on the sender's side** is the technical contact, who is told of a certificate's or key's replacement,
   and who answers for a delivery that fails. **For CSV:** the file has a header row, and the sender tells you before
   it adds, removes, renames or moves a column. The split stage's `csv.columns` (CONFIGURATION.md, `csv-columns`)
   refuses a file with any other header, so an untold change stops the feed until the set is made again.
6. **The sender's security labels** ([DS4P-TAGGING.md](../DS4P-TAGGING.md) §5.1). The privacy officer decides
   whether the sender is a Part 2 program, a specialty source (behavioural health, HIV, sexual health) or neither,
   and whether one facility within its feed is (a clinic within a regional feed, say). What is decided goes in
   `sdh.labels.intakes.<intake>`, the same on the split, convert and transform stages, with a `reason` naming who
   decided and why (CONFIGURATION.md, "The security label checks"). The transform stage then puts those labels on
   every record from the intake, or from the facility, never lowering the sender's own. A facility is told by:
   - **its organization** in the record (`organization: { system, value }`), where the pipeline's WSTL set names
     where that is (the US Core set: the document's custodian); a set that names nowhere refuses to start;
   - **a landing prefix** (`prefix: "<folder>/"`), for a source the landing node reads files or objects from
     (§3): every item landed from under that folder. The source must reach the folder: `recursive: true` and an
     `include` that matches below the top (`"**/*"`); the default, `"*"`, skips files in subfolders without a word.
     Never for a push intake, whose items' names are the producer's to choose (`labels.prefix_not_applied`). A
     prefix tells a facility only as well as the server or bucket keeps other senders out of its folder: give that
     folder's sender, and only that sender, the right to write there.

   A Part 2 sender is still best given a pipeline of its own (CLEARINGHOUSE-PART2.md §2.3, way A); the labels then
   mark its records too, in gold and wherever its rows are read.

   **For CSV,** a row can also carry its own labels, and a block, in columns the WSTL set reads. Settle with the
   sender, and give the delivery team in writing (the kit asks for it, in `kit.json`'s `privacy` part):
   - which column says a row is confidential, sensitive, under a privacy law, or not to be disclosed (a block), and
     which names the clinic; or that none does;
   - what an **empty cell** in each means: an ordinary row, or one the sender couldn't decide, which must fail;
   - which column identifies the patient, its issuer's `system`, and its exact form, zeros and hyphens included. The
     same system and form go to whoever sends the restrictions (the consent feed's owner): a restriction finds a
     person's rows by both, exactly.

7. **Where the sender is,** if the pipeline has a data boundary ([DATA-BOUNDARY-GUIDE.md](DATA-BOUNDARY-GUIDE.md) §9).
   - **A source the landing node reads** (§3) is a destination: declare its host's location in
     `sdh.compliance.locations`, or a bucket's if the provider can't be asked. If it is outside, the privacy official
     allows it first, and it is named in `sdh.compliance.crossings` with the reference. Without either, the landing
     node doesn't start.
   - **A push producer** isn't seen by the check. If it is outside, the receipts, results and failure reports you send
     it leave the boundary: the privacy official allows them before they are turned on (§2, steps 5 and 7), and the
     ticket has the reference.

## 2. A producer pushing to an HTTP push intake

The intake is `POST https://<host>:8443/intakes/<intake>/items` behind the push load balancer (NETWORK.md §1,
§2). A producer authenticates in one of two ways, set for the intake as a whole (`sdh.landing.http.auth`).

**With a client certificate** (`auth: mtls`):
1. **The producer's CA.** Get the CA that issues the producer's certificate, and each intermediate, out of band
   (not in the same e-mail as anything else), and confirm its fingerprint with the producer by phone or another
   channel. Add it to the file `sdh.landing.http.mtls.trusted-cas` names. Trust the producer's own CA, never a
   public CA that would admit anyone it issues to.
2. **The subject.** Add the certificate's subject, exactly, to `sdh.landing.http.mtls.subjects`. With producer
   results (step 5), an intake admits one subject only: a second producer is a second intake.
3. **Revocation.** Add the CA's revocation list to the file `sdh.landing.http.mtls.crl` names, and keep it
   current (the node reloads it each `crl-reload`); or name the list's address in `crl-urls`, or set `crl-fetch:
   true` for the address each certificate names, and the node fetches it every `crl-refresh` (1 hour); or set
   `ocsp: true` (with `ocsp-responder` if the certificates name none). Let the node reach the addresses and the
   responder (NETWORK.md §3). The `hipaa` profile refuses `mtls` with none of these (`push-revocation`). A list
   past its next update isn't used, and a certificate whose status can't be had is refused (fail closed; DESIGN.md
   (jm)): the producer's pushes fail until the CA publishes again. The settings are the control API's
   (CONTROL-API-DEPLOYMENT.md §3.2), under `sdh.landing.http.mtls`.
4. **The perimeter.** Allow the producer's address ranges at the load balancer or WAF in front of the intake, for
   this intake's path only (NETWORK.md §1). The node limits each sender to `pushes-per-minute` (600).

**With a bearer token** (`auth: oauth2`): register the producer as a client of the identity provider named in
`sdh.landing.http.oauth2.issuer`, allowed only `sdh.landing.http.oauth2.scope` for `audience`; with producer
results, set `sdh.landing.http.oauth2.subject` to that client alone. The client's secret or key is the
producer's to keep; the pipeline never holds it.

5. **Producer results** (`sdh.results`, optional): the producer gives its results queue and its public key. Pin
   the key by the SHA-256 of its DER form (`sdh.results.recipient.sha256`), confirmed with the producer out of
   band, and give the landing node's Kafka user write rights on that queue only (DEPLOYMENT.md, "Broker rights").
   Receipts and results are sealed to the key; the producer's private key never comes near the pipeline.
6. **Deploy the change** (UPGRADES.md §3.5, steps 5 and 6): the landing node audits `settings.changed` and
   `intake.changed` at its start.
7. **Corrections.** Agree with the producer how a failed document comes back to them and how they send its
   correction (UPSTREAM-CORRECTIONS.md, D23): the route for their failure report, which needs their public key
   pinned as `sdh.results.recipient` at the split, convert and transform stages even with results off, and their
   `Replaces` header. Give them §2 to §6 of that guide, the stages' public signing keys and the WSTL set's rule
   catalogue.

## 3. A source the landing node reads

**SFTP** (`type: sftp`):
1. **The host key.** Get the server's public host key from its administrator out of band, and confirm its
   fingerprint (`ssh-keygen -lf`) with them by another channel. Never take it from a first connection. Put it in
   the `known-hosts` file (`sdh.landing.source.sftp.known-hosts`); an unknown or changed key is refused, and the
   intake reports `intake.unreachable` until it is fixed.
2. **The login.** A key pair made for this intake alone, the private key in OpenSSH format in a Secret
   (`private-key`, its passphrase in `SDH_LANDING_SOURCE_SFTP_PRIVATE_KEY_PASSPHRASE`); the public key goes to the
   server's administrator. A password only if the server takes nothing else. The account may read (and, with
   `access: read-write`, move or delete) in its directory only.
3. **The network.** The landing pods' egress to the server on its port (`network-policies.yaml`,
   `landing-to-source`, `${SOURCE_CIDR}`), and the firewall's allow-list (NETWORK.md §3).

**SMB** (`type: smb`): SMB 3 with encryption, NTLMv2 with an account for this intake alone, its password in
`SDH_LANDING_SOURCE_SMB_PASSWORD`; guest and anonymous logins are refused, and so is a share that doesn't encrypt.
The network as for SFTP, on 445.

**A bucket** (`type: s3`, `azure-blob`, `gcs`): prefer the cloud's own identity to a key. On AWS, the landing
node's role is given `s3:ListBucket` on the prefix and `s3:GetObject` (and, read-write, `s3:DeleteObject`, and
`s3:PutObject` for `move-to`) by the bucket's own policy, and `kms:Decrypt` by the sender's key policy, when the
bucket is the sender's. Versioning on: an object written again is a new version, landed again. The network through
the cloud's private endpoint, not the internet.

**A queue** (`type: queue`): a consumer group, subscription or Event Hubs consumer group for this intake alone, a
login allowed to read that and nothing else, and TLS (the profile refuses a broker without it). For RabbitMQ, ask
the producer to set `message_id`, or a message delivered again after a crash is landed again.

**An Iceberg table** (`type: iceberg`): a catalog login that may read the table only; the producer appends, never
overwrites (`intake.table_rewrite`), and keeps snapshots for longer than the node could be down.

For each: **deploy the change** as in §2, step 6, and agree corrections as in §2, step 7: for these sources the
producer names what a resend corrects in a marker file, a table append's property or a queue property
(UPSTREAM-CORRECTIONS.md §4).

## 4. Checking it, and the record

1. **A synthetic item first.** The sender sends a synthetic or de-identified document; follow it to gold:
   `item.landed`, the split, convert and transform stages' completions, and its bundle (or its failure) at the
   end. For a push, the `202` receipt; with results, the sealed result on the producer's queue, which the
   producer opens.
2. **A refusal.** A push with another certificate or token, or a connection from another address, is refused
   (`401`, or no connection at all); for SFTP, a changed host key is refused.
3. **The audit trail** has `connector.started`, `settings.changed` or `intake.changed`, and no
   `intake.unreachable` (AUDIT-EVENTS.md §5). With labels (§1, step 6): `labels.configured` at the split, convert
   and transform stages' starts, naming the intake and each facility, with the same `labels_digest` at all three,
   and no `labels.mismatch` or `labels.facility_unknown` after the synthetic item.
4. **The labels, with labels set:** the synthetic item's gold row has the floor's confidentiality and policy in
   plain (`confidentiality`, `policy`), and its rows at split and convert are labelled too, so the tier 0 views
   (`shape`, `coverage`) refuse them (DEBUG-ACCESS.md §5.1). A debugger with a tier 1 grant can read the bundle's
   `meta.security` through lineage. The sandbox's `labels-check` does this for a C-CDA push intake and a CSV
   bucket intake (SANDBOX.md, "Checked").
5. **For CSV, privacy end to end,** with made-up people (PRIVACY-OPTIONS.md §7):
   - a restriction on one of them, sent as real ones will be (PRIVACY-RUNBOOK.md §5): that person's row is refused to
     gold's reader, and the file's other rows are read;
   - if the set reads a block, a blocked row is refused to it too;
   - a file with one column added is refused whole at split (`PARSE_CSV_COLUMNS`);
   - a row with no patient number fails, and doesn't reach gold.

   The sandbox's `csv-privacy-check` does all four (SANDBOX.md, "Checked").
6. **The record:** the ticket with the approval, the agreement, the fingerprints confirmed and how, the settings
   before and after (`GET /settings`), the labels decided and by whom, for CSV
   the kit's report with its privacy decisions, the date, and the network map and asset
   inventory updated. With a data boundary: where the sender is, who said so, and the location report read again.

Only then does the sender send PHI.

## 5. A new kind of content: a new pipeline

A sender of another content type is a pipeline of its own: its namespace, database, topics, buckets, keys and
stage identities, and, for anything but C-CDA, its own WSTL set (DEPLOYMENT.md, "Formats"). That is D17 phases 4
to 7 again for the new pipeline (on AWS, INSTALL-AWS.md §3 to §7 with a new `PIPELINE`), with the key ceremony for
its keys (INSTALL-AWS.md §4.3).

## 6. Offboarding

When a sender stops, or a credential is to be replaced:
1. Let everything sent be landed (`sdh-admin status`), then remove the subject, CA, host key, account or client.
2. Revoke the sender's certificate at its CA (the revocation list then refuses it), disable its token client, its
   SFTP or SMB account, or its role's bucket rights.
3. Remove its address ranges from the perimeter and the network policies, its location or crossing from the data
   boundary's settings, and update the network map and asset inventory.
4. Keep what was landed under the retention schedule (RETENTION.md); offboarding deletes nothing.

## 7. The consent system as a sender

The custodian's consent system sends people's restrictions to the transform stage, not to an intake: no landing,
no WSTL set ([PRIVACY-RUNBOOK.md](../PRIVACY-RUNBOOK.md) §3, §5.1). It still gets a change ticket and the
security official's approval.

1. **The prefix:** a bucket prefix the consent system alone may write, which the transform stage's identity may
   read (and delete, only if `delete` is to be on). Not a folder of any intake.
2. **The key:** the consent system makes a signing key pair and gives its public key and fingerprint; the
   operator puts it in the signers' PEM file, from a secret (KEYS.md §2).
3. **The settings:** `sdh.stage.consent-feed` on the transform stage (CONFIGURATION.md), and a restart.
4. **A first test file:** a Bundle with one Consent for a test patient, signed. `GET /api/v1/consent-feed` shows it
   `taken`; `GET /api/v1/restrictions` shows the restriction, which goes `active` within about an hour. Then a
   withdrawal of it, the same way.
5. **Who on the consent system's side** answers for a refused file, an absence in a full set, and a key's
   replacement.

**Offboarding it:** remove its key from the signers, its write right on the prefix, and the settings. Restrictions
it sent stay in force until withdrawn: decide with the privacy official who sends their withdrawals from then on.

## Findings

- **Not yet followed with a real sender:** each step comes from the settings and tests (the push intake's mTLS,
  OAuth2 and revocation: `PushMtlsApplicationTest`, `PushOAuth2ApplicationTest`; SFTP's host key:
  `SftpSourceTest`), not from an onboarding done this way.
- **One producer an intake when it gets results.** A second producer with results needs a second intake, and so a
  second pipeline: a landing node and its split stage serve one intake (`sdh.landing.intake`).
