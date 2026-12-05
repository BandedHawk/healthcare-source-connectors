# Known gaps, and what each waits on

> **Internal.** This is the vendor's register, not a customer document. It gathers in one place every gap the
> security documents (D1 to D13) and HIPAA.md found, and says what each waits on. Many can't be closed until a
> review, a production build pipeline or a service agreement exists, so they are kept here until then rather than
> lost in the documents that found them. Gaps already corrected in a document are not listed.

The product's outstanding work is HIPAA.md §11; this register adds what the security documents found since, sorted
by what has to happen first. Each row names where the gap was found, so the finding there stays the full account.

## 1. Two ways the product is offered

- **The customer operates it.** The customer deploys a release in its own environment and is the covered entity
  or business associate; the vendor never has its data (HIPAA.md §1). The security documents are written for
  this case.
- **The vendor operates it, as a managed service.** The vendor will also offer managed services using this
  pipeline, under separate agreements. There the vendor creates, receives, maintains and transmits the customer's
  PHI, so it is the customer's business associate (or subcontractor), and the vendor's and the customer's
  obligations are reshaped around that relationship.

The documents in this project shape both: the managed service's own runbooks, controls and commitments are to be
drawn from them, and the customer documentation for a managed service from what they say the operator does. Where a
gap below is different under a managed service, its row says so.

## 2. Waiting on review: legal standing and the vendor's commitments

These need counsel or the product's owner before the documents that raise them are published, or the product
changed. The questions are in [CLEARINGHOUSE-PART2.md](CLEARINGHOUSE-PART2.md) §5 (D10) and
[VENDOR-COMMITMENTS.md](VENDOR-COMMITMENTS.md) §4 (D11).

| Gap | Waits on | Found in |
|---|---|---|
| Whether an operator converting X12 is a health care clearinghouse, and what follows | C1–C3, counsel | D10 §1 |
| Whether the vendor is a clearinghouse when it converts X12 for a customer under a managed service | C4, counsel | D10 §1 |
| Whether converting received C-CDA claims attachments into FHIR is a clearinghouse function: a Part 162 standard transaction since 2026, compliance by 2028-05-26 | C5, counsel | D10 §1.1; HIPAA.md §1 |
| Whether D10's reading of the 2024 Part 2 rule is right (its text and dates were checked) | P1, counsel | D10 §2.1 |
| How Part 2 records are kept apart: an intake of their own, or labels in a shared pipeline | P2, counsel and the product's owner | D10 §2.3 |
| Whether the product helps readers attach Part 2's redisclosure notice | P3, the product's owner | D10 §2.3 |
| Confidentiality labels read only from C-CDA, not other formats | P2 and P3 first: whether labels are relied on at all | D10 §2.2, §4 |
| The vendor's role, under this document and under a managed service | V1, the product's owner and counsel | D11 §1.3 |
| Fix times, supported releases, advisories, rescans | V2–V5, the product's owner | D11 §2 |
| A reporting channel and a disclosure policy | V6–V7, the product's owner and counsel | D11 §3 |
| Where releases are published, and built in CI with provenance | V8; also §3 below | D11 §1.4 |
| CISA's secure software development attestation, for federal buyers: no longer required since OMB M-26-05, but agencies may ask for it, or for an SBOM | V9; also §3 below, since it attests the build process | D11 §4; HIPAA.md §8.4 |
| FIPS 140 mode: not supported, untested | V10, the product's owner; then HIPAA.md P8 | D11 §1.4; HARDENING.md |
| The 2026 Privacy Rule changes (91 FR 74848, compliance by 2027-07-19), reviewed in HIPAA.md §4.7: whether a health plan's gold is an "electronic health record" for the right to direct a copy (§ 164.524(d)) | counsel | HIPAA.md §4.7 |
| Business associate contracts to revise for the 2026 Privacy Rule, by renewal on or after 2027-07-19 or by 2028-01-18 at the latest, the managed service's among them; under a managed service, whether the vendor sends copies to individuals directly (§ 164.502(a)(4)(ii)) | the operator's counsel; the managed service agreements | HIPAA.md §4.7 |
| Still unchecked against primary sources: the Security Rule NPRM's proposals beyond patching, *Purl v. HHS*, HHS's cloud computing guidance | a check, then counsel | HIPAA.md §9 |
| Health insurers' standing to convert their own claims, agents in front of or behind the plan, Part 2 in claims, X12 scope, and the vendor's licences (X12 commercial, CPT, NUBC, NCPDP, 3M) | Q1–Q6, counsel and the product's owner | PAYER-DATA-EXCHANGE.md §8 |
| Vendor commitments for payer data: IG versions kept current, mapping defects fixed as High | V11–V12, the product's owner | PAYER-DATA-EXCHANGE.md §4.3 |
| CMS's proposed rule (91 FR 19890): CARIN Blue Button and PDex required from 2027-10-01, FHIR a HIPAA standard for prior authorization | a final rule | PAYER-DATA-EXCHANGE.md §2.3 |
| Buyers' requirements beside HIPAA (NIST SP 800-53, MARS-E, IRS Publication 1075) | a buyer naming them | HIPAA.md §8.4, §11.3 |

## 3. Waiting on the production build pipeline

**The project is a proof of concept, outside the company's standard development process.** Its builds don't run in
the standard CI pipeline, and they don't go through the static and dynamic security scans that process includes.
The build tooling here (`scripts/sign-release.sh`, `scripts/vuln-scan.sh`, `scripts/base-images.sh`) stands in for
it, on a workstation. Once the build is incorporated into the production pipeline, every gap below is to be closed
there, and D11 §1 and each kit's "Verify what you received" revised to describe what the production pipeline does.

| Gap | To do in the production pipeline | Found in |
|---|---|---|
| No static analysis (SAST) of the code in the standard process. **Interim, 2026-11-27:** `./mvnw -Psast verify` runs SpotBugs 4.10.5 with Find Security Bugs 1.14.0, and PMD 7.30.0 with `build/sast/pmd-ruleset.xml`, in both repositories, report only. First run: 302 SpotBugs findings after the exclusions (231 of them `SQL_INJECTION_JDBC` on SQL built from table names), 164 PMD; the transformer 2 and 3. **Triaged 2026-11-30** (`build/sast/TRIAGE.md`): every finding read; three fixed (a broker check's race, the registry schemas checked where they're bound, dead code), the reviewed false positives excluded by class with their reasons; no security finding left (SpotBugs 36, PMD 140, all reviewed). Not in any build by default | the standard process's static scans, on every build of every module and of the transform stage's repository; then remove the `sast` profile and each `build/sast/` | D11 §1.4 |
| No dynamic scans (DAST) | the standard process's dynamic scans, of the control API and the push intake on a running pipeline | this register; HIPAA.md P13 is the customer's own pen test, not this |
| No secrets scanning of the code | the standard process's secrets scanning | D11 §1.4 |
| Builds and signing on a workstation, so no build provenance (SLSA) | builds and signing in CI, with a provenance attestation beside each image's SBOM; the signing key stays in Key Vault | D11 §1.4 |
| The transform stage was added to `sign-release.sh` on 2026-11-27 (its tarball, jar SBOM, customer and service images, scanned and signed with the others), but the script hasn't been run since: it stops on stale base image pins | all four stages released by the same pipeline; until then, update the pins (`scripts/base-images.sh update`, then the image tests) and run the script once | D11 §1.4 |
| No release has been published: no release registry, nowhere for tarballs, signatures and `cosign.pub` | the production pipeline's registry and publication | D11 §1.4; DESIGN.md §14.4 |
| No release notes | release notes with a release, under fixed headings: a contract major version, a table, a compliance check, a setting | UPGRADES.md §7 |
| No rescans of released SBOMs | the pipeline's scheduled rescans of supported releases (V5) | D11 §2 |
| No VEX statements for findings the product can't reach | published with the SBOMs (V4); the reasons in `docker/vuln-accepted.yaml` are their start | D11 §2 |

## 4. Waiting on the managed service agreements

The managed service's agreements decide these. The documents here are written for a customer that operates the
product, so each needs a counterpart, or a change, for a managed service.

| Gap | What the agreements must settle | Found in |
|---|---|---|
| The vendor is a business associate under a managed service, and its staff may see PHI | the BAA, its subcontractors (the cloud, KMS, object store and broker providers), and which of the vendor's staff may reach PHI, with access reviewed as IDENTITY.md sets out | HIPAA.md §1; D11 §1.3 |
| The operator's duties become the vendor's, or are shared | which of HIPAA.md §10's "customer" column, and of HIPAA-OPERATIONS.md, the vendor carries: risk analysis, audit review, incident response, breach notice to the customer (§ 164.410), backups and the restore drill, retention and erasure at the end of a contract | HIPAA.md §8.3, §10 |
| The vendor may be a clearinghouse for a customer whose X12 it converts | C4 | D10 §1 |
| Who holds the keys | whether the KEKs are in the customer's KMS or the vendor's; KEYS.md assumes the customer's | KEYS.md; D11 §1.3 |
| FedRAMP, for a managed service offered to federal agencies; and an SBOM of the runtime production environment, which OMB M-26-05 lets agencies require of a cloud platform | the authorisation the service needs, and how runtime SBOMs are produced | HIPAA.md §8.4 |
| The "service" images (Ubuntu, with a shell) run only the vendor's own hosted service | whether the managed service runs the customer images instead, hardened as HARDENING.md sets out | DESIGN.md §14.1 |
| Upgrades and fix times | the vendor applying fixes itself, within the proposed Security Rule's windows, rather than releasing them for a customer to apply | UPGRADES.md §6; D11 V2 |
| A payer data service: in front of the plan or behind it; who runs the FHIR APIs; CMS and state flow-downs; 1-business-day service levels; MA records for 10 years; NCQA's licence and audit | V13 and the service agreements | PAYER-DATA-EXCHANGE.md §5 |
| A pipeline per customer | each customer's pipeline isolated as HIPAA-OPERATIONS.md §2.8 sets out, with keys and readers of its own | D10 §3 |
| Part 2 records | which way of keeping them apart the service offers (P2), and who applies Part 2's notice and limits | D10 §2 |

## 5. Product gaps

Each needs only the product's owner to schedule it. Rows marked "a future project" are the payer claims
work and the HL7 v2 work, beyond this project ([PAYER-X12-FUTURE-WORK.md](../PAYER-X12-FUTURE-WORK.md),
[HL7V2-FUTURE-WORK.md](../HL7V2-FUTURE-WORK.md), and the sketch both share,
[EVENTS-AND-GROUPING-FUTURE-WORK.md](../EVENTS-AND-GROUPING-FUTURE-WORK.md)).

| Gap | Change owed | Found in |
|---|---|---|
| Entra ID's authentication contexts (`acrs`) and an Okta hook's MFA claim are read since 2026-11-29 (DESIGN.md (gd)), but neither has met a real tenant; Entra ID's continuous access evaluation tokens (up to 28 hours) are refused | a trial on each provider's tenant (§6); a waiver of `control-mfa`, recorded, where a provider can't show MFA | IDENTITY.md §9; IDENTITY-PROVIDER.md §8 |
| Every stage of a pipeline may write the Iceberg JDBC catalog's rows, any stage's tables' | a REST catalog with grants per principal, or row security on the catalog's tables by namespace | IDENTITY.md §9 |
| The control API's and the push intake's revocation lists are read from a file, not fetched from a distribution point; OCSP asks only the responder a certificate names, with no cache and no soft fail, and has met only the tests' responder (DESIGN.md (ga), (gb)) | a responder setting and a cache if a CA's responder needs them; a trial against the customer's CA | CONTROL-API-DEPLOYMENT.md §3.2, §9 |
| An erasure certificate's `retiredKeks` come from the control log, which since 2026-11-29 keeps each KEK a stage starts with (DESIGN.md (gc)); a KEK used before then, and not moved from by a rotation or re-key, isn't named | the key register stays the full list for stages that ran before; none needed after | RETENTION.md §4, §8 |
| A re-key can't move a stage's data to another KMS provider: one `wrap-provider` a stage | a second, unwrap-only provider during a re-key, so a pipeline can leave a KMS | HIPAA-OPERATIONS.md §7.3 |
| The restore repair lists object versions through the tables' FileIO, and a Multi-Region Access Point doesn't accept `ListObjectVersions`, so after a region fails over through one the repair can't run (the `store-versioning` check looks behind the access point since DESIGN.md (ge)) | the repair lists versions in the bucket behind the access point that is live, as the check finds them through S3 Control | HIPAA-OPERATIONS.md §7, "Other losses"; §7.3 |
| A pipeline's tables can't be moved to another bucket, store or cloud: Iceberg's catalog and metadata name each file by its full path | a `relocate` command per stage, with four eyes: paused and drained, each table's metadata rewritten with Iceberg's `RewriteTablePathUtil` (in iceberg-core, no Spark), the files copied, the catalog and `warehouse` pointed at the new place, then `restore-check`. No re-encryption: the chunks' AAD binds IDs, not paths | HIPAA-OPERATIONS.md §7.3 |
| A pipeline's stages can't use separate databases: the restore's one point in time, and the resending of lost item ends (a stage reads the next stage's registry), both need one | for when one pipeline outgrows one server: the cross-stage read made a message or a call, and a restore of each server to the same time, tried with crashes | DEPLOYMENT.md, "Postgres under load" |
| Registry retention deletes rows a batch at a time, competing with the load | registry tables partitioned by time, a partition dropped at a time, if a soak shows the deletes cost | DEPLOYMENT.md, "Postgres under load" |
| Iceberg 1.12 compares UUID bounds as signed longs while files store them in unsigned byte order ([apache/iceberg#14216](https://github.com/apache/iceberg/issues/14216)), so a filter on `item_id` can skip a file whose item IDs span the sign bit. The product's item IDs are UUIDv7, all with that bit 0, so none does; an item ID made another way (an import of another system's IDs) could make a purge's done check, and its rewrite, miss rows | an Iceberg release with the fix ([PR #14500](https://github.com/apache/iceberg/pull/14500)), then a rewrite of existing files' metrics if it needs one | DESIGN.md (fv) |
| A stage can't see hibernation or memory snapshots of its VM, and can't tell encrypted swap from plain | the platform's checks (HARDENING.md §3); a waiver for encrypted swap | HARDENING.md §6 |
| A WSTL set is signed with a detached signature checked at start (DESIGN.md (fz)), and travels in a ConfigMap, so a set can't be larger than 1 MiB; the signature isn't checked on a pod's set again after start, and the signers' file is trusted as mounted | a signed OCI artifact, pulled and verified by an init container, for a set too large for a ConfigMap | UPGRADES.md §3.4, §7 |
| Buyers and implementation teams have no way to build their own WSTL set (for a proprietary CSV, a delimited or XML format, or any custom mapping): sets are packaged only by the vendor's mapping build | an authoring kit shipped with the transform stage: a template set (`main.wstl`, `wstl-set.json`), the packaging and `set-digest` as a tool that runs without the vendor's build, a local runner that maps sample records and checks determinism, and a guide: the JSON each convert mapping makes (`csv-row/1` and the others) as a set's input, writing and testing a mapping, packaging, pinning and deploying it (UPGRADES.md §3.4). **Built for CSV 2026-11-29:** [WSTL-SET-KIT.md](../WSTL-SET-KIT.md), for buyers and delivery teams who aren't developers: the `wstl-set-kit` image and archive, with a template, coverage, determinism and offline validation against the buyer's chosen profile, signing, a handover bundle the deployer verifies, and a guide (`wstl-set guide`). Still open: the delimited, XML and JSON inputs a set can't read yet, each with its template, and a delivery team's first use | UPGRADES.md §3.4, §7 |
| The convert and transform stages send no traces, and traces don't join across stages | spans for the record stages; the trace context carried on the stages' messages | OBSERVABILITY.md §6.2, §9 |
| The control harness runs its scenarios only against its own targets (Testcontainers, the sandbox, the AWS PoC), not a customer's cluster | a target configured by control URL, issuer and namespace, so a customer can run the scenarios on their test environment before go-live | ENVIRONMENT-SETUP.md §7, §11 |
| The transform stage keeps no warnings from the set, so readers can't see which codings it flagged (a code with no code system) | keep warnings' codes and places with the item, as failures are kept, if readers need them | transform-stage README, "The WSTL set" |
| The product can't tell a Part 2 record | none, unless P2 or P3 asks for one | D10 §4 |
| No X12 transaction is mapped to FHIR (837, 835, 834, 278 to CARIN Blue Button, CARIN Digital Insurance Card, PDex), and NCPDP isn't read | a future project: mappings as WSTL sets, in the order Q5 decides, each validated against its IG | PAYER-X12-FUTURE-WORK.md §3.5 |
| A claim and its payment (837 and 835) can't be joined: one type of content per pipeline | a future project: two pipelines joined after gold, revising the EOB as each part arrives, with a visible held state | PAYER-X12-FUTURE-WORK.md §4 |
| HL7 v2 isn't read: no MLLP intake, no v2 splitter or converter, no mapping set, and no way to apply v2's updates, merges and cancellations | a future project: a v2 converter, an MLLP intake, WSTL sets per message family to US Core 6.1, and the event design | HL7V2-FUTURE-WORK.md |
| Part 2 programs' claims can't be told apart | a future project: labels or routing from a customer's provider list, if Q4 says so | PAYER-X12-FUTURE-WORK.md §3.6 |
| A CSV's rows can't be grouped into one record by a field (a patient's rows, a header and its lines), and nothing writes gold to a FHIR server in Bundles grouped by patient: one row is one record, and loading is the buyer's | a future project: `group-by` on the CSV splitter, sorted first; an optional FHIR sink after gold, grouping by subject key, paced per server | EVENTS-AND-GROUPING-FUTURE-WORK.md §5 (the user, 2026-12-04) |
| The patient lookup is untested at size, while access requests must be acted on in 15 calendar days from 2027-07-19. A lookup by identifier now goes through the transform stage's patient index (DESIGN.md (ha)), over any span, reading only the patient's records; on the sandbox 894 records in 17 s, and indexing four days' 10,767 records already stored (`patients-index`) took 67 s (SANDBOX.md, Checked). Listing every patient, and a lookup without an index, still scan at most 31 days: on AWS, over a day of 32,000 records, about 1.6 s a record once the span was read in one scan (it was about 30 s), then about 0.08 s a record once read by their position (17,000 in 23 minutes, (fy)). An operator command runs a second JVM beside the stage: on the sandbox it didn't fit in 1,088 MiB, and the pods now have 1,920 (SANDBOX.md "Memory"). On the reference platform, 2026-12-01 (PERFORMANCE.md §14): one patient's 1,023 records through the index in 170–178 s (0.15 s a record read), the day's listing of 33,711 records in 36.7 minutes (15 a second: a year's 15 million in about 11.6 days), the pod at most 1.7 of its 2 GiB, no restart; `patients-index` over the same records in 37 minutes (a year's backfill about 11.4 days), the pod at 89% of its memory | the per-record read made cheaper, so a backfill of more than a year fits the 15 days | HIPAA.md §4.7; HIPAA-OPERATIONS.md §4.1; DESIGN.md (fw), (fx), (fy), (ha) |
| A restore to a time before the last upgrade: **fixed 2026-12-02 (DESIGN.md (hi)), tried on the sandbox the same day (SANDBOX.md, "Checked"), not yet on AWS:** the drill of 2026-12-04 (part 3) had no release changed since T, so nothing was held and there was nothing to accept. The current release's control pods were held on the restored database, which never let it in. Now an operator's acceptance (`version --accept`, audited, the ticket as the reason) made after the current release was let in serves the control pods as well as the workers; a held pod's API refuses its calls and runs no approved operation, where before only its readiness was held | try it on AWS under the hipaa profile (`--break-glass`), with an upgrade between T and the drill and items in flight at T, so the acceptance lets in the workers too | HIPAA-OPERATIONS.md §7 step 4; INSTALL-AWS.md §7 step 3 |
| A restore repair's memory grows with the table: on AWS split's control API was killed at the reference's 768Mi repairing a table of 68,337 files (36,000 items), and the runner takes the operation up again after its lease, so it would be killed again each time; at 2Gi it was done in 36 minutes, at most 652 MiB (2026-12-02). A first drill at 11,723 files fit | the reference's control pods raised to 1.5 GiB (2026-12-02), measured the same day: split's full walk over 72,011 files in 37 minutes at most 642 MiB (INSTALL-AWS.md §7 step 3). The walk's own data is tens of MiB; most of a pod's memory is the heap's growth and 350–400 MiB of native memory the JVM doesn't report. On 2026-12-04 (part 3), repairs at T an hour back on about 12,000 items in flight: at most 1,052 MiB (transform), no restart. The native share, by the JVM's Native Memory Tracking at exit: a control API 258 MiB resident, 195 MiB tracked (heap 68), so about 63 MiB the JVM doesn't account for; a convert worker 677 MiB resident, 493 tracked, about 184 MiB not (PERFORMANCE.md §14). Still owed: the control pods' memory watched in each customer's restore drill | INSTALL-AWS.md §7 step 3; CONTROL-API-DEPLOYMENT.md |
| The landing node's table maintenance is at its memory limit at about 36,000 items: on AWS a landing pod was killed at the reference's 1Gi in its orphan removal (`TableMaintenance.deleteOrphans`), and the other ran it to the end at 828 MiB (2026-12-02) | the reference's landing node raised to 2 GiB (2026-12-02); its next maintenance finished with the heap at 240 MiB committed, a light run. The table's own metadata is small (104 files, 3.2 MiB) and compaction runs are capped at 64 MiB, so the kill was the heap's growth plus native memory, as for the control API. Measured 2026-12-04 (part 3) after 33,000 items at 2 GiB: landed_items compacted 29 files into 8, the heap at most 292 MiB in 9 hours, no restart; but it removed no orphans, so the step that was killed wasn't exercised. Still owed: an orphan removal of size measured at 2 GiB | INSTALL-AWS.md §7 step 3; PERFORMANCE.md §14 |
| **Fixed 2026-12-04 (DESIGN.md (hm)):** a reader stage created its input table if it wasn't there yet. At the first install on AWS (2026-12-04) the transform stage opened silver's records table before convert had made it, `IngestTables.open` tried to create it, S3 refused the write (transform may only read silver), and the pod restarted once; on the restart convert had made it. Harmless (one restart, no data) but an alarm at install, and a reader shouldn't be able to make a table its writer owns | done: the reader waits for its input table, logging that it waits, and never creates it; still to see on AWS at the next first install | INSTALL-AWS.md §5.2 |
| The reference settings split one batch at a time a pod (`sdh.split.consumers` unset, default 1): on AWS (2026-12-04) 33,000 documents went through at 4.2 to 4.5 a second with landed → gold at p99 2,292 s, nearly all of it the wait for split, against a p99 target under 200 s. With 4, split kept pace (landed → split p99 35 s) and the queue moved to transform's pod count (PERFORMANCE.md §14, DESIGN.md (hl)) | `sdh.split.consumers` set in the reference: **done 2026-12-04**, 4 (3 pods × 4 fill the 12 partitions). Still owed: transform's pods and nodes sized, then a load measured again on AWS towards 60 a second | PERFORMANCE.md §14; DESIGN.md (hl) |
| The product can't tell a C-CDA claims attachment from another C-CDA document, and has no intake for an X12 275 | depends on C5: an intake or a mark for attachments, if their pipeline must be kept apart | D10 §1.1, §4 |
| The files compaction replaces in bronze and gold are held for a time only (`sdh.maintenance.replaced.hold`, 24 h), not until their reader has read them, as silver's are (DESIGN.md (hk)): the landing node doesn't read the split stage's registry, and gold's readers are the customer's. After a longer outage of the split stage or a gold reader, its reads of records compacted meanwhile go by a scan of the day: correct, slower | the landing node reading the split stage's item registry as the record stages read the next one's; for gold, the hold raised to the readers' longest outage (DEPLOYMENT.md, "Outages") | DESIGN.md (hk) |

## 6. Tests owed

| Test | Where it can run | Found in |
|---|---|---|
| No identity provider has been connected to the control API; only the harness's test issuer | the sandbox or a test pipeline, with trial tenants of Entra ID, Okta and Keycloak (IDENTITY-PROVIDER.md §4 to §6), with the `acr` and `amr` each puts in an access token after an MFA sign-in | IDENTITY-PROVIDER.md §8 |
| Only Prometheus's OTLP receiver and Grafana LGTM have received the telemetry; an export to a collector with a private CA (`trusted-cas`, DESIGN.md (gi)) is untried | the sandbox, with each back end's trial (OBSERVABILITY.md §5) and an `https://` collector | OBSERVABILITY.md §9 |
| Formats beyond C-CDA and CSV at the pipeline level: X12, EDIFACT, delimited, XML, FHIR, Parquet, which the first release ships as previews (DEPLOYMENT.md, "Formats"); X12 at a payer's size, with history since 2016 | locally or the sandbox; size on AWS | D10 §4; DEPLOYMENT.md, "Formats" |
| The release before run against tables a newer release made: an Iceberg column a newer release adds, and going back with items part way. **Done 2026-11-30:** the release of 2026-11-28 run on the sandbox over the current release's Postgres tables (a table and two columns newer), processing the samples as the current one did (SANDBOX.md, "Going back") | the sandbox (`scripts/sandbox.sh images-before`, `going-back`) | UPGRADES.md §7 |
| No terminology server has been run against the pipeline's gold; only the HL7 validator against tx.fhir.org, on the set's public samples | locally, with a terminology server loaded as the US Core set's README says, and synthetic documents | mapping us-core-6.1 dist README, "Setting up your terminology server" |
| A whole-pipeline upgrade timed at size | the AWS session (HIPAA.md §11.4), with its cost approved | UPGRADES.md §7 |
| The control API through an ingress with client certificates (TLS passthrough, §2.3), a sealed result streamed at size through one, and gateways other than Envoy Gateway. **Done 2026-11-30:** the transform stage's control API deployed, behind Envoy Gateway with tokens (`scripts/sandbox.sh gateway-up`, `gateway-check`); and a second, in `mtls` mode, through the same gateway's TLS passthrough, the 21 checks of two control Deployments passing across the two. Still untried: a sealed result streamed at size, and gateways other than Envoy Gateway | the sandbox | CONTROL-API-DEPLOYMENT.md §9 |
| A control Deployment of each kind on one stage, tokens and certificates. **Done 2026-11-30:** the harness pipeline's split stage with a second, mtls Deployment beside its token one; callers kept to their kind, state, keys and audit shared (`scripts/sandbox.sh control-modes-check`, SANDBOX.md). Rerun on 2026-11-30 after `control-modes-check.py` changed how it connects (DESIGN.md (he)): all 21 checks passed again | the sandbox | CONTROL-API-DEPLOYMENT.md §9 |
| The network policies on a cloud deployment, and through an egress proxy | the AWS session | NETWORK.md §9 |
| Signed-image admission, a CIS benchmark, an external secret store, Object Lock | the sandbox or the AWS session | HARDENING.md §6 |
| A harness scenario that waits for retention to delete rows. **Done 2026-11-30:** the control harness's `retention` scenario, on Testcontainers: an item's silver rows copied into a day before the shortest period, which the convert stage's maintenance then deleted whole, keeping today's, and audited (DESIGN.md (hd)) | locally | RETENTION.md §8 |
| A cryptographic erase rehearsed: a KEK destroyed, then a restore from an older backup tried. **Done 2026-11-30:** the control harness's `erasure` scenario, on Testcontainers and the sandbox; after the restore no stage's control API or workers started, each on its KEK (DESIGN.md (hb)). Still untried: AWS KMS's waiting period, and Vault's own snapshots | the sandbox | RETENTION.md §8 |
| A self-hosted site restore: SeaweedFS copied by `filer.backup` or `filer.sync` (do versions, delete markers and locks survive?), Postgres from a base backup and WAL archive, Vault from a raft snapshot with its unseal keys, then the restore steps; timed for an RTO | the sandbox, with a second SeaweedFS and Vault | HIPAA-OPERATIONS.md §7, "Self-hosted stores" |
| The restore drill at size, and objects deleted by hand then repaired | the AWS session, with its cost approved | HIPAA.md §11.4 (A3, A4; A1 done 2026-11-29) |
| A region failover through a Multi-Region Access Point with two-way replication (delete markers and replica changes kept): the stages start in the other region, and the restore repair lists versions through the access point | the AWS session, with its cost approved | HIPAA-OPERATIONS.md §7, "Other losses" |
| Postgres under a feed of many records an item (an X12 batch, a large CSV), and over a soak of a day or more: CPU, WAL, vacuum and retention's deletes | the AWS session, with its cost approved | DEPLOYMENT.md, "Postgres under load"; PERFORMANCE.md §11.1 |
| A re-key to a KEK in another account or region of the same KMS | the sandbox (Vault) or the AWS session | HIPAA-OPERATIONS.md §7.3 |
| The transports still untested | as each environment is prepared | HIPAA.md P11 |
| The held replaced files at size (DESIGN.md (hk)): a stage after stopped for hours while the one before compacts, then its catch-up timed, and its reads by scan when a file has gone; silver's PUT bytes and noncurrent versions with an hour's snapshots | the AWS session, with its cost approved | DESIGN.md (hk); INSTALL-AWS.md §7 step 7 |

## 7. The AWS PoC

The PoC holds synthetic data only. Its control harness reads the test issuer's key set over plain HTTP, under a
waiver of `transport-plaintext` scoped to the harness (`deploy/aws/k8s/harness/apply.sh`); serving it over TLS
would remove the waiver. What it would need before real PHI is HIPAA.md §8.5, with what the security documents
found: public subnets and the KMS's public endpoint (NETWORK.md §9), the API server's audit log and PgBouncer's
connection logging off, and node root disk encryption unchecked (HARDENING.md §6).

## 8. Installation runbooks owed

Reviewed 2026-11-29 against what a buyer needs to install a pipeline from an empty account: the database, the KMS,
the network, the infrastructure, the identity provider and observability, and the perimeter. ENVIRONMENT-SETUP.md
(D17) puts that work in order, with a gate for each phase, and the reference documents say what must be true at
each step. They don't yet say how to do it, step by step. A buyer can work out a secure design from them, but has
no runbook to follow, and none of it has been run from start to finish. Each row is documentation, or reference
files, to write; nothing here needs a change to the product.

| Gap | What's owed | Found in |
|---|---|---|
| No install runbook with commands: D17 is "short on how", pointing to some fifteen documents, and has never been run as a whole | an install guide for one reference cloud (AWS), phase by phase with the commands, written while it is run on a fresh account with synthetic data. **Drafted, not run, 2026-11-29:** [INSTALL-AWS.md](INSTALL-AWS.md), by D17 §0 to §7, every command marked not yet run; the run on a member account (part 2) waits for its cost to be approved | D17 §11; this review |
| No reference infrastructure as code. The only Terraform is the PoC's, which has public subnets, the KMS's public endpoint, looser key policies and the API server's audit log off (§7) | reference modules for AWS: private network with endpoints and an egress firewall, EKS, RDS, MSK, buckets, KMS keys and policies, a role per stage. Or say plainly that the customer writes their own, and mark the PoC's as an example only. **Drafted, not run, 2026-11-29:** `deploy/reference/aws/terraform/platform/` and `keys/`, which pass `terraform validate`; never planned or applied | `deploy/aws/terraform`; NETWORK.md §9; HARDENING.md §6 |
| Keys: KEYS.md §2 lists each key and §4 the policies, but not how to make them | a key ceremony runbook: the keys a pipeline needs, with alias names and key specs (symmetric KEKs, `ECC_NIST_P256` sign-only); who makes each, in which order; exporting each signing key's public half into the next stage's Secret; making the inbox key pairs and their passphrases. **Drafted, not run, 2026-11-29:** INSTALL-AWS.md §4.3, filling `secrets.sh`'s folder | KEYS.md §2, §4 |
| The database: `postgres.sql` lays out a pipeline's database, but nothing covers making the server | the supported Postgres versions; the server's settings (TLS required, `max_connections`, connection logging, point-in-time recovery on); a reference PgBouncer configuration (only the PoC's exists); running `postgres.sql`: as whom, with the stage passwords from where. **Drafted, not run, 2026-11-29,** for RDS: INSTALL-AWS.md §3.2 and `platform/rds.tf`; the reference PgBouncer, `deploy/reference/pgbouncer/` (2026-11-30, from the PoC's, not run in this form) | `deploy/reference/postgres.sql`; HARDENING.md §4.1; DEPLOYMENT.md, "Sizing" |
| Kafka: the topics' names can be read only from `kafka-acls.sh`, and topics are left to the broker team | a topics script beside `kafka-acls.sh`: each topic and its DLQ, partitions (at least the stage's most pods), replication factor, `min.insync.replicas`, retention to match `sdh.stage.retention.queue-retention`; making the SCRAM users. **Drafted, not run, 2026-11-29:** `deploy/reference/kafka-topics.sh`; SCRAM users on MSK in INSTALL-AWS.md §3.3. Since 2026-11-30 the reference settings set `queue-retention` to the topics' 30 days | `deploy/reference/kafka-acls.sh`; DEPLOYMENT.md, "Scaling", "Broker rights" |
| The object store: no list of the buckets a pipeline needs | the buckets (data, backups, WAL archive), their names, encryption key, versioning, Object Lock, lifecycle for old versions, and a bucket policy written for the reference rather than the PoC (AWS-POC.md §4). **Drafted, not run, 2026-11-29,** for AWS: INSTALL-AWS.md §3.1 and `platform/buckets.tf` (RDS keeps the WAL itself) | HARDENING.md §4.3; `deploy/reference/README.md` |
| No platform prerequisites: the kits name Postgres, Kafka and an Iceberg catalog with no versions, and nothing installs KEDA, cert-manager or the collector | a support matrix (Kubernetes, KEDA, Postgres, Kafka, the catalog, cert-manager, the collector), and where each is installed from. **Drafted, not run, 2026-11-29:** INSTALL-AWS.md §0.3; no version of cert-manager has been tried, and neither RDS nor MSK | the kits' READMEs, "Requirements" |
| The perimeter is described only in prose: the push ingress, the control API's ingress, the WAF and the egress allow-list | example manifests for one ingress controller and for an AWS load balancer with WAF rules allowing only the push API; the egress allow-list as a file built from NETWORK.md §3. **Drafted 2026-11-30:** `deploy/reference/perimeter/` (the egress allow-list; TLS passthrough to the landing node for an mTLS push, as a Gateway API listener and an NLB; an ALB for an OAuth2 push) and `platform/push-waf.tf` (the WAF allowing only `POST` to the push path from the producers' ranges); the passthrough run on the sandbox, the AWS files not run. The control API's ingress is still only the sandbox's gateway (`deploy/sandbox/gateway/`) | D17 §1; NETWORK.md §3, §6; CONTROL-API-DEPLOYMENT.md §2 |
| No onboarding runbook for a producer or a source: a push producer's client certificate and results key, or an SFTP, SMB or object store source's credentials and host keys | a checklist for adding an intake to a running pipeline, with the gates of D17 §10 it reruns. **Drafted, not followed with a real sender, 2026-11-30:** [INTAKE-ONBOARDING.md](INTAKE-ONBOARDING.md) (D18) | the landing README, "Configure"; KEYS.md §2 |
| Other clouds, and on premises: only the lines to change (`deploy/reference/README.md`, "Another cloud, or none") | the same runbooks for each cloud a buyer names (network, keys, identity, managed database and broker) | `deploy/reference/README.md` |
| The identity provider and the collector are described but untried (§6) | the install runbook's identity and observability phases, run against a trial tenant and a collector with a private CA. The collector's reference files (`deploy/reference/collector/`, and `platform/collector.tf` for CloudWatch) exist since 2026-11-30, validated, and run on the sandbox for OTLP into Loki only | §6; IDENTITY-PROVIDER.md §8; OBSERVABILITY.md §9 |

## Keeping it up

When a document finds a gap, add it here with where it was found; when one is closed, remove it, and say so in the
document that found it. When a review answers a question in §2, or the production pipeline or a managed service
agreement settles a row of §3 or §4, move what is left of it to §5 or §6, or remove it.
