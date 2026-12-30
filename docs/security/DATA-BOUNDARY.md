# Data boundary: where a pipeline's data may be held and seen

**Draft, 2026-12-20, for counsel and the product's own design.** What it asks for is built (§6.3, 2026-12-29); how a
buyer decides, sets and keeps a boundary is [DATA-BOUNDARY-GUIDE.md](DATA-BOUNDARY-GUIDE.md) (D27). This is not legal advice: the
statutes below are listed so the product can be designed for them. Each must be confirmed by counsel for the buyers it
is sold to, as the agreements in [../agreements/](../agreements/README.md) are.

## 1. The gap

As it stood on 2026-12-20, before §6.3's steps:

A buyer decides where its pipeline runs, but the product neither knows nor checks where its data goes:

- **No boundary setting:** a pipeline can't be told which countries or regions it may use, so nothing compares a
  setting against one. The `hipaa` compliance profile checks transport, keys, audit, versioning and more
  (CONFIGURATION.md), but not where a bucket, a key or a collector is.
- **Disaster recovery leads across borders:** HIPAA-OPERATIONS.md §7 recommends "another region for a region's
  loss", multi-Region KMS keys and a Multi-Region Access Point, with nothing saying the second region must be in
  the same jurisdiction. On AWS, `us-east-2` paired with `ca-central-1`, or `ca-central-1` with `us-east-1`, would
  pass every check.
- **Outbound paths are listed only for security, not for location:** NETWORK.md §3 lists what each stage may
  reach, and DATA-FLOWS.md where PHI is held, but neither records the country of each destination. A buyer's
  privacy impact or transfer assessment has to find them itself.
- **Access from outside the boundary isn't visible:** under the GDPR, and under some provincial laws, staff or
  vendor support looking at data from another country is a transfer or a disclosure outside the jurisdiction,
  even if the data never moves. The control API audits who called and with which permission, but not from where.
  The debug tiers and the tier 0x export form (DEBUG-ACCESS.md) don't ask where the debugger or the export's
  recipient is.
- **No guidance:** no buyer-facing document tells the buyer and its producers what they must decide and declare
  about location, or what the product does about it.

## 2. What the statutes ask of the buyer

Each buyer meets these. Every row is to be confirmed by counsel. **The first release is sold in the United States
and Canada (the user, 2026-12-20)**; the rows for later markets are in §5, kept for when the product is sold there.

| Jurisdiction | Law | What it asks about location |
|---|---|---|
| United States | HIPAA | No residency rule: offshore processing is allowed under a BAA. The risk analysis must still cover it. |
| United States | Contracts and programs: state Medicaid contracts, CMS's offshore subcontractor attestation for Medicare Advantage and Part D, federal agencies (FedRAMP, VA, DoD) | Often US-only storage and access, or reporting of offshore work. A payer buyer usually has at least one of these. |
| Canada, Ontario | PHIPA; O. Reg. 329/04 s. 6 for providers to custodians | No localisation. The custodian stays accountable, disclosure outside Ontario is limited (s. 50), and many custodians' own policies require Canadian hosting. |
| Canada, Nova Scotia | PIIDPA (public bodies and their service providers) | Storage of and access to personal information **in Canada only**, unless the head of the public body allows it for the body's operations. Health authorities are public bodies. |
| Canada, British Columbia | FIPPA (public bodies, health authorities included) | The strict in-Canada rule (former s. 30.1) was repealed in 2021. Disclosure outside Canada now follows s. 33.1 and its regulation, with a privacy impact assessment for sensitive information. |
| Canada, Québec | Private sector Act s. 17; public bodies Act s. 70.1; Act respecting health and social services information (2023) | A privacy impact assessment before information leaves Québec, and an agreement giving it equivalent protection. |
| Canada, federal | PIPEDA | No localisation. Applies to personal information handled in the course of **commercial activity** (s. 4(1)(a)), including what crosses a provincial or national border, whichever province the business is in. The organisation stays accountable for what it transfers for processing, and gives it comparable protection by contract (Schedule 1, 4.1.3); the Privacy Commissioner's guidance also asks it to be open about processing outside Canada. Ontario's custodians are exempt only for what they collect, use and disclose **within Ontario** (s. 26(2)(b); SOR/2005-399); a buyer that isn't a custodian may be under it inside Ontario too. The rest of what it asks, and its changes since 2007: §2.1 |
| Canada, other provinces and territories | Alberta HIA, Saskatchewan HIPA, Manitoba PHIA, New Brunswick PHIPAA, Newfoundland and Labrador PHIA, PEI HIA, and the territories' acts, with each province's public sector act for health authorities | To check: their rules on disclosure outside the province, and whether any requires storage in Canada for public bodies or their service providers. |
| United States, states | State health privacy and insurance laws, and state agencies' own policies | To check, for each state a buyer serves: residency is usually set by the agency's or plan's contract, not by statute. |

In every Canadian jurisdiction, **telling the people affected is the buyer's duty**, not the product's:
HIPAA-OPERATIONS.md §6.2 lists the notices. So the buyer must, for each pipeline:

1. **Decide its boundary:** the countries or regions the data may be held in, processed in and seen from.
2. **Keep every store, key and copy inside it:** buckets, database, broker, catalog, KMS or Vault, backups and the
   disaster recovery region, the audit archive, and log and telemetry back ends.
3. **Assess every flow that crosses it:** support access, a tier 0x export, an exporter to a SaaS back end, a
   producer or a reader outside it. Each needs a lawful basis (a transfer mechanism, a PIA, the head's
   approval, a contract term), recorded before the flow starts.
4. **Hold its producers and readers to it:** a producer outside the boundary receiving failure reports and results,
   and the buyer's FHIR loader writing gold to a server, are disclosures.

### 2.1 PIPEDA: what was read, and what has changed

Read 2026-12-23 in the Department of Justice's consolidation, **current to 2026-11-29 and last amended 2025-03-04**:
Part 1, Schedule 1 and the amendments not in force. Its regulations, and the order exempting Ontario's custodians
(SOR/2005-399), weren't read. How it applies to a buyer is for that buyer's counsel.

| Provision | What it asks | Where it touches the product |
|---|---|---|
| Schedule 1, 4.3 and 4.3.8; s. 6.1 (2015) | consent, valid only if its consequences can be understood; it can be withdrawn, subject to legal or contractual restrictions and reasonable notice, and the organisation tells the person what withdrawing means | the lockbox can hold the records back, but has no PIPEDA basis to record it under (KNOWN-GAPS.md §5) |
| s. 7(2)(b), 7(3)(e) | use, and disclosure to a person who needs it, without consent in an emergency threatening life, health or security; a living person is told in writing without delay | an emergency override: the review list gives the cases, and the organisation tells the person |
| Schedule 1, 4.7 | safeguards to the information's sensitivity; medical records are almost always sensitive (4.3.4) | encryption, access by role, the audit journal |
| s. 8(3), Schedule 1, 4.9 | access within 30 days of a request, with an account of the use made of the information and of the third parties it was disclosed to (4.9.1, 4.9.3) | the access log (ACCESS-LOG.md); the record itself is the source's to give |
| ss. 10.1 to 10.3, 28 (in force 2018-11-01) | a breach with a real risk of significant harm reported to the Commissioner and the person; a record kept of **every** breach; knowingly failing to is an offence, fined up to $100,000. The duty is that of the organisation in control: the Commissioner's guidance reads that as the principal, not its processor, which its contract binds | the incident runbook's evidence, from which the buyer sends the notices (HIPAA-OPERATIONS.md §6.2); a managed service's contract |

**Changes that aren't in force:**

- **Data mobility** (ss. 10.4 to 10.6; Bill C-15, 2025-2026, royal assent 2026-03-26): a person may have their
  information sent to another organisation, where both are under a framework set by regulation. It starts on a day
  fixed by order, and the consolidation still lists it as not in force.
- **Bill C-36** (introduced 2026-06-15; debated at second reading 2026-11-30) would replace Part 1 with a Protecting
  Privacy and Consumer Data Act. As introduced, it asks equivalent protection from a service provider by contract
  (s. 11), lets a person withdraw consent in part (s. 17), and has a service provider tell the organisation of any
  breach (s. 61). Look again before a Canadian contract is signed.

## 3. What the product must provide (B1–B8, built: §6.3)

| # | Requirement | Notes |
|---|---|---|
| B1 | **A boundary setting:** `sdh.compliance.boundary`, a list of allowed locations (cloud regions, or country codes for places that aren't cloud regions), the same for every stage of a pipeline, kept in the settings ledger | Unset: the `hipaa` profile reports a `data-boundary` warning, not a refusal, since HIPAA has no residency rule. With a jurisdiction that needs one (`sdh.compliance.jurisdictions`, ACCESS-LOG.md), it's required. |
| B2 | **A `data-boundary` compliance check at start and on each health check:** each destination's location is found where the product can find it, and is otherwise taken from the operator's declaration | Found: a bucket's location (`GetBucketLocation`, or the provider's equivalent), each KMS key's region from its ARN, a Multi-Region Access Point's regions, an MSK or RDS endpoint's region. Declared: every other host (Postgres, Kafka, Vault, the OTLP collector, a SIEM, an issuer, an S3-compatible store), in `sdh.compliance.locations`, host to location. A destination outside the boundary stops the stage, unless it is named in B3. |
| B3 | **Named crossings:** `sdh.compliance.crossings`, each a destination, a location, the kind of data (`phi`, `pseudonymous`, `none`) and the basis (a reference to the buyer's PIA, contract or SCCs), logged at start as `compliance.crossing` | Telemetry that carries item IDs is pseudonymous data under the GDPR. The public provenance site and the image registry carry none, and are listed as `none`. |
| B4 | **Disaster recovery inside the boundary:** the recovery region, replica buckets, multi-Region keys and access points all checked against B1 | HIPAA-OPERATIONS.md §7 and INSTALL-AWS.md are rewritten to pick the recovery region from within the boundary (for example `ca-central-1` with `ca-west-1`, or two US regions). |
| B5 | **Where control and debug access comes from:** each control API call audits the caller's network origin. An optional `sdh.control.allowed-networks` refuses calls from elsewhere. A debug grant (DA5) and a tier 0x export name the debugger's and the recipient's location and the basis for any crossing. | A network origin isn't a country. The buyer's identity provider enforces location (conditional access by location), and the product records what it sees, for the buyer's review. |
| B6 | **A location report:** `compliance --locations`, and a part of the support bundle, listing every destination with its location, its kind of data, and whether it was found or declared | The input to the buyer's PIA, TIA, or the public body head's approval. |
| B7 | **Documents:** this document's buyer-facing part, the shared-responsibility rows (who decides the boundary, who holds each store in it, who assesses crossings), install-runbook steps for choosing regions and recovery regions, onboarding steps for producers and readers outside the boundary, and the vendor's own support locations | VENDOR-COMMITMENTS.md says where the vendor's support staff work, and from where a managed service is run. |
| B8 | **Tests:** unit tests of the check against found and declared locations; the sandbox with SeaweedFS's region and a declared collector; the AWS PoC in one region with a recovery region inside and outside a boundary | The AWS check needs `s3:GetBucketLocation` and `kms:DescribeKey` for the stages' roles. |

## 4. Open questions for counsel and the product owner

1. **Answered 2026-12-20:** the first release is sold in the United States and Canada; §2 is cut to them.
2. Whether a pipeline serving several provinces or states needs one boundary for all of them, or one
   pipeline for each.
3. Whether pseudonymous telemetry (item IDs, producer names) leaving the boundary needs a basis, or whether it
   must stay inside (an in-boundary collector).
4. Where the vendor's support and managed service staff work, and the basis for their access from there.

## 5. Later markets

Not in the first release. Kept so B1–B8 stay general enough for them; to be confirmed by counsel before the
product is sold there.

| Jurisdiction | Law | What it asks about location |
|---|---|---|
| European Union | GDPR Chapter V (Arts. 44–49) | A transfer outside the EEA needs adequacy, standard contractual clauses or binding corporate rules, plus a transfer impact assessment. Remote access from outside the EEA counts as a transfer (EDPB). Pseudonymous IDs are still personal data. |
| European Union | EHDS (Regulation (EU) 2025/327) | Rules on storing and processing health data for secondary use within the Union, and member states may keep or add localisation for primary use. Which articles apply to this pipeline is open (ACCESS-LOG.md, question 4). |
| France | Code de la santé publique L.1111-8; HDS certification (2024 referential) | Health data hosted by a certified host, in the EEA. |
| Germany | SGB V § 393 | Cloud processing of health data in Germany, the EU or an adequate country, with a C5 attestation. |
| United Kingdom | UK GDPR; the NHS Data Security and Protection Toolkit | Transfers under the IDTA or an adequacy regulation; NHS contracts commonly require UK or EEA hosting. |
| Australia | My Health Records Act 2012 s. 77 | Records for the My Health Record system held, and handled, in Australia only. |

## 6. Reviewed against the code (2026-12-29)

Asked for by the user, who agreed the choices and the order below the same day.

### 6.1 Where §3 doesn't fit the product as it is

| Part | What §3 says | What the code does |
|---|---|---|
| B1 | required under a jurisdiction that needs one | `sdh.compliance.jurisdictions` takes `ontario-phipa`, `eu-ehds`, `hipaa` and `eu-gdpr`. §2 finds no localisation rule in PHIPA or HIPAA, the GDPR asks for a basis rather than a place, and what the EHDS asks is open (§5). No value stands for Nova Scotia |
| B1 | unset: the `hipaa` profile reports a warning | the profile has no warnings: a finding refuses the start or is waived |
| B1 | the same for every stage, kept in the settings ledger | the ledger keeps each stage's own settings, as hashes, and compares them with that stage's last start only. Nothing compares stages |
| B2 | a key's region from its ARN | the reference settings name keys by alias, which has no region. `kms:DescribeKey` gives the ARN, and a multi-Region key's replicas |
| B2 | on each health check | the profile runs once, at start; a table's store is asked as the table is opened |
| B2 | `locations`, host to location | an environment variable's name can't carry a host's dots, so a map keyed by host fails there; a list of `host=location` doesn't |
| B4 | replica buckets checked | S3 tells a bucket's replicas only with `s3:GetReplicationConfiguration`, which B8 leaves out. The database's backups and their copies can't be seen: they must be declared |
| B5 | each call audits its network origin | none is recorded. On Kubernetes, Spring Boot 4.1.2 turns on Tomcat's `RemoteIpValve` unless `server.forward-headers-strategy` is set, and we don't set it: the caller's address is then taken from `X-Forwarded-For` when the peer has a private address, which any pod has. An origin recorded or refused on that could be forged (read in the library, not tried). An operator's CLI call has no network origin |
| B6 | a location report | `compliance` evaluates the settings again when asked, so it shows nothing found by asking a store. What a start finds must be kept |
| all | every destination | gold's readers (`connector-queue-reader`) don't run the profile. Where they run is the buyer's to declare |

### 6.2 Choices (agreed 2026-12-29)

| # | Choice | Decided |
|---|---|---|
| R1 | What a location is | a cloud region or a country code. The product carries the list of regions and their countries, so `CA` allows `ca-central-1` and `ca-west-1`; a region not in the list must be declared |
| R2 | A destination with no known location, once a boundary is set | refuses the start, as one outside it does, unless declared or waived with a reason |
| R3 | No boundary set | never refuses; `compliance` says "not set", and the start audits it |
| R4 | A location that changes while a stage runs (an access point's routes, a key's or bucket's new replica) | asked again daily; an audit event and an alert, never a stop |
| R5 | A caller's origin | the connection's own address, with `X-Forwarded-For` read only from proxies the operator names |
| R6 | A debug grant's or tier 0x export's location | must be stated once a boundary is set; recorded as stated, not proved |

Kept from SOAK-TESTS.md §4, for counsel to confirm: one boundary a pipeline, and telemetry leaves it only as a
named crossing.

### 6.3 Build order

| Step | What | Parts |
|---|---|---|
| DB1, **built 2026-12-29** (DESIGN.md (ll)) | the settings, the region list, declared locations and named crossings, and the check on what the settings alone tell; a caution in the recovery guidance, which now says "another region" and nothing of borders | B1, B3, half of B2, B4's text |
| DB2, **built 2026-12-29** (DESIGN.md (lm)) | asking the provider: buckets, access points, keys, replicas; the daily check and alert | rest of B2, B4 |
| DB3, **built 2026-12-29** (DESIGN.md (ln)) | the location report (CLI, control API, support bundle), and stages with different boundaries found | B6, rest of B1 |
| DB4, **built 2026-12-29** (DESIGN.md (lo)) | callers' origin, allowed networks, a grant's and an export's location | B5 |
| DB5, **written 2026-12-29** (DESIGN.md (lp)) | the buyer's guide, shared responsibilities, install and onboarding steps | B7 |

**As built, DB1:** two checks. `data-location` refuses a destination with no known location, and can be waived (R2).
`data-boundary` refuses one outside, and can't: a named crossing is the way, since a waiver would let every destination
pass. Both apply under every profile, `none` included. `cluster` stands for where the stage itself runs, and must be
declared. How to set it: CONFIGURATION.md §1.1.

**As built, DB2:** the provider is asked once the settings alone pass, before the stage opens anything. S3's `HeadBucket`
tells a bucket's region, even of a bucket the stage may not read, so `s3:GetBucketLocation` isn't needed;
`s3:GetReplicationConfiguration` and `kms:DescribeKey` are. A destination the provider won't tell of is refused, waived
or declared (R2). The daily check audits and alerts, and never stops a stage (R4), but the next start is refused, so a
stage that scales can't add pods until it is settled. Azure can't be asked: a storage account's region and second copy
are the management plane's to tell.

**As built, DB3:** a command of its own, `locations` (`GET /locations`), not an option of `compliance`: `compliance` is
about one process's settings, the report about the whole pipeline. Each process keeps its part in the shared control
schema, so any stage answers for all, with what the provider told each. Stages whose boundaries differ are audited and
alerted, never stopped, since a boundary is set at one stage after another. The report ends with what the product can't
see. A stage may write any stage's part, as with the other shared tables: the audit journal, not the report, is the
evidence.

Each step brings its unit tests and a sandbox check. On AWS, one run in the existing region is enough for the refusal:
a boundary of `CA` must refuse the PoC's `us-east-2` buckets and keys, and `US` must accept them. A Multi-Region Access
Point needs a second region, and is left out unless a buyer plans to use one.

**As built, DB4:** each control API call audits `client.address`: the connection's own, or what a proxy named in
`sdh.control.trusted-proxies` saw. A caller's own `X-Forwarded-For` is never believed; before this it would have been
on Kubernetes, though nothing used it (§6.1, since shown by a test). `sdh.control.allowed-networks`, off unless set,
refuses calls from elsewhere. With a boundary set, a debug grant needs `granteeLocation` and a tier 0x export
`recipientLocation`, in the API and the CLI alike; one outside the boundary needs `locationBasis` too. Both are in the
audit, and the grant's approver sees them before deciding. They are what the request says: nothing proves where a
person is, and a break-glass result or an `export` asks for none.

**As written, DB5:** the guide is a document of its own (D27), so this one stays the draft for counsel. The steps are in
ENVIRONMENT-SETUP.md, INSTALL-AWS.md and INTAKE-ONBOARDING.md, and the recurring duties in HIPAA-OPERATIONS.md §1.1.
Where the vendor's people work from isn't answered: VENDOR-COMMITMENTS.md V15 asks it, and the two draft agreements
have a place for it.
