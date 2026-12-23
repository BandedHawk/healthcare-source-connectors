# Data boundary: where a pipeline's data may be held and seen

**Draft, 2026-12-20. Nothing in it is built.** This is not legal advice: the statutes below are listed so the
product can be designed for them. Each must be confirmed by counsel for the buyers it is sold to, as the
agreements in [../agreements/](../agreements/README.md) are.

## 1. The gap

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
| Canada, federal | PIPEDA | No localisation. The organisation stays accountable for what it transfers for processing, and gives it comparable protection by contract (Schedule 1, 4.1.3); consent (4.3); safeguards to the sensitivity (4.7); openness about processing outside Canada. Applies to commercial activity, and to information crossing a provincial or national border; Ontario's custodians are exempt only for what they collect, use and disclose **within Ontario** (SOR/2005-399). A buyer that isn't a custodian may be under it inside Ontario too. **For counsel:** read from search results and the regulator's guidance on 2026-12-23, not from the Act (its site refuses automated readers) |
| Canada, other provinces and territories | Alberta HIA, Saskatchewan HIPA, Manitoba PHIA, New Brunswick PHIPAA, Newfoundland and Labrador PHIA, PEI HIA, and the territories' acts, with each province's public sector act for health authorities | To check: their rules on disclosure outside the province, and whether any requires storage in Canada for public bodies or their service providers. |
| United States, states | State health privacy and insurance laws, and state agencies' own policies | To check, for each state a buyer serves: residency is usually set by the agency's or plan's contract, not by statute. |

So the buyer must, for each pipeline:

1. **Decide its boundary:** the countries or regions the data may be held in, processed in and seen from.
2. **Keep every store, key and copy inside it:** buckets, database, broker, catalog, KMS or Vault, backups and the
   disaster recovery region, the audit archive, and log and telemetry back ends.
3. **Assess every flow that crosses it:** support access, a tier 0x export, an exporter to a SaaS back end, a
   producer or a reader outside it. Each needs a lawful basis (a transfer mechanism, a PIA, the head's
   approval, a contract term), recorded before the flow starts.
4. **Hold its producers and readers to it:** a producer outside the boundary receiving failure reports and results,
   and the buyer's FHIR loader writing gold to a server, are disclosures.

## 3. What the product must provide (B1–B8, not built)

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
