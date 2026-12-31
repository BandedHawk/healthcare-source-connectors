# Security reference documents

The documents a customer needs to secure and operate a pipeline, beside the operating procedures in
[HIPAA-OPERATIONS.md](../HIPAA-OPERATIONS.md). The list, and what each must cover, is HIPAA.md §11.2; each is
written for a pipeline deployed from `deploy/reference/` with the `hipaa` compliance profile on, and names the code
and settings each statement comes from, so a reviewer can check it.

| # | Document | Status |
|---|---|---|
| D1 | [Reference network architecture](NETWORK.md) | written 2026-11-25; `NetworkGuideTest` checks it names every port setting and that its policies let in only the listeners |
| D2 | [Identity and access](IDENTITY.md) | written 2026-11-25; `IdentityGuideTest` checks it names every permission and control API operation |
| D3 | [Key management](KEYS.md) | written 2026-11-25; `KeyManagementGuideTest` checks it names every key setting |
| D4 | [Platform hardening baseline](HARDENING.md) | written 2026-11-25; `HardeningGuideTest` checks it names every JVM flag and that every kit Deployment has its pod settings |
| D5 | [Data flows and where PHI is](DATA-FLOWS.md) | written 2026-11-24 |
| D6 | [Security configuration guide](CONFIGURATION.md) | written 2026-11-25; `ConfigurationGuideTest` checks it names every compliance check |
| D7 | [Audit event catalogue](AUDIT-EVENTS.md) | written 2026-11-25; `AuditEventsCatalogueTest` checks it lists every event |
| D8 | Backup, restore and disaster recovery | in [HIPAA-OPERATIONS.md](../HIPAA-OPERATIONS.md) §7 |
| D13 | [Control API deployment and use](CONTROL-API-DEPLOYMENT.md) | written 2026-11-25; `ControlDeploymentGuideTest` checks it describes every control API setting |
| D15 | [Connecting an identity provider to the control API](IDENTITY-PROVIDER.md) | written 2026-11-26: Entra ID, Okta, Keycloak and Cognito, from their documentation; none tried yet |
| D16 | [Wiring observability](OBSERVABILITY.md) | written 2026-11-26: the stages' telemetry settings, the collector, back ends, metrics and alerts; Prometheus and LGTM tried |
| D17 | [Setting up the environment](ENVIRONMENT-SETUP.md) | written 2026-11-27: nine phases from an empty account to the first PHI, each with a gate; network guards, certificates, time, drift, the restore drill, the pen test with its scope, rules of engagement and retest; untried as a whole |
| D18 | [Onboarding a producer or a source](INTAKE-ONBOARDING.md) | **drafted** 2026-11-30, not yet followed with a real sender: the agreement and risk analysis first, a push producer's CA, subject, revocation and results key, a source's host key or account, the checks and the record, and offboarding |
| D19 | [Roles for support and debugging](SUPPORT-AND-DEBUG-ROLES.md) | written 2026-12-07: who holds which permission from routine support to a debug case, the groups, who is kept apart and how many people a case needs, the vendor's engineers as access-based support under a BAA (pending VENDOR-COMMITMENTS.md V1a), managed services, reviews and leavers; no case run yet |
| D20 | [Data fault runbook](../DATA-FAULT-RUNBOOK.md) | written 2026-12-08: a data fault worked from report to a verified fix in service, stage by stage and the transform stage in detail, through the debug tiers, with the HIPAA, HITECH and Part 2 rules behind each step; debug access tried on Testcontainers and the sandbox, no real case run yet |
| D21 | [Agreements for vendor debugging support](../agreements/README.md) | **draft** 2026-12-08, for counsel, not legal advice: the privacy official's tier 0x sign-off, a debugging-support schedule to the BAA for a buyer-operated pipeline, and the register a buyer keeps of which are in force; the runbooks cite them by kind and clause and hold no signed copy |
| D22 | [Chain of custody of the pipeline software](CHAIN-OF-CUSTODY.md) | written 2026-12-12: each link from source to deployment, its evidence (signatures, SBOMs, SLSA provenance at level 1, OpenVEX, the base's source), how to verify and require it, and the standards and rules it answers; the admission policy not yet tried |
| D23 | [Upstream corrections](../UPSTREAM-CORRECTIONS.md) | written 2026-12-13, for buyers' operators and their producers: what a producer is told of a failed document (receipts, results, the sealed failure report), exactly what they send back to correct it at each intake (`Replaces`, the `.sdh-replaces` marker, CSV, table appends, queue properties), what then happens to the failure, and the cases with no link; tried by the harness and the sandbox, not with a real producer |
| D24 | [Data boundary](DATA-BOUNDARY.md) | **draft** 2026-12-20, for counsel: the health statutes' location rules a buyer meets, and what the product owes (B1–B8); built 2026-12-29 (§6.3). For how a buyer sets one, D27 |
| D27 | [Keeping a pipeline's data inside a boundary: the buyer's guide](DATA-BOUNDARY-GUIDE.md) | written 2026-12-29: who decides and does what, deciding the boundary, every place the data goes and which the product can't see, setting it, checking it, crossings, people, producers and readers, and keeping it; `DataBoundaryGuideTest` checks its settings pass on every stage. Not yet followed by a customer |
| D28 | [Privacy for CSV feeds: the review](../CSV-PRIVACY.md) | **review** 2026-12-29: what works for a CSV feed, four mistakes that go unnoticed, and choices P1–P7, decided as recommended; CP1 (the set kit), CP2 (the header check at split) CP3 (patients no restriction can find) and CP4 (the guides, and a sandbox run of it all) done 2026-12-30 |
| D29 | [Observability: the review before the soak](../OBSERVABILITY-REVIEW.md) | reviewed 2026-12-30: what operators are told, and faults that raised no alert or one that cleared by itself; V1–V8 decided; OB1, the alerts, OB2, one trace a document, and OB3, security alerts and delivery, built; OB4, all of it tried on the sandbox, done; OB5, the soak's tools, built and tried for 90 minutes |
| D26 | [Runbook: security labels and the lockbox](../PRIVACY-RUNBOOK.md) | written 2026-12-22: setting both up, the routine checks, taking and withdrawing a person's restriction, overrides and their review, declaring a feed or facility, each alert, and recovery |
| D25 | [Security labels and restrictions: a buyer's options, by source format](PRIVACY-OPTIONS.md) | written 2026-12-22: what labels and the lockbox do, blocks set at the source, the options for C-CDA, CSV and the previews, CSV in detail, what a reader of gold sets, limits; to be reviewed with the CSV path once the privacy work is done |
| D9 | [Retention and destruction](RETENTION.md) | written 2026-11-25; `RetentionGuideTest` checks it names every retention setting, data and audit admin command, and erasure certificate claim |
| D12 | [Upgrades and patching](UPGRADES.md) | written 2026-11-25; `UpgradeGuideTest` checks it names every way a release is let in, that the kits' stage Deployments add a pod first, and that releases only add to their tables |
| D10 | [The clearinghouse question and Part 2](CLEARINGHOUSE-PART2.md) | **draft** 2026-11-25: open questions C1–C5, P1–P3 for counsel and the product owner (§5 there) |
| D14 | [Payer data exchange: CARIN Blue Button, CARIN Digital Insurance Card and the CMS APIs](PAYER-DATA-EXCHANGE.md) | **draft** 2026-11-25: open questions Q1–Q6 and V11–V13 for counsel and the product owner (§8 there) |
| D11 | [The vendor's security commitments](VENDOR-COMMITMENTS.md) | **draft** 2026-11-25: open questions V1–V10 for the product owner and counsel (§4 there) |

**Internal:** [KNOWN-GAPS.md](KNOWN-GAPS.md) gathers every gap these documents found, by what each waits on:
review of legal standing and the vendor's commitments, the production build pipeline (the project is a PoC,
outside the standard process and its static and dynamic scans), the managed service agreements, product work, or
tests. The documents are written for a customer that operates the product; the vendor will also offer managed
services using this pipeline, under separate agreements, and these documents are meant to shape that offering and
its customer documentation as well.
