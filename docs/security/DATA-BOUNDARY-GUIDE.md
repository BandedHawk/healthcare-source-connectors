# Keeping a pipeline's data inside a boundary: the buyer's guide

For the buyer's privacy official, who decides where the pipeline's data may be; the platform administrator, who
builds inside that boundary and sets it; and the security official, who checks that it holds. It is document D27.

A **data boundary** is the list of countries or cloud regions a pipeline's data may be held in, handled in and seen
from. You decide it, from your law, contracts and policy. Once you set it, the product refuses to start a stage whose
data would go outside it, tells you when that changes, and reports where everything is.

**This is not legal advice.** The product knows no country's rules, and doesn't choose a boundary for you. A draft list
of the United States' and Canada's rules for your counsel to start from is [DATA-BOUNDARY.md](DATA-BOUNDARY.md) §2.

**What has been tried.** The checks, the report and the alerts have run on the vendor's sandbox. A stage's own check
has asked AWS about real buckets and keys, from a workstation. No customer has set a boundary yet, and no stage has
run with one in a cloud cluster ([KNOWN-GAPS.md](KNOWN-GAPS.md) §5).

1. [In short](#1-in-short)
2. [Who does what](#2-who-does-what)
3. [Decide the boundary](#3-decide-the-boundary)
4. [List every place the data goes](#4-list-every-place-the-data-goes)
5. [Set it](#5-set-it)
6. [Check it](#6-check-it)
7. [What may be outside: crossings](#7-what-may-be-outside-crossings)
8. [People who see the data](#8-people-who-see-the-data)
9. [Producers and readers outside the boundary](#9-producers-and-readers-outside-the-boundary)
10. [Keeping it](#10-keeping-it)

## 1. In short

1. The privacy official decides the boundary, with counsel, and signs it (§3).
2. The platform administrator lists every place the data goes, copies included, and picks regions inside (§4).
3. The same settings go on every stage (§5). A stage with something outside, or somewhere unknown, doesn't start.
4. The location report is read, completed by hand with what the product can't see, and filed (§6).
5. Anything that must be outside is assessed first, then named as a crossing (§7).
6. Alerts are answered, and the report is read again each quarter and after each change (§10).

**With no boundary set, the product checks nothing about location.** Each start says so in the audit, and so does
`GET /compliance`. If you need no boundary, record that decision too.

## 2. Who does what

| What | Buyer | Product | Vendor |
|---|---|---|---|
| Which law, contracts and policy apply | privacy official, with counsel | nothing | nothing |
| The boundary | privacy official decides and signs | refuses a stage outside it | nothing |
| Regions for the cluster, stores, keys and database, and for recovery | platform administrator, inside the boundary | asks AWS and Google Cloud where buckets and AWS keys, and their copies, are | nothing |
| Places the product can't ask about | platform administrator declares them, truthfully | takes the declaration as given, and marks it `declared` in the report | nothing |
| Copies the product can't see (§4) | platform administrator lists and checks them | lists what kinds it can't see | nothing |
| Whether something may be outside | privacy official assesses it, and keeps the assessment | requires a reference to it; audits it at every start | nothing |
| Where staff sign in from | identity provider's administrator, by conditional access | audits each control API call's network address; can refuse other networks | nothing |
| Where the vendor's engineers work from | agrees it in the contract | requires it stated for each debug grant and tier 0x export | says where, and keeps to it ([VENDOR-COMMITMENTS.md](VENDOR-COMMITMENTS.md) V15, open) |
| Producers and applications that read gold | their owners, with the privacy official | nothing: it can't see where they are | nothing |
| Alerts, and what follows from them | operator, then the privacy official | raises them | nothing |
| Telling people or a regulator, if data left | privacy official | the audit events | nothing |

This is for a pipeline you operate. Under a managed service the vendor builds and runs it, and that service's
agreement says which of these are the vendor's; the decision and the assessments stay yours.

## 3. Decide the boundary

**Collect what binds you:** the law of each place whose people are in the data; your contracts with payers, programs
and government bodies, which are often stricter than the law; your data sharing agreements; your own policy.

**Then answer, in writing:**

| Question | Why it matters |
|---|---|
| Which countries may hold the data? Is a country enough, or must it be certain regions? | `CA` allows every Canadian region of AWS, Azure and Google Cloud; `ca-central-1` allows that region alone |
| May people outside look at it, even if it never moves? | some rules count that as a disclosure or transfer (§8) |
| May records of the work, with no patient's details but with item IDs, leave? | your monitoring service may be elsewhere (§7) |
| Where may the recovery copy be? | a copy is held there whether or not you ever use it |
| Does one pipeline carry data under different rules? | a pipeline has one boundary: use the strictest, or a pipeline for each |

**Record** the boundary, the reasons, who decided, the date, and when it will be looked at again. Its reference goes in
the change record of §5.

## 4. List every place the data goes

Start with this list, and fill in the country or region of each. The report of §6 will check the first group; **the
second only you can.**

**The product checks these:**

| Place | How its location is known |
|---|---|
| Each bucket: intake, bronze, silver, gold, the audit archive | AWS and Google Cloud are asked, about replica buckets too. An Azure account, or a store you run yourself, is declared |
| Each key in the KMS | AWS is asked, about a multi-Region key's replicas too. A Google Cloud key's name tells it. A Vault, or an Azure key, is told by its host name or declared |
| The database and the broker | from an AWS, Azure or Google Cloud host name, or declared |
| The stages themselves | always declared, as `cluster` |
| The telemetry collector and the identity provider | from the host name, or declared; a service in the cluster is where the cluster is |
| A source the landing node reads: SFTP, SMB, a bucket, a queue | as for a bucket, or declared |

**The product can't see these.** Write down where each is, and how you know:

| Place | Look at |
|---|---|
| The database's backups, snapshots and their copies | the managed service's cross-region backup setting; for backups you make, the bucket they go to |
| A second copy the provider makes | whether an Azure storage account is geo-redundant |
| A replica bucket's own replicas | the replication rules of the replica |
| A Vault's replicas and snapshots; a KMS key's external key store | your Vault or key team |
| Where the collector sends on what it is given: logs, metrics, audit events, a SIEM | the collector's exporters, and each back end's own region |
| Container logs, flow logs and the cluster's audit log | your platform's logging |
| The share behind a mounted directory intake | whoever runs the share |
| Applications that read gold, and what they copy | each application's owner (§9) |
| Operators' and debuggers' machines | §8 |

**Choose the recovery region inside the boundary** (HIPAA-OPERATIONS.md §7). On AWS, `ca-central-1` with `ca-west-1`
stays in Canada, and `us-east-2` with `us-west-2` in the United States.

## 5. Set it

**The rights first.** The stages ask AWS with their own roles, so each needs `s3:GetReplicationConfiguration` on its
buckets and `kms:DescribeKey` on its keys. The reference Terraform grants both. On Google Cloud, each needs
`storage.buckets.get` (CONFIGURATION.md §1.1).

**Then the settings, the same for all four stages.** In each of `landing-`, `splitter-`, `convert-` and
`transform-application.yml` of `deploy/reference/`, put this in place of the line `compliance: { profile: hipaa }`,
with your own values. Each stage's control API reads its stage's file, so it has them too.

<!-- DataBoundaryGuideTest puts this block in the reference settings, and checks that every stage passes with it. -->
```yaml
  compliance:
    profile: hipaa
    boundary: [CA]
    locations:
      - cluster=ca-central-1            # where the stages run, and the services in their cluster
      - idp.example.org=ca-central-1    # the identity provider's host
```

This example is a pipeline in AWS's `ca-central-1`, with RDS and MSK, whose host names tell their region. Add a line for
every other host that isn't in the cluster: `*.db.example.ca=ca-central-1` covers all hosts under a name. Every setting
and its exact rules: [CONFIGURATION.md](CONFIGURATION.md) §1.1.

**A declaration is your word.** The product can't check it, and shows it as `declared`. Get each from whoever runs that
service, and record from whom.

**On a pipeline already running,** follow UPGRADES.md §3.5, one stage at a time, on the test environment first. While
only some stages have the boundary, the stages audit that they differ; after an hour, that is an alert.

**If a stage doesn't start,** its log and its `compliance.refused` audit event name each setting at fault, never its
value:

| It says | It means | Do |
|---|---|---|
| `data-boundary` | something is outside | move it inside, or, once allowed, name it as a crossing (§7). It can't be waived |
| `data-location` | the location isn't known, or your declaration differs from what the settings or the provider tell | find out, then declare or correct it; or grant the missing right. Waive it only with the privacy official's agreement |

## 6. Check it

1. **Each stage starts,** and audits `compliance.boundary` with your boundary.
2. **It refuses what it should.** On the **test** environment, set one stage's boundary to a country you don't use. It
   must not start, and must name its settings. Put it back.
3. **Read the location report:** `GET /api/v1/locations` at any stage's control API, or `locations` on its CLI
   (permission `pipeline.view`). One answer covers the whole pipeline. Check that:
   - `missing` is empty, and `sameBoundary` is true;
   - each destination is `inside`, or a `crossing` you allowed;
   - each location that is `declared` matches your list from §4.
4. **Complete it by hand** with the second table of §4. The report's `notSeen` lists the main kinds.
5. **File both,** dated, with the risk analysis and any privacy impact or transfer assessment. The report names hosts,
   buckets and keys: it holds nothing about patients, but keep it as confidential.

The privacy official signs that the two together match the decision of §3. The report is what the stages last
recorded, not evidence against someone who can write to the database; the audit journal is the evidence.

## 7. What may be outside: crossings

Some things can't be inside: a monitoring service in another country, say. Each is a **crossing**. Before it starts:

1. **Assess it.** What goes there, in what form, who can see it, for how long, under what contract, and what your law
   asks. A privacy impact or transfer assessment is the usual record.
2. **Reduce it.** Can it be inside after all? Can it carry less?
3. **The privacy official allows it,** in writing, with a reference.
4. **Name it** in the same four files, under `compliance`:

```yaml
    crossings:
      - { destination: otlp.vendor.example, location: US, data: pseudonymous, basis: PIA-2027-014 }
```

`data` is what goes there: `phi`; `pseudonymous`, for records of the work that carry item IDs, as telemetry does; or
`none`. `basis` is your reference, never an explanation. The crossing holds for that destination in that location only,
and is audited at every start.

**Review each crossing** when its contract or assessment ends, and at least once a year. Remove the setting when it is
no longer needed.

## 8. People who see the data

Someone reading a record from another country may be a disclosure there, though nothing is stored there.

- **Where people sign in from is the identity provider's to enforce.** Set conditional access by location for the
  control API's application, and for anyone who can open a shell in the cluster.
- **The control API records each call's network address,** and can refuse calls from networks you don't list
  (`sdh.control.allowed-networks`). Behind an ingress, name it in `sdh.control.trusted-proxies`, or every call shows the
  ingress's address ([CONTROL-API-DEPLOYMENT.md](CONTROL-API-DEPLOYMENT.md) §2.4). A network isn't a country.
- **A debug grant and a tier 0x export must say where the person is,** once a boundary is set, and what allows it if
  that is outside. The approver sees it before deciding, and should check it. It is recorded as stated; nothing proves
  it.
- **An `export`, a patient lookup and a break-glass restore ask for no location.** They are for your own staff: cover
  them by conditional access and your remote work policy.
- **The vendor's engineers:** before any debug access or tier 0x export, agree in the contract where they work from
  ([SUPPORT-AND-DEBUG-ROLES.md](SUPPORT-AND-DEBUG-ROLES.md) §4). A support bundle holds no PHI, but it does name your
  hosts, buckets and keys.

## 9. Producers and readers outside the boundary

The product doesn't know where a producer that pushes to it is, or an application that reads gold. For each:

- **A producer** sends you its own data, which is usually its decision. What you send back is yours: receipts, results
  and failure reports. If it is outside the boundary, assess them as in §7 before turning them on
  ([INTAKE-ONBOARDING.md](INTAKE-ONBOARDING.md) §1).
- **A source the landing node reads** is a destination like any other: declare it, or name it as a crossing.
- **An application that reads gold** takes PHI wherever it runs and wherever it writes, your FHIR server included.
  Record both with its approval, before granting its access. Nothing in the product checks them.

## 10. Keeping it

| When | What | Who |
|---|---|---|
| `SdhDataOutsideBoundary` | a bucket, a key or a copy is outside now. Find it in `compliance.location_changed`, and have it removed or allowed. **The stage keeps running, but no new pod of it starts**, so settle it soon. Data may already have left: the privacy official decides what follows | operator, then the privacy official |
| `SdhDataLocationUnknown` | the provider hasn't answered for three hours: usually a right taken away | operator |
| `SdhDataBoundariesDiffer` | the stages have had different boundaries for an hour | operator |
| Before a new region, store, key replica, collector back end, producer or reader | check it against the boundary, and update the list of §4 | whoever asks for the change, with the platform administrator |
| Each quarter | read the report again, check the second list of §4, and file both | platform administrator, reviewed by the security official |
| Each year, and when a law, contract or crossing changes | review the boundary and each crossing | privacy official |

The provider is asked at each start, and once a day while a stage runs: a copy added this morning may not be noticed
until tomorrow. To stop it being made at all, deny the other regions in the cloud account itself, by an organisation
policy (ENVIRONMENT-SETUP.md §1, step 1).

**To change the boundary,** decide it again (§3). Widening it is a setting (§5). To narrow it, move the data first: the
stages won't start while anything is outside. Then check that the old place holds no copies, backups or noncurrent
versions (RETENTION.md).

## Sources

| Statement | Source |
|---|---|
| The settings, what is asked of each provider, and the rights | CONFIGURATION.md §1.1; `DataBoundary`, `ProviderLocations`, `CloudRegions` |
| The example passes on every stage | `DataBoundaryGuideTest` |
| The daily check, and that a running stage isn't stopped | `LocationWatch`; DATA-BOUNDARY.md §6.3 |
| The report and what it can't see | `SupportCommands`, `LocationLedger` |
| The alerts and their times | `deploy/reference/prometheus-rules.yaml` |
| Callers' addresses, and stated locations | `CallOrigin`, `StatedLocation`; CONTROL-API-DEPLOYMENT.md §2.4 |
