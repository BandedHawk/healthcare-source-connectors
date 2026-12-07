# Maintaining transformation provenance

A guide for those who keep the product's transformation provenance working after it ships: what they owe the
readers of its FHIR output, and what to do at each release, set change, key change and standards release. Written
2026-12-06 at the user's request, from the decisions in TRANSFORM-PROVENANCE.md §7. The transform stage adds
provenance from 2026-12-06 (TRANSFORM-PROVENANCE.md §9); the extensions' definitions and their package are in
healthcare-data-transformer's `fhir-package/` (0.1.0), packed and signed with each release
(`com.smiledigitalhealth.sdh-<version>.tgz`). The hosted content's source and its tooling are built
(`provenance-site/`, `scripts/provenance-site.py`, 2026-12-06), and so is the host (S3 and CloudFront,
`deploy/aws/provenance-site.sh`), but nothing real is hosted yet, and the host answers only at its CloudFront
address until `/fhir/` is agreed with the corporate site's owners (KNOWN-GAPS §5). The duties start with the first release that adds it.

**A guide, not a runbook:** it says what is owed and what happens at each event; the commands, checks, undo and
escalation for each are in [PROVENANCE-RUNBOOKS.md](PROVENANCE-RUNBOOKS.md): release publishing (R1), set-signing key
changes (R2), a failed hosted-content check (R3) and a standards set version (R4), rehearsed locally and on the host
2026-12-06; the vault, Cloudflare and registry steps wait on a real or rehearsal release (TRANSFORM-PROVENANCE.md §7.2).

**For:** the vendor's standards implementation team (not yet hired; engineering until then), engineering and
release, and product management with the security official (§1); and, in §7, a buyer's operators who deploy WSTL
sets and sign their own.

## 1. What there is to maintain, and whose it is

Every FHIR R4 Bundle the transform stage makes carries a Device (the transformer and the set), the operating
Organization and a Provenance (TRANSFORM-PROVENANCE.md §2). A reader holding such a Bundle, possibly years later,
needs to validate it and may want to know what made it. That rests on:

| What | Where it lives | Whose |
|---|---|---|
| The three extension definitions and their package (`com.smiledigitalhealth.sdh`) | in the release; hosted under the base (§3); on the FHIR package registry | the standards implementation team |
| The vendor's set-signing public keys, current and retired | in the release; hosted under the base (§3) | release (the key's custodian), published by the standards implementation team |
| A page for each transformer release and each standards set version | hosted under the base (§3) | release writes the release page; the standards implementation team the set pages |
| The stage's provenance code (Device, Organization, Provenance, reprocess handling) | healthcare-data-transformer, transform stage | engineering |
| Each standards set's `sourceFormat` and `provenanceProfile`, and its authorship mapping | the set's `wstl-set.json` and mapping (mapping repository) | the standards implementation team |
| Watching the standards and the triggers for later work | TRANSFORM-PROVENANCE.md §7.2 | as that table says |
| A buyer's Organization settings, its own sets' manifests and its reviewers' public keys | the buyer's pipeline and its readers | the buyer (§7) |

The base is `https://www.smiledigitalhealth.com/fhir/sdh` (TRANSFORM-PROVENANCE.md §7.1), under the corporate
site's `/fhir/` path, still to be agreed with the site's owners (routing through its Cloudflare, the path reserved
for good); until the first output reaches a buyer it may change, and this guide changes with it.

## 2. The obligations

These hold for as long as any output naming them may be kept, which for health records is decades: in practice,
for good.

1. **Never break a URL.** A definition that changes in a way some earlier output would fail is a new extension at
   a new URL; the old one stays, `status` `retired`, naming its successor (TRANSFORM-PROVENANCE.md §7.1). Only a
   change every earlier output still meets keeps the URL, with a raised version.
2. **Never remove anything published:** no definition, package version, public key or version page. A URL that
   stops resolving makes old outputs unverifiable for readers who didn't keep the package. Moving the hosting is
   allowed; the URLs stay the same, or redirect permanently.
3. **The release and the hosted copy are the same.** Everything hosted is published from the release's own signed
   artefacts, never edited by hand on the site, so a reader can check one against the other. A hosted file that
   differs from the release is an incident (HIPAA-OPERATIONS.md §6): someone has changed what readers trust.
4. **No PHI and nothing private, ever.** The pages describe software, mappings and keys. No example output made
   from real documents, no buyer's name or data, no internal host names, no private key. Examples come from the
   synthetic cases the sets are tested on.
5. **Two people for every change.** A definition, a key's status or a version page is changed by one person and
   reviewed by another, as a WSTL set is (UPGRADES.md §3.4); a key's status only by its custodian.
6. **Say what changed for readers.** A release whose output differs for the same input (a set change, a change to
   what the stage adds) says so on its page and in its release notes, so buyers can decide whether to reprocess.

## 3. The web content

All under the base, served over HTTPS, readable without signing in. Its source is `provenance-site/` in
healthcare-source-connectors, append-only and changed only through `scripts/provenance-site.py`, which renders the
site (`build`), with `routes.json` saying what each path serves, and checks the hosted copy (`check`); its README has
the details:

| Path | Content | Changes when |
|---|---|---|
| `/StructureDefinition/<id>`, `/CodeSystem/<id>`, `/ValueSet/<id>` | each definition, from the highest package holding it: JSON to `Accept: application/fhir+json` or `application/json` or `?_format=json`, a page to a browser | a definition's version is raised, or it is retired |
| `/package.tgz`, `/<version>/package.tgz`, `/<version>/package.tgz.sig`, `/<version>/package.tgz.sigstore.json` | the current package, and every package as signed with its signature (verified with the release's public key, `cosign.pub`, given with the release) and the FHIR package registry's form of it (a Sigstore bundle the feed links, checked by the registry against the release key its `package-feeds.json` lists) | each package version |
| `/keys/` | the vendor's set-signing public keys, one PEM each at `/keys/sha256-<hex>.pem`, `<hex>` the SHA-256 of the key's SPKI that the Device's identifier carries (TRANSFORM-PROVENANCE.md §2.2); a page and `/keys/index.json` giving each key's status (`active`, `retired`, `revoked`) and the dates it took effect | a key is added, retired or revoked |
| `/releases/<version>/` | a page for each transformer release, and its record as `release.json`: the Device's transform-stage `version` for it (`<version>@<build time>`; a reader takes the part before `@`), the FHIR package, its images' digests, what changed in the output, a link to its release notes | each release |
| `/sets/<name>/<version>/` | a page for each standards set version, and its record as `set.json`: its digest, its signer's key digest, what it reads and makes, its `sourceFormat` and `provenanceProfile`, and what changed in the mapping since the version before | each standards set version |

A reader starts from what the Device holds: the build and the set's `name@version` lead to their pages, the key's
digest to the key, the set's signature with that key to proof that the vendor signed the set. A kit-made set's key
isn't here (§7). The convert stage's version in the Device is covered by the release page of the release it came
in. The settings digest is the buyer's own and has no page.

**The check** (built 2026-12-06): `provenance-site.py check` fetches every path the source gives, each variant
with its own `Accept` and each definition again with `?_format=json`, and compares each response with the source,
byte for byte, and its content type; it names each path that is missing, unreachable, different or served as the
wrong type, and exits 1. `--at` fetches from another address (a staging host) for the same paths. Run at each
release and on a schedule; a failure is item 3 of §2, handled as PROVENANCE-RUNBOOKS.md R3 says. The schedule
belongs in the vendor's CI; until it exists, an hourly Lambda on the host's account runs the check against the
digests of the build last deployed and alarms on a failure (PROVENANCE-RUNBOOKS.md, Gaps 5).

## 4. At each release

Part of the release checklist, after `sign-release.sh` and before the release is announced:

1. **Definitions.** If any changed, classify each change: one every earlier output meets (wording, an optional
   part, a loosened rule) raises its `version` and the package's minor or patch version; any other is a new
   extension at a new URL and a new major package version, the old one retired (§2, item 1). The package's check,
   `FhirPackageCompatibilityTest` in the transformer's build, compares it with the last release and refuses a
   breaking change under an existing URL (TRANSFORM-PROVENANCE.md §9). **Before** `sign-release.sh`, copy
   `fhir-package/package/` to `fhir-package/released/<version>/package/` in the transformer and commit it with
   the release (a new package version only: a recorded one is never changed); `sign-release.sh` refuses a release
   whose package isn't recorded so, since the next release's check compares with it. After it, record the signed
   package for hosting (`provenance-site.py record-package`, which `sign-release.sh` prints), and publish it with
   the release, under the base and to the registry.
2. **Keys.** If the release is signed with a new set key, publish it before the release (§6;
   `provenance-site.py record-key`).
3. **Pages.** Record the release's page (`record-release`) and a page for each standards set version new in the
   release (§5; `record-set`), in one change reviewed by a second person with the package; then
   `build --publish`, publish the build to the host and commit `published.json`.
4. **Check** the hosted content as §3 describes (`provenance-site.py check`).
5. **Release notes** say whether the output changes for the same input, and so whether buyers should reprocess
   (STAGES.md §15.8.4; UPGRADES.md §3.4), and point to the pages.

## 5. When a standards set changes

In the mapping repository, besides what its README's "Adding an implementation" asks:

- **Raise its `version`.** The Device names the set by `name@version` and digest; two different sets must never
  share a version.
- **Keep `sourceFormat` and `provenanceProfile` right** for what it reads and makes (TRANSFORM-PROVENANCE.md §2.6,
  §2.8): `hl7ccda` and US Core Provenance for the US Core set; a set outside the US declares no PDex source format.
- **Keep authorship the source's** (the kit guide's section 7.8): never the vendor, the pipeline or a clock time.
- **Don't change how a first output's document identifier is derived** (TRANSFORM-PROVENANCE.md §3.7): the same
  C-CDA must keep giving the same `Bundle.identifier`, or a buyer reprocessing sees every document as new. A change
  that needs it is a decision for the standards implementation team, said on the set's page and in the release
  notes.
- **Write the set's page** (§3): what changed in the mapping, in words a reader can follow, with which baselines
  changed and why.

## 6. The vendor's set-signing keys

The set-signing key is a key of its own, never the release key that signs the images, tarballs and FHIR package:
`sign-release.sh` signs the standards sets with it (`SDH_SET_SIGNING_KEY`) and refuses one key for both. A
compromise of either leaves the other's signatures standing, and each is rotated on its own schedule
(PROVENANCE-RUNBOOKS.md R2). Each recorded key says so (`purpose`: `set-signing`, in `/keys/index.json`).
The release key isn't recorded here; the FHIR package registry lists it for the feed instead, and a new release
key is added there before a release is signed with it (PROVENANCE-RUNBOOKS.md, Gaps 2).

- **A new key** is published under `/keys/` as `active`, and given with the release, before any set it signs is
  released, so buyers can add it to `sdh.transform.wstl-signers` beside the old one (DESIGN.md (fz)).
- **A retired key** stays published as `retired`, with the date from which nothing new is signed with it. Outputs
  made with sets it signed stay checkable.
- **A compromised key** is marked `revoked`, with the date from which its signatures aren't to be trusted, and the
  standards sets it signed are released again as new set versions, signed with a new key (a set version is
  signed by one key for good). Buyers are told at once (VENDOR-COMMITMENTS.md and the release notes). The key
  stays published, revoked: a reader must still be able to see what it was.
- **Never reuse** a key, or delete one.

## 7. For a buyer's operators

What a pipeline's operators do for the provenance its outputs carry. Distribution READMEs point here.

- **The Organization settings** (`sdh.transform.provenance.organization.name` and `.identifier`) name the operating
  organization as the agent of every output. Keep them accurate; a change applies to new outputs only, so record
  when and why it was made (the change is audited as any configuration change, UPGRADES.md §3.5).
- **Provenance is on by default.** Under the `hipaa` profile turning it off is refused unless waived and recorded
  (TRANSFORM-PROVENANCE.md §7).
- **Standards sets:** accept only the vendor's key for them (WSTL-SET-KIT.md §9). Take the key from the release;
  the hosted copy under `/keys/` lets you and your readers cross-check it.
- **Your own sets (kit-made, CSV):** your reviewers sign them, so the Device in their outputs carries your
  reviewers' signature, and your readers need your reviewers' public keys to check it. Give those keys to your
  readers yourself (with your data-sharing agreements, or on your own site); the vendor doesn't host them. Keep
  every retired key available for as long as the outputs it covers are kept, never reuse one, and tell your
  readers when one is revoked. Declare `sourceFormat` (`customtx` for CSV) and, if your profile has one,
  `provenanceProfile` in the set's manifest (the kit guide's section 7.8).
- **Validators and servers:** load the package `com.smiledigitalhealth.sdh` (it ships with each release, and from
  the registry), and keep older versions loadable: a retired extension still validates the outputs that use it.
- **Reprocessing:** a reprocess whose output changed carries a new Provenance naming the old, and a new document
  identifier with `replaces`; both outputs stay in gold, and which is final is the reader's decision
  (TRANSFORM-PROVENANCE.md §3, §4).

## 8. Keeping watch

TRANSFORM-PROVENANCE.md §7.2 lists what is watched, with its trigger and owner: the Basic Provenance guide and
later US Core, PDex, AU Core and HL7 Europe releases; output signing's triggers; the §4 limits when loading into a
FHIR server is built; provenance for outputs made before it shipped; and `target`'s cost, measured at 4.6% of the
stored output and to be measured again for a set with far more, smaller resources. The standards
implementation team reviews the list at each release and records each check there, with its date.
