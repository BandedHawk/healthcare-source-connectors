# The hosted provenance content's source

What is served under the FHIR package's canonical base, `https://www.smiledigitalhealth.com/fhir/sdh`
(TRANSFORM-PROVENANCE.md §7.1; PROVENANCE-MAINTENANCE.md §3): the extensions' definitions, every package version,
the vendor's set-signing public keys, and a page for each transformer release and each standards set version.
`scripts/provenance-site.py` records into this folder, renders the site from it and checks the hosted copy against
it. Nothing is recorded yet: the first release records the package 0.1.0.

**Rules** (PROVENANCE-MAINTENANCE.md §2):
- **Append only.** Nothing here is removed or changed once published. `build` refuses a source that drops a path
  in `published.json` or changes a package, key, release record or set record. Pages rendered from them may be
  reworded, since the records stay the same.
- **Only through the script.** It checks each record as it writes it: a package against the transformer's
  `fhir-package/released/<version>/package`, file for file; a key's file against its digest; a set's signature
  against an active published key. Don't edit the files by hand.
- **Reviewed by a second person,** as a WSTL set is, in the change that records it; a key's status only by its
  custodian.
- **No PHI, nothing private:** no output made from real documents, no buyer's name, no internal host name, no
  private key.

| Path | What | Recorded by |
|---|---|---|
| `packages/<version>/com.smiledigitalhealth.sdh-<version>.tgz`, `.tgz.sig` and `.tgz.sigstore.json` | each FHIR package as `sign-release.sh` signed it: the cosign signature, and the FHIR package registry's (a Sigstore bundle the feed links by `fhir:signature`; a version recorded without one may be given it later, never another) | `record-package` |
| `keys/sha256-<hex>.pem`, `keys/keys.json` | each set-signing public key, its purpose (`set-signing`: the release key, which signs images and packages, is another key and isn't recorded here) and its status history (`active`, then `retired`, then `revoked`, forward only) | `record-key`, `key-status` |
| `releases/<version>.json` | each transformer release: the Device's version for it, the FHIR package, its images' digests, what changed in the output | `record-release` |
| `sets/<name>/<version>.json` | each standards set version: digest, signer's key, what it reads and makes, `sourceFormat`, `provenanceProfile`, what changed | `record-set` |
| `published.json` | each path last published, with its variants' digests | `build --publish` |

`build --out DIR` writes the files and `routes.json`, which a host follows: a path with a JSON and an HTML variant
(each definition) is served as JSON to a request whose `Accept` names `application/fhir+json` or
`application/json`, or whose `_format` is `json`, and as HTML otherwise. `serve DIR` does exactly that, locally.
`check` fetches every path and variant from the base (or `--at` another address) and compares each with the
build; a difference is an incident (docs/PROVENANCE-RUNBOOKS.md R3). Tests: `python3 -I scripts/provenance_site_test.py`.

`set-status STATEMENT --signer HEX` is what `sign-release.sh` asks before it signs a standards set: the key must
be recorded here and active, and a set version recorded already must be the same content signed by the same key.

What to run at each release, key change, failed check and set version: docs/PROVENANCE-RUNBOOKS.md.
The host is S3 behind CloudFront on the proof of concept's AWS account (`deploy/aws/provenance-site.sh`, its own
Terraform layer in `deploy/aws/terraform/provenance-site/`): a CloudFront Function applies the rule above, which
`host-plan DIR` checks a build against before each deploy. It answers at its CloudFront address until the corporate
site's Cloudflare routes `/fhir/*` to it, which isn't agreed yet (TRANSFORM-PROVENANCE.md §7.2).
