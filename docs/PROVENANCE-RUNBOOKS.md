# Provenance runbooks

Status: **written and rehearsed 2026-12-06, locally and on the host at its CloudFront address; not yet run for
real** (no release has carried provenance) · For the vendor's release manager, the set-signing key's custodian, the
standards implementation team (engineering until it is hired) and the vendor's security lead · Companion to
[PROVENANCE-MAINTENANCE.md](PROVENANCE-MAINTENANCE.md), which says what is owed and why; these say exactly what to
run. Internal: buyers' operators use PROVENANCE-MAINTENANCE.md §7 and [HIPAA-OPERATIONS.md](HIPAA-OPERATIONS.md).

| Runbook | When |
|---|---|
| [R1. Publishing a release's provenance content](#r1-publishing-a-releases-provenance-content) | every release, after `sign-release.sh` |
| [R2. Set-signing key changes](#r2-set-signing-key-changes) | a new key, a key retired, a key compromised |
| [R3. A failed hosted-content check](#r3-a-failed-hosted-content-check) | `provenance-site.py check` exits 1, or the scheduled check's alarm (`sdh-poc-provenance-check-failed`) fires |
| [R4. A standards set version](#r4-a-standards-set-version) | a standards WSTL set changes |

What isn't built or decided yet, and which steps wait on it, is in [Gaps](#gaps-these-runbooks-depend-on); the
rehearsals, in [Rehearsals](#rehearsals).

## Conventions

- Run from the healthcare-source-connectors folder, with the transformer beside it (or `SDH_TRANSFORMER` naming
  it), on a clean checkout of the release's commits. `PS` below is `python3 -I scripts/provenance-site.py`.
- **Every recording is a pull request reviewed by a second person** (PROVENANCE-MAINTENANCE.md §2 item 5), and a
  key's status only by the key's custodian. Record nothing by hand: the script checks each record as it writes it.
- **A refusal** prints `refused: <why>` and exits 1, and writes nothing. Stop, and read the reason: each names the
  rule it keeps. Never edit `provenance-site/` to get past one.
- **Append only:** a recorded package, key, release or set record is never changed or removed, and `build`
  refuses a source that does either to anything in `published.json`. A mistake is corrected by a new record (a new
  package version, a new set version), never by an edit.
- **No PHI, nothing private** in any text given to the script (`--changes`): no output from real documents, no
  buyer, no internal host name.
- A check's **expected output** is given in full where it is fixed; `<n>` and the like vary.

## R1. Publishing a release's provenance content

**Who:** the release manager; the standards implementation team reviews. **When:** each release, after
`sign-release.sh` and before the release is announced (PROVENANCE-MAINTENANCE.md §4). **Takes:** about half an
hour, plus the host's deploy and the registry's crawl.

**Before you start**, all of these hold, or stop:
- `SDH_SIGNING_KEY=... SDH_SET_SIGNING_KEY=... scripts/sign-release.sh` ended `>> Signed and verified`, and
  printed the record commands this runbook runs: the package's, the release's, and one for each standards set
  version new in this release (R4).
- A new FHIR package version is recorded and committed in the transformer
  (`fhir-package/released/<version>/package/`); `sign-release.sh` refuses a release otherwise.
- Any new set-signing key is recorded and published (R2.1) before the release is signed: `sign-release.sh`
  refuses to sign sets with a key that isn't recorded active in `provenance-site/keys/`.

**Steps:**

1. **Record the package as signed.**
   ```bash
   PS="python3 -I scripts/provenance-site.py"
   $PS record-package target/release/com.smiledigitalhealth.sdh-<version>.tgz \
     --sig target/release/com.smiledigitalhealth.sdh-<version>.tgz.sig \
     --bundle target/release/com.smiledigitalhealth.sdh-<version>.tgz.sigstore.json
   ```
   Expected: `package <version> recorded`, or, when the release ships the package version the last one did,
   `package <version> already recorded, the same`. A refusal that it "differs from the transformer's record" or
   is "recorded already, differently" means the package changed without a new version: stop, and raise the
   package's version in the transformer (PROVENANCE-MAINTENANCE.md §4 item 1).
2. **Record the release's page.** The Device's version is read from the transformer's jar the release built.
   ```bash
   $PS record-release <transform-stage version> --package <package version> \
     --images target/release/image-digests.txt \
     --changes "<what changed in the output for the same input, or: No change to the output.>" \
     [--notes <release notes URL>]
   ```
   Expected: `release <version> recorded`. Check the build string in `provenance-site/releases/<version>.json`
   against a Device from the release's own test run (`version`, type `transform stage`); they must match.

   Then **each standards set version new in this release**, as `sign-release.sh` printed (none when every set it
   ships is recorded already: it says `recorded, the same content and signer` for each):
   ```bash
   $PS record-set target/release/<set>-<v>.tar.gz --signature target/release/<set>-<v>.tar.gz.sig \
     --signer <set key hex> --changes "<what changed in the mapping, which baselines changed and why>"
   ```
   Expected: `set <set>@<v> recorded`; it checks the signature with the published key again.
3. **Check the change holds additions only, and git keeps all of it.**
   ```bash
   git status --porcelain --ignored provenance-site
   git diff --name-only -- provenance-site ':!provenance-site/published.json'
   ```
   Expected: the first lists only new files (`??`), and no ignored one (`!!`): an ignored record would be left out
   of the commit and missing from every other checkout (the repository ignores `*.pem` but for
   `provenance-site/keys/`). The second prints nothing, or only `provenance-site/keys/keys.json` when a key's status
   changed (R2.2, R2.3). Anything else is a changed record: stop.
4. **Build.**
   ```bash
   $PS build --out target/provenance-site
   ```
   Expected: `<n> paths under https://www.smiledigitalhealth.com/fhir/sdh, package <current> current`. A refusal
   that something "was published and is gone" or "may never change" means the source lost or changed a record:
   stop, find the commit that did it (`git log -p -- provenance-site`), and restore it.
5. **Open the pull request** with the new files and the build's line, for the second person's review. They check
   step 3's output, the release record's text, and that `--changes` says no more than the release notes.
6. **Deploy the build to the host,** once merged. The host is S3 behind CloudFront on the proof of concept's AWS
   account (`deploy/aws/provenance-site.sh`, as the `claude-poc` profile; its own Terraform layer). Test the live
   CloudFront Function against the build, then deploy it:
   ```bash
   deploy/aws/provenance-site.sh test-function target/provenance-site
   deploy/aws/provenance-site.sh deploy target/provenance-site
   ```
   Expected: `>> <n> cases, 0 failed`; then `>> <n> files uploaded, <m> removed; clearing CloudFront's cache` and
   `>> Deployed.` `deploy` first runs `$PS host-plan`, which refuses a build the function wouldn't serve as
   `routes.json` says (JSON to an `Accept` of `application/fhir+json` or `application/json` or a `_format` of
   `json`, HTML otherwise). A build from the same source is byte for byte the same, so building again on another
   machine gives the same site.
7. **Check what is hosted.**
   ```bash
   $PS check --at "$(deploy/aws/provenance-site.sh status | sed -n 's/^base_url //p')"
   $PS check
   ```
   The first checks the host itself; the second, the canonical base, which answers only once the corporate
   Cloudflare routes `/fhir/*` to the host ([Gaps](#gaps-these-runbooks-depend-on), 1): until then it fails with
   `HTTP 404`, and the first is the check. Expected: `<n> responses checked at <address>: all as released`, exit 0.
   Any `FAILED` line: run R3 before announcing the release.
8. **Record it as published,** and commit `provenance-site/published.json` to the release's branch in a second,
   reviewed pull request.
   ```bash
   $PS build --out target/provenance-site --publish
   ```
   Expected: the same line as step 4, ending `; recorded as published`.
9. **The registry.** The FHIR package registry crawls `https://www.smiledigitalhealth.com/fhir/sdh/package-feed.xml`
   once the feed is registered ([Gaps](#gaps-these-runbooks-depend-on), 2). Before the first registration, and
   whenever the crawl misses a version, check the feed as the crawler reads it. Before the feed is registered,
   give the signing block `sign-release.sh` printed last (registered, the registry uses the keys it lists):
   ```bash
   curl -s -G https://npm.fhir.org/packages/feed-check \
     --data-urlencode 'url=https://www.smiledigitalhealth.com/fhir/sdh/package-feed.xml' \
     --data-urlencode "signing=$(python3 -I -c 'import json,sys; print(json.dumps(json.load(sys.stdin)))' \
       < signing.json)"    # the block, saved; leave this line out once registered
   curl -s https://npm.fhir.org/packages/feed-check/<id from the first answer> | python3 -I -m json.tool
   ```
   Expected, once `"state": "done"`: `"errors": []`, and each item's `"status": "ok"`, `"problems": []` and
   `"signature"` `"state": "confirmed"`. A `rejected` signature with `"required": true` is the crawler refusing the
   version: the feed's entry doesn't list the key that signed it (Gaps 2, the key's change). After the crawl
   (allow a day):
   ```bash
   curl -s https://packages.fhir.org/com.smiledigitalhealth.sdh | python3 -I -m json.tool | grep '"<version>"'
   ```
   Expected: the new version listed. If not after two days, run the feed-check above and escalate on the
   registry's chat (`https://chat.fhir.org/#narrow/stream/179239-tooling`, the registry README's channel).
10. **Release notes** say whether the output changes for the same input and point to
    `https://www.smiledigitalhealth.com/fhir/sdh/releases/<version>/` (PROVENANCE-MAINTENANCE.md §4 item 5).

**Undo.** Before step 6, close the pull request, or revert its merge (`git revert <merge>`): nothing was
published. After step 6, nothing is removed: a wrong release record or package stays, and is corrected by the next
release's record and notes; a host deploy gone wrong is fixed by deploying the build again from the source (step 6),
never by editing the host. `published.json` is reverted only if step 8 ran before the host had the build.

**Escalate** to the standards implementation team for a refused package or a definition question, to the key
custodian for a key, and to the vendor's security lead for any `FAILED` check line (R3).

## R2. Set-signing key changes

The vendor's set-signing key signs each standards set's statement (the line `set-digest` prints); a pipeline loads
only a set signed by a key in `sdh.transform.wstl-signers` (WSTL-SET-KIT.md §9). It is **a key of its own, never the
release key** (`SDH_SIGNING_KEY`, which signs the images, tarballs and FHIR package): `sign-release.sh` signs the
sets with `SDH_SET_SIGNING_KEY` and refuses one key for both, compared by the public keys, not their names. Kept
apart, a compromise of either leaves the other's signatures standing, each is rotated on its own schedule, and the
vault's log shows which purpose each signing served (one key, one purpose: NIST SP 800-57 Part 1 §5.2). Its public
half is published under `/keys/` for good (PROVENANCE-MAINTENANCE.md §6). **Only the key's custodian** runs these,
with a second person.

### R2.1 A new key

1. **Create it** in the vendor's key vault, never exportable, EC P-256 (as the release key):
   ```bash
   az keyvault key create --vault-name <vault> --name sdh-set-signing-<yyyy> --kty EC --curve P-256 \
     --ops sign verify --protection hsm
   ```
   Not rehearsed ([Gaps](#gaps-these-runbooks-depend-on), 3). Give it a service principal of its own, with the
   Key Vault Crypto User role on this key alone (and the release key's principal none on it), which
   `sign-release.sh` signs sets as (`SDH_SET_AZURE_CLIENT_ID`, `SDH_SET_AZURE_CLIENT_SECRET`): either key's access
   can then be withdrawn without the other's. Only the public key leaves the vault:
   ```bash
   az keyvault key download --vault-name <vault> --name sdh-set-signing-<yyyy> --encoding PEM --file set-key.pem
   ```
2. **Record it**, active from the day it is first used:
   ```bash
   $PS record-key set-key.pem --since <YYYY-MM-DD>
   ```
   Expected: `key <64 hex> recorded, active from <date>`. Keep the hex: it is the key's ID everywhere
   (`/keys/sha256-<hex>.pem`, a set record's `signerKeyDigest`, the Device's signer identifier).
   `refused: ... never reused` means this key was recorded before: never reuse a key.
3. **Publish it** before any set it signs is released: R1 steps 3 to 8 (no package or release to record).
4. **Tell buyers** in the next release notes to add the key to `sdh.transform.wstl-signers` beside the old one
   (a PEM file may hold several keys), before they deploy a set signed with it.

**Undo:** before publishing, revert the pull request and disable the vault key (R2.3 step 3). Once published, it
stays; retire it (R2.2) if it won't be used.

### R2.2 Retiring a key

When every standards set in the supported releases is signed with its successor:
```bash
$PS key-status <hex> retired --since <YYYY-MM-DD>
```
Expected: `key <hex> retired from <date>`: nothing is signed with it from that date. Publish (R1 steps 3 to 8).
Disable signing in the vault (`az keyvault key set-attributes --vault-name <vault> --name <key> --ops verify`),
never delete it. Buyers may drop it from their signers once they run no set it signed; outputs made under it stay
checkable through `/keys/`. **Undo:** none: a status only moves forward. A key retired too early is still usable
by readers; sign new sets with the active one.

### R2.3 Revoking a compromised key

On any sign the private key was used by someone else, or could be (a vault access policy too wide, a leaked
credential of a principal able to sign):

1. **Escalate first** to the vendor's security lead: this is a security incident.
2. **Revoke it**, from the earliest moment it could have been misused (when unknown, the day the exposure began):
   ```bash
   $PS key-status <hex> revoked --since <YYYY-MM-DD>
   ```
   Expected: `key <hex> revoked from <date>`.
3. **Stop it signing:** `az keyvault key set-attributes --vault-name <vault> --name <key> --enabled false`.
   Never delete it: the vault's logs of what it signed are evidence.
4. **A new key** (R2.1 steps 1 to 3), and **every standards set it signed re-released as a new set version**
   signed with the new key (R4). A set version is never signed again in place: its record names its signer and
   never changes, and two different signatures under one version would leave readers unable to tell which holds.
5. **Publish** (R1 steps 3 to 8), so `/keys/` shows it revoked.
6. **Tell buyers at once**, through the vendor's channel for security notices ([Gaps](#gaps-these-runbooks-depend-on),
   4): remove the key from `sdh.transform.wstl-signers`, deploy the re-signed sets, and which outputs (made under sets
   it signed after the revocation date) their readers should treat with care.

**Undo:** none for the revocation. If it proves a false alarm, the key stays revoked; carry on with the new one.

## R3. A failed hosted-content check

`$PS check` printed one or more `FAILED` lines and exited 1, or the scheduled check's alarm,
`sdh-poc-provenance-check-failed`, sent its email (its `FAILED` lines are in the log group
`/sdh-poc/provenance-check`, and `deploy/aws/provenance-site.sh check-now` runs it again). A hosted file that
differs from its release is an
incident: someone or something changed what readers trust (PROVENANCE-MAINTENANCE.md §2 item 3). **Who:** whoever
saw it raises it at once with the vendor's security lead, who leads; the release manager and the host's owner
work it.

1. **Keep the evidence** before touching anything: each failed URL as served, with its headers and the time.
   ```bash
   mkdir -p evidence && cd evidence
   curl -sS -D <name>.headers -o <name>.body -H 'Accept: <type from the FAILED line>' \
     'https://www.smiledigitalhealth.com/fhir/sdh/<path>'
   date -u +%FT%TZ > <name>.time; sha256sum <name>.body
   ```
   Keep the folder with the incident's record, outside any repository the content came from.
2. **Read the kind** from each line:

   | `FAILED` line ends | Meaning | Kind |
   |---|---|---|
   | `differs from the release (served <x>, released <y>)` | the host serves other bytes | **integrity**: treat as tampering until shown otherwise |
   | `not the definition's JSON` (`?_format=json`) | the same, or the host's routing lost `_format` | integrity, unless step 1 shows the right bytes for the right `Accept` |
   | `served as <type>` | right bytes, wrong content type | the host's routing; not integrity |
   | `HTTP 404`, `HTTP <code>` | a path no longer served | availability: breaks the never-remove rule for readers |
   | `unreachable: <reason>` | the host or DNS is down, or blocked from here | availability; check from a second network first |

3. **For integrity:** find how it changed: the host's own access and change logs for the path, and who can write to
   it. On the host, the origin bucket keeps every version of every file for 400 days, with its time:
   ```bash
   aws s3api list-object-versions --profile claude-poc --bucket <origin_bucket> --prefix fhir/sdh/<file> \
     --query '[Versions[].[LastModified,IsLatest,ETag],DeleteMarkers[].[LastModified,IsLatest]]'
   ```
   (`<origin_bucket>` from `deploy/aws/provenance-site.sh status`; `<file>` is the path, with `.json` or `.html`
   for a definition.) CloudFront's access logs, in the logs bucket under `cloudfront/` for 400 days, say who
   fetched it since. Who wrote it, from where, and when, the site's own trail records (every write and delete of
   a file, kept 400 days); this lists them and then validates the trail's logs against CloudTrail's signed digests:
   ```bash
   deploy/aws/provenance-site.sh writes <date before the last passing check, YYYY-MM-DD>
   ```
   Expected: one line a write (`<time> <PutObject|DeleteObject|...> <file> <who> <address>`), each matching a
   deploy (`>> Deployed.` in the release's record) or not: one that doesn't is how it changed. Then
   `<n>/<n> digest files valid` and `<n>/<n> log files valid`; anything `INVALID` or missing means the logs were
   tampered with too: say so in the incident. A stopped or changed trail shows in the account's event history:
   ```bash
   aws cloudtrail lookup-events --profile claude-poc --region us-east-2 \
     --lookup-attributes AttributeKey=ResourceName,AttributeValue=sdh-poc-provenance-writes
   ```
   Was any changed file a definition, a package or a key? Then readers may have trusted altered content from
   the last passing check to now: that span is the incident's exposure. The security lead decides whether buyers
   are told, and tells them through the vendor's channel ([Gaps](#gaps-these-runbooks-depend-on), 4).
4. **Put it right** from the source, never by hand on the host: build (R1 step 4, the source as last published:
   `git checkout <the commit of published.json>`) and deploy (R1 step 6). Close the way in first, if step 3 found
   one.
5. **Check again:** `$PS check`; expected `... all as released`, exit 0. Then compare the evidence's digests with
   the release's (`sha256sum` of the file under `target/provenance-site/files/`): record both in the incident.
6. **Record** what happened, the exposure span and what was done, in the vendor's incident log, and add a line to
   the next release notes if buyers were told.

**Undo:** none needed: putting the site right only restores what the release holds. **Escalate:** an integrity
failure always to the security lead; an availability failure longer than a day to the host's owner and the
security lead (the never-remove rule).

## R4. A standards set version

**Who:** the standards implementation team; the release signs (`sign-release.sh`, with the set key). **When:** any
change to a standards set (the US Core set today) that ships in a release.

1. **Change and version it** in the mapping repository. Every set there carries the project's version (`<version>`
   in mapping's `pom.xml`, which `wstl-set.json` takes), so a change raises it for all: two different sets must
   never share a version (PROVENANCE-MAINTENANCE.md §5).
2. **Build and review the baselines:**
   ```bash
   mvn install -Pvalidate
   mvn test -Dbaseline.update=true      # only after reading each changed output and issue
   ```
   Expected: `BUILD SUCCESS`; the baselines' diff is what the change meant, nothing more.
3. **The document identifiers must not move** (PROVENANCE-MAINTENANCE.md §5): for each baseline output, the
   Bundle's `identifier` as committed and as now.
   ```bash
   for f in us-core-6.1/src/test/resources/baseline/output/*.json; do
     a=$(git show "HEAD:$f" 2>/dev/null | python3 -I -c 'import json,sys; print(json.load(sys.stdin).get("identifier"))')
     b=$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1])).get("identifier"))' "$f")
     [ "$a" = "$b" ] || echo "CHANGED $f"
   done
   ```
   Expected: nothing printed, except new samples. A changed identifier stops the version unless the team decides
   otherwise, and the set's page and the release notes say so.
4. **Keep the manifest right:** `sourceFormat` and `provenanceProfile` in the set's `pom.xml`
   (`mapping.set.provenance`); `tar xzf us-core-6.1/target/ccda-us-core-6.1-<v>.tar.gz -O wstl-set.json` shows them.
5. **Install it** (`mvn install` in mapping) at the version the transformer's `mapping.version` names: the release
   ships each standards set (`STANDARDS_SETS` in `sign-release.sh`) from the local Maven repository at that
   version, and refuses a set that doesn't name itself so.
6. **The release signs it** (`sign-release.sh`, R1): it makes the set's statement with the transform stage's own
   `set-digest` (`<64 hex>  <set>@<v>`), signs the statement with `SDH_SET_SIGNING_KEY`, and checks the signature
   with the set key's public key, as a pipeline would, and that the release key doesn't verify it. Before signing it
   refuses, with `provenance-site.py set-status`, a set key not recorded active, and a set version recorded already
   with other content (`raise the set's version`) or with another key (`never signed again by another key`).
   Expected, for a new version: `set <set>@<v> not recorded`; for one shipped before, unchanged, by this key:
   `recorded, the same content and signer`.
7. **Record its page** in R1 step 2, with the line `sign-release.sh` printed. `refused: the set's signature
   doesn't verify with that key`: the wrong file; `isn't active`: the key's status changed since the release was
   signed, so sign again.
8. **Ship it** with the release: `target/release/` holds the set (`<set>-<v>.tar.gz`), its statement
   (`<set>-<v>.statement`), its signature (`<set>-<v>.tar.gz.sig`) and the set key's public key
   (`set-signers.pem`). A buyer gives them to `deploy/reference/k8s/render.sh` as `WSTL_SET`, `WSTL_DIGEST` (the
   statement's first field), `WSTL_SIGNATURE` and `WSTL_SIGNERS`; its page is published by R1.

**Undo:** before the release, revert the recording pull request and raise the version again for the corrected set
(a version once recorded is never reused). After it, a new version.

## Gaps these runbooks depend on

1. **The host answers only at its CloudFront address** (built 2026-12-06: S3 behind CloudFront on the proof of
   concept's account, `deploy/aws/provenance-site.sh`). The base's `/fhir/` path isn't yet agreed with the
   corporate site's owners (TRANSFORM-PROVENANCE.md §7.2): their Cloudflare must route `/fhir/*` to the
   CloudFront address, pass `Accept` and the query through, and not cache it (the host sends `Vary: Accept`):
   the request to them, with its tests, is [PROVENANCE-SITE-ROUTING.md](PROVENANCE-SITE-ROUTING.md).
   Until then `$PS check` without `--at` fails. The deployer that writes the bucket is the proof of concept's, not
   a release manager's own role, and it could also delete the trail's logs (validation would show it, not
   prevent it): both are settled when the host moves to the vendor's production account, with the trail's logs
   in a separate log-archive account.
2. **The package feed isn't registered** with the FHIR package registry, which crawls only the feeds listed in
   FHIR/ig-registry's `package-feeds.json`; it waits on the canonical base answering (1). Settled 2026-12-06:
   - **How:** a pull request to FHIR/ig-registry (its README: changes by pull request, or emailed to
     fhir-director@hl7.org; the file's own note: check the feed with the feed-check first). It adds, in `feeds`,
     `{"name": "Smile Digital Health FHIR packages", "url":
     "https://www.smiledigitalhealth.com/fhir/sdh/package-feed.xml", "errors": "<mailbox>|<domain>_com"}`, the
     address crawl failures are reported to, written as the other entries write theirs (`@` as `|`, the last `.`
     as `_`; read from the entries, not documented); and, in `package-restrictions`, `{"mask":
     "com.smiledigitalhealth.*", "feeds": ["https://www.smiledigitalhealth.com/fhir/sdh/package-feed.xml"]}`, so
     no other feed can publish a package under the vendor's name. Which mailbox receives crawl failures is the
     vendor's choice: one the release manager reads.
   - **`fhir:kind`:** `Conformance`, the package's own type, as fhir.org's feed lists VSAC's and DICOM's
     definition packages (`IG` is for implementation guides); the feed was changed to it.
   - **The check:** `https://npm.fhir.org/packages/feed-check?url=<feed>` starts it, and the `report` address it
     returns gives the result. On the host's copy of the feed (2026-12-06) it read the feed and its item without a
     complaint but for one error: the package's canonical address answered `404`. It must report the item without
     problems before the pull request.
   - **Signatures, built 2026-12-06:** the registry checks a publisher's signature in its own form, the one the
     HL7 IG Publisher makes: `package.tgz.sigstore.json` beside the package, a Sigstore bundle holding an ECDSA
     P-256 signature of an in-toto statement naming `pkg:npm/com.smiledigitalhealth.sdh@<version>` and the
     `.tgz`'s sha512, linked from the feed's item (`fhir:signature`), checked against the keys the feed's entry
     lists (`signing`). `sign-release.sh` makes it with the release key, through cosign as the rest (a Key Vault
     key never leaves the vault), checks it as the registry does, and prints, last, the entry's `signing` block:
     `{"required": true, "keys": [{"keyid": "SHA256:<base64>", "key": "<base64 DER>", "expires": null}]}`. The
     entry carries it. `"required": true` (HL7's own entries say `false`) makes the crawler refuse a version the
     release key didn't sign, so a write to the site's bucket alone can't publish one under the vendor's name.
     The registry shows the check on each version (`dist.fhir-signature`, `confirmed`).
   - **The release key's change:** a new release key is added to the entry, by pull request, and merged before a
     release is signed with it; the old one stays, its `expires` set to the date of the change (the registry
     counts a key only for versions published before it expired). With `"required": true` a version signed by a
     key the entry doesn't list yet isn't taken, and R1 step 9 shows it as `rejected`.
   - **Checked 2026-12-06** on the host, with a throwaway key: the registry's feed-check, given the key, read a
     copy of the feed linking the host's address, and reported the package `ok` and its signature `confirmed`;
     given another key, `rejected`, and with `"required": true` the item became an error, "The crawler would
     refuse this package". The same bundle signed through cosign (v2.4.1, as `sign-release.sh` runs it)
     verified as well.
3. **The vendor's set-signing key doesn't exist** yet. `sign-release.sh` signs the standards sets with it
   (`SDH_SET_SIGNING_KEY`, a key of its own, decided and built 2026-12-06), so until R2.1 creates and publishes
   it, only a test run signs sets, with a throwaway key, and a release is refused.
4. **How buyers are told** of a key's revocation or a tampered site is VENDOR-COMMITMENTS.md V4, still open.
5. **The scheduled check** (PROVENANCE-MAINTENANCE.md §3, "on a schedule") belongs in the vendor's CI
   (VENDOR-COMMITMENTS.md V8), which doesn't exist yet. A stand-in runs it meanwhile (built 2026-12-06,
   `deploy/aws/terraform/provenance-site/check.tf`): an hourly Lambda on the host's account that compares every
   path and variant served with the digests of the build last deployed, using `provenance-site.py`'s own check.
   A failed run sets off the alarm `sdh-poc-provenance-check-failed`, and three hours without a run
   `sdh-poc-provenance-check-not-run`; both email the topic's subscribers (`provenance-site.sh alerts EMAIL`; an
   address must be subscribed and confirmed for anyone to be told). `deploy` gives it each new build's digests
   and runs it once; `check-now` runs it on demand. What it compares with is the build deployed, not the
   reviewed source: a release manager's full `$PS check` (R1 step 7) is still the check against the source.
   Until the base is routed it fetches the CloudFront address (the layer's `check_at` names the canonical base
   once routed, so it checks what readers get). Like the bucket, it is the proof of concept's deployer's to
   change, settled with the host's move to the vendor's production account (1). It is removed when CI runs
   the check.

## Rehearsals

**2026-12-06, on a workstation, against a stand-in** (nothing published): a throwaway site source and transformer
record (`--source`, `SDH_TRANSFORMER`) in a scratch git repository; the transformer's built jar and its packed package
`com.smiledigitalhealth.sdh-0.1.0.tgz` (which matched the recorded `fhir-package/package/` file for file); mapping's
built US Core set (`ccda-us-core-6.1-1.0-SNAPSHOT`); openssl EC keys standing in for the vault's release and set keys;
`serve` standing in for the host. Every command above was run as written, with only those paths changed.

| Runbook | Ran | Result |
|---|---|---|
| R2.1 | steps 2 and 3; the same key again | recorded, active; the second refused `never reused` |
| R4 | steps 3 to 7; a signature by another key | step 3 printed nothing; the statement `930db7e4…  ccda-us-core-6.1@1.0-SNAPSHOT` (the digest the sandbox pins); recorded; the other key refused `doesn't verify` |
| R1 | steps 1 to 4, 6 to 8, the feed of step 9 | package recorded; release recorded with the jar's build string (`0.1.0-SNAPSHOT@2026-12-06T17:26:02.821Z`); step 3 only `??`; 19 paths; check `24 responses ... all as released`; JSON or HTML by `Accept`; `package-feed.xml` served; published |
| R3 | a definition changed and a key file deleted on the host; steps 1, 2, 4, 5 | three `FAILED` lines (`differs`, `?_format=json`, `HTTP 404`), as the table reads them; evidence kept with its digest; rebuilt from the source; check `all as released`, the served digest back to the release's |
| R2.2, R2.3 | retire, revoke; revoked back to retired; the new key; the set signed again under its old version; the set as a new version; publish | retired, revoked; back refused `only move forward`; signing again in place refused `recorded already, differently`; `1.1-SNAPSHOT` recorded with the new key; `/keys/index.json` showing the history; check `27 responses ... all as released` |
| R1 step 4 refusal | a published set record removed | refused, naming both of its paths `was published and is gone` |
| R1 step 1, unchanged | the same package again | `already recorded, the same` |

**Found and fixed by the rehearsal:** the repository ignored every `*.pem`, so a recorded key would have been left
out of the commit (`.gitignore` now keeps `provenance-site/keys/*.pem`, and R1 step 3 looks for ignored files);
`serve` read its routes once, so a new build's paths answered `404` until restarted (it reads them at each request
now); R1 step 3 didn't allow for `keys.json`, which a key's status changes; the Device's build string had to be
typed (`record-release` now reads it from the transformer's jar); set versions such as `1.0` didn't sort.

**2026-12-06, set signing in the release** (R4 steps 5 to 8, R1 step 2's set line): `sign-release.sh` as a test
run, with throwaway release and set keys and the throwaway registry, built everything, then stopped at the
vulnerability scan on a finding outside this change (guava 33.7.1 bundled in Iceberg's `iceberg-bundled-guava`,
GHSA-xxph-c9ww-hj94). A scratch copy with only the scan left out, on the same build, signed and verified: the US
Core set's signature verifies with the set key (cosign; openssl over a statement the stage made again), the
release key rejects it, the set key rejects a release tarball's signature, and every other check as before. Its
`set-signers.pem` recorded in a scratch site; `set-status` said `not recorded`, `record-set` recorded the set
(statement `930db7e4…  ccda-us-core-6.1@1.0-SNAPSHOT`), `set-status` then `recorded, the same content and
signer`. Refused as a release: no `SDH_SET_SIGNING_KEY`; the same reference as `SDH_SIGNING_KEY`; one key under
two file names (compared by public key); a set key not published. The set key's own Azure principal was tried
only with a stand-in for cosign. After the Guava finding was accepted (DESIGN.md §14.5), the unchanged script's
test run passed the scan and ended `Signed and verified`, the set's checks among the rest.

**2026-12-06, on the host** (S3 and CloudFront, at its CloudFront address; nothing real published): a throwaway
source holding the packed 0.1.0 package and a throwaway set key, built (14 paths, 19 files).

| Runbook | Ran | Result |
|---|---|---|
| R1 | steps 6, 7 (`--at`) | TestFunction `59 cases, 0 failed`; `19 files uploaded`; check `19 responses ... all as released`; `Vary: Accept`, HSTS and `nosniff` on responses; `http://` redirected; a path outside `/fhir/sdh` `404` |
| R3 | a definition changed and the key file deleted in the bucket; steps 1 to 5 | three `FAILED` lines (`differs`, `?_format=json`, `HTTP 404`); evidence kept; the bucket's versions gave both changes' times; rebuilt and deployed; check `all as released`, the served digest back to the release's (`969f6340…`) |

**Found by it:** the policy let the deployer tag the distribution but not the function (fixed); `host-plan` gave a
traceback for a folder that isn't a build (it refuses now); and a cache invalidation must name the file the
function serves (`…/provenance-agent-device.json`), not the address readers use: CloudFront caches after the
function's rewrite. `deploy` clears `/fhir/sdh/*`, so it is right; the point is for anyone changing the bucket by
hand. A change in the bucket shows to readers, and to `check`, within the cache's five minutes at most. A missing
path's `404` carries S3's XML error body (no bucket name), not a page of its own.

**2026-12-06, the trail of writes** (R3 step 3's who): the site's trail created, then the definition altered in
the bucket again. `provenance-site.sh writes` listed it, `PutObject` on the definition's `.json` with the time,
the deployer's ARN and its address, and CloudTrail's validation said `1/1 digest files valid`; the site then
deployed again from the build and checked `all as released`. **Found:** a write made four seconds after the trail
was created wasn't recorded (its selectors take a few minutes to apply; the one 22 minutes later was), so a new
or recreated trail records nothing at first: deploy nothing for a quarter of an hour after creating it. A write
shows in `writes` within about six minutes, and in the validation once the next hourly digest covers it.

**2026-12-06, the registry's signature** (Gaps 2): the throwaway source's package given a registry signature by a
throwaway key (`package-statement`, openssl, `package-bundle`), recorded (`record-package --bundle`), built and
deployed: 15 paths, check `20 responses ... all as released`, the feed's item linking
`0.1.0/package.tgz.sigstore.json`. The registry's feed-check, on a copy of the feed linking the host's address
(removed after), reported the item `ok`, its signature `confirmed`; with another key `rejected`, and with
`"required": true` an error. cosign's own `sign-blob`, alone in the sdh-it VM, made a signature the bundle
verified with; then `sign-release.sh`'s whole test run (throwaway keys) made the package's bundle and ended
`Signed and verified`, 39 checks `ok`, among them the registry signature with the release key, the set key
rejecting it and a changed package failing it.

**2026-12-07, the scheduled check** (Gap 5's stand-in, R3's trigger): the check's Lambda, hourly rule, alarms and
topic applied with the host. Before any deploy, `check-now` failed `no digests`, as meant; `deploy` gave it the
build's digests and its first run checked `20 responses ... all as deployed`. Then `/keys/index.json` was overwritten
in the bucket (04:58:46 UTC) and its cache cleared: `check-now` reported `FAILED /keys/index.json (*/*): differs from
the release` and `1 problems in 20 responses ... an incident`, the failure alarm went to `ALARM` within a minute, and
the trail's `writes` listed the overwrite with its time, the deployer's ARN and the address it came from. `deploy`
from the build restored it (04:59:46) and the check passed again. The rule's first scheduled run (05:00) passed
unprompted; the failure alarm went back to `OK` at 06:00, and the not-run alarm stayed `OK` throughout.
**Found:** the failure alarm stays in `ALARM` until a whole hourly period passes without a failure, so up to an hour
after the site is put right: `check-now`, not the alarm, says whether a restore worked. The alerts topic had no
subscriber during the rehearsal (`provenance-site.sh alerts EMAIL` adds one), so no email was sent.

**Not rehearsed:** the vault (R2.1 step 1, R2.2's and R2.3 step 3's `az` commands, `sign-release.sh` with
`azurekms://` keys and two principals), the canonical base through Cloudflare, the registry (R1 step 9, but for
the feed-check above), telling
buyers, and R4 steps 1, 2 and 8 (a real set change and release). Each is rehearsed on the first real or rehearsal
release that carries provenance, and recorded here, before these runbooks count as done for it
(TRANSFORM-PROVENANCE.md §7.2).
