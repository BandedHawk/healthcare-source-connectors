# Chain of custody of the pipeline software

How a buyer can check that the software it runs is the software Smile Digital Health built, from which source, with
which components, and unchanged since. Each link of the chain has evidence the buyer can verify with the release's
public key alone, without trusting the channel it came through. For the vendor, it is the evidence behind the
secure development practices a buyer may ask it to attest to (§6).

Written 2026-12-12 for the release tooling as built (`scripts/sign-release.sh`, `scripts/release-evidence.py`,
`scripts/base-sources.py`; DESIGN.md §14.2, §14.4 and revision (ik)). Releases are still built on a workstation, not
in the vendor's production pipeline: §5 says what that changes.

## Contents

1. [The links of the chain](#1-the-links-of-the-chain)
2. [What each release carries](#2-what-each-release-carries)
3. [Verify what you received](#3-verify-what-you-received)
4. [Require it at deployment](#4-require-it-at-deployment)
5. [Build levels: what the provenance proves](#5-build-levels-what-the-provenance-proves)
6. [The standards and rules it answers](#6-the-standards-and-rules-it-answers)
7. [Not yet in place](#7-not-yet-in-place)
8. [What the chain covers, and whose custody the rest is](#8-what-the-chain-covers-and-whose-custody-the-rest-is)
9. [Protecting how the software is made: the vendor's duty](#9-protecting-how-the-software-is-made-the-vendors-duty)

## 1. The links of the chain

| Link | Evidence | Standard |
|---|---|---|
| Source to build | the provenance names each repository's commit, and that its tree was clean; a release is refused from uncommitted source. Each standards WSTL set is built from the mapping repository's recorded commit during the release, and refused unless the same bytes as the set the transformer was tested with | SLSA v1 provenance (in-toto) |
| Build to artifact | the provenance names the builder, its script's SHA-256, the JDK and Maven versions, the pinned base images by digest and the release's parameters, and cosign binds it to each artifact's digest | SLSA v1 provenance |
| What is inside | an SBOM of every image and every application jar | CycloneDX, CISA's minimum elements |
| Known vulnerabilities | the release is refused on any High or Critical vulnerability with a fix, unless accepted with a reason; each acceptance is published as a VEX statement | OpenVEX |
| Third-party code and its source | each component's licence and notices in the artifact; the source of the customer images' GPL and LGPL binaries in a signed archive | licence attribution, GPL source availability |
| Artifact integrity | every image, tarball, WSTL set, the FHIR package, the source archive and the VEX are signed, images by digest; attestations are signed by the same key | Sigstore cosign, ECDSA P-256 |
| Keys | the release key and the WSTL set key are separate, each in a key vault, the private key never leaving it ([PROVENANCE-RUNBOOKS.md](../PROVENANCE-RUNBOOKS.md) R2) | |
| Delivery | images are copied into the buyer's registry by digest, their signatures and attestations with them | |
| Deployment | an admission policy runs only the vendor's signed images, with their SBOM and the vendor's provenance (§4) | |

## 2. What each release carries

| Artifact | Signature | SBOM | Provenance | VEX |
|---|---|---|---|---|
| Customer and service images | in the registry, by digest | attestation | attestation | attestation |
| Distribution tarballs, the WSTL set kit archive | `<file>.sig` | `<app>-<v>-jar.cdx.json` | `<file>.provenance.json` | in `vex.json` |
| WSTL sets | `<set>.tar.gz.sig`, with the set key, over the set's statement | | `<set>.tar.gz.provenance.json` | |
| The FHIR package | `.sig`, and the FHIR registry's form, `.sigstore.json` | | `.provenance.json` | |
| The base's source archive, `sdh-base-sources-<base>.tar` | `.sig` | its `MANIFEST.txt` | `.provenance.json` | |
| `vex.json`, the release's VEX | `vex.json.sig` | | | |

With them: `cosign.pub`, the release's public key; `set-signers.pem`, the set key's; `image-digests.txt`, every
image by digest; and `provenance.json`, the provenance predicate every artifact's statement holds.

The provenance names repositories under the vendor's source base (`git+https://source.smiledigitalhealth.com/sdh/`),
with their commits. The VEX's statements say `not_affected`, each with the vendor's reason, for the package as it is
in that product (its purl).

## 3. Verify what you received

Get `cosign.pub` from the vendor through a channel other than the release itself, and compare its fingerprint with
the one the vendor gives you apart from it. Then, for each artifact:

```sh
# A tarball, archive or package: its signature and its provenance
cosign verify-blob --key cosign.pub --insecure-ignore-tlog=true --signature <file>.sig <file>
COSIGN_MAX_ATTACHMENT_SIZE=2GiB cosign verify-blob-attestation --key cosign.pub --insecure-ignore-tlog=true \
  --type slsaprovenance1 \
  --signature <file>.provenance.json <file>

# An image, by digest: its signature and its three attestations
cosign verify --key cosign.pub --insecure-ignore-tlog=true <registry>/<image>@sha256:<digest>
for type in cyclonedx slsaprovenance1 openvex; do
  cosign verify-attestation --key cosign.pub --insecure-ignore-tlog=true --type "$type" \
    <registry>/<image>@sha256:<digest>
done

# The release's VEX
cosign verify-blob --key cosign.pub --insecure-ignore-tlog=true --signature vex.json.sig vex.json
```

`COSIGN_MAX_ATTACHMENT_SIZE` lifts cosign's 128 MiB limit on the file an attestation is checked against; the
tarballs are larger. Each verified attestation prints its in-toto statement, base64 in a DSSE envelope. In the provenance, check
`runDetails.builder.id` (§5) and the commits in `buildDefinition.resolvedDependencies`. Signatures aren't in
Sigstore's public transparency log, which would publish the artifacts' digests, so `--insecure-ignore-tlog=true` is
expected: the public key is what you trust.

**Copy images into your registry by digest, with their signatures and attestations:**
`cosign copy <vendor registry>/<image>@sha256:<digest> <your registry>/sdh/<image>`. Verify again from your
registry: what runs is what you verified.

**Give `vex.json` to your vulnerability scanner** (Grype's `--vex`, Trivy's `--vex`), so findings the vendor has
shown don't apply are marked so rather than raised again. Each statement is the vendor's claim, with its reason;
review them as your risk analysis requires.

## 4. Require it at deployment

An admission policy in the pipeline namespaces runs only images signed with `cosign.pub`, carrying an SBOM and
provenance from the vendor's builder: [HARDENING.md](HARDENING.md) §2.4, with a Kyverno policy. Deploy by digest,
as `image-digests.txt` lists them.

## 5. Build levels: what the provenance proves

| | Builder ID | SLSA Build level |
|---|---|---|
| Now | `https://www.smiledigitalhealth.com/sdh/builders/workstation/v1` | 1 |
| The production pipeline (KNOWN-GAPS.md §3) | its own, published with the first release it builds | 3 |

**Level 1** (now): the provenance exists, is signed with the release key, and says how each artifact was built. It
shows what the vendor's release process recorded; it can't show that nothing else was done on the workstation, since
the builder is the vendor's own machine and the same key signs both. A release refuses uncommitted source, a stale
base image (unless overridden, which the provenance records) and the vulnerability scan's failure, so the record is
of a checked build.

**Level 3** (the production pipeline): the build runs on a hosted, isolated builder, which makes and signs the
provenance itself, with a key the build's own steps can't reach. The format and the attestation types are the same,
so verification doesn't change; the admission policy accepts the new builder ID once the release notes give it.

## 6. The standards and rules it answers

No statute prescribes a format for software chain of custody. The rules below ask the buyer, or the vendor through
the buyer, to know where its software came from and that it is unaltered; this is the evidence for it. Counsel and
the buyer's compliance office decide what applies to them.

| Rule | Who it binds | What the chain gives it |
|---|---|---|
| HIPAA Security Rule: integrity (§ 164.312(c)(1)), risk analysis (§ 164.308(a)(1)(ii)(A)) | the buyer | proof that the installed software is the vendor's, unaltered; SBOM and VEX for the risk analysis |
| NIST SP 800-218 (SSDF): PS.1 protect code from tampering, PS.2 a way to verify release integrity, PS.3 archive each release with its provenance, PW.4 reuse well-secured software, RV.1 identify vulnerabilities continuously | the vendor; federal agencies may ask for CISA's attestation against it (OMB M-26-05; VENDOR-COMMITMENTS.md V9) | signatures and their verification (PS.2), provenance and SBOMs (PS.3), pinned bases and attribution (PW.4), the scan gate and VEX (RV.1); PS.1 and PS.3's keeping need the production pipeline (§7) |
| NIST SP 800-53 rev. 5: SR-4 provenance, SR-11 component authenticity, CM-14 signed components, SI-7 software integrity, SA-10 developer configuration management | federal agencies, and state agencies whose policies follow 800-53 | provenance and SBOMs (SR-4), signatures and the admission policy (SR-11, CM-14, SI-7), commits recorded and clean (SA-10) |
| CISA's SBOM minimum elements | agencies that ask for an SBOM | CycloneDX SBOMs, signed |
| NAIC Insurance Data Security Model Law: oversight of third-party service providers | insurers, in states that adopted it | the evidence an insurer's vendor review asks for |
| EU Cyber Resilience Act (Regulation (EU) 2024/2847), only if the product is sold in the EU | the vendor, as manufacturer | SBOM, vulnerability handling, integrity of updates (its Annex I); conformity assessment and reporting are more |

## 7. Not yet in place

Tracked in [KNOWN-GAPS.md](KNOWN-GAPS.md) §3:

- **Level 3 provenance**: releases built and signed in the production pipeline.
- **Source protections**: signed commits and tags, protected branches and required review on the repositories a
  release is built from; today the provenance records commits, but nothing proves who made them or that they were
  reviewed.
- **A store of releases**: every release's artifacts, signatures, SBOMs, provenance, VEX and source archive, kept
  for the support life and the source archive's three years; no release has yet been published.
- **The admission policy and scanners' use of the VEX** have not been tried with the product's images (HARDENING.md
  §6).
- **A public record of releases**: signatures aren't in a transparency log; the provenance site records the
  transform stage's releases and WSTL sets, but not every artifact.

## 8. What the chain covers, and whose custody the rest is

The transform stage is shipped without a WSTL set; a pipeline is given its set at run time, and loads it only if a
key in `sdh.transform.wstl-signers` signed it ([WSTL-SET-KIT.md](../WSTL-SET-KIT.md) §9).

| What | Made by | In this chain | Whose custody |
|---|---|---|---|
| The stages, their images and tarballs, the WSTL set kit and its templates, the FHIR package | the vendor | yes | the vendor's, until the buyer receives it |
| The standards WSTL sets (`ccda-us-core-6.1` today) | the vendor | yes: signed with the set key, with the release's provenance | the vendor's, until the buyer receives it |
| A WSTL set the buyer makes with the kit, and its signing key | the buyer, or its delivery team | **no** | **the buyer's**: its source, review, testing, signing and keeping, and the key its pipelines trust for it |
| Once received: the buyer's registry, keys in `wstl-signers`, admission policy, deployment | the buyer | no | the buyer's (HIPAA-OPERATIONS.md) |

For a set it makes, the buyer is in the vendor's place: what this document asks of the vendor, it should ask of its
own set's making, in proportion. At least: the set's source in version control with review; a signing key of its
own in a key vault, never the vendor's; a record of which signed set (by digest) each pipeline ran, and when; and
the set's coverage and test results kept with it, as the kit's handover bundle holds them
([WSTL-SET-KIT.md](../WSTL-SET-KIT.md) §7). The kit's templates the
buyer copies are the vendor's, and in this chain; what the buyer builds from them is not.

## 9. Protecting how the software is made: the vendor's duty

This chain proves that what a buyer runs is what the vendor signed, unaltered since. It can't prove that what the
vendor signed was what it meant to build. The supply-chain attacks that mattered most compromised a vendor's source
or build, not the delivery: the build was then signed faithfully. A buyer can't see into the vendor's source
control, build or keys, and has only this evidence to go on.

**Protecting the production of the code against supply-chain attack is therefore the vendor's responsibility, not
the buyer's.** It is a commitment the vendor makes ([VENDOR-COMMITMENTS.md](VENDOR-COMMITMENTS.md) §1.5), and what
an attestation against SSDF PS.1 would answer for. It covers:

- **Source**: who can change the repositories a release is built from (individual accounts, multi-factor
  authentication, least privilege, prompt removal on leaving); every change reviewed by someone other than its
  author; commits and tags signed; release branches protected.
- **Dependencies**: each new or updated third-party component and base image reviewed before use; versions and
  digests pinned; the licence and vulnerability checks a release already makes.
- **Build**: releases built on a hosted, isolated builder from the reviewed source only, with no hand steps between
  source and signature (SLSA Build level 3, §5); the builder's own configuration under the same review as the code.
- **Keys**: the release and set keys used only by the builder, in a key vault, each signing logged; no person able
  to sign a release by hand.
- **Response**: a key or build found compromised is revoked, the affected releases identified from the store of
  releases and rebuilt, and buyers told with what to check and replace.

Today, with releases built on a workstation, only part of this is in place (§5, §7); the rest comes with the
production pipeline, and is tracked in [KNOWN-GAPS.md](KNOWN-GAPS.md) §3 until then.

