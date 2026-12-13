#!/usr/bin/env bash
# Builds the release artifacts, generates their SBOMs, scans them for vulnerabilities and signs them, then verifies
# every signature (design §14.4, §14.5). Nothing is signed if a base image is stale or the scan fails its policy.
#
#   scripts/sign-release.sh                         # test run: throwaway key, throwaway registry in the VM
#   SDH_SIGNING_KEY=azurekms://<vault>.vault.azure.net/<key> \
#     SDH_SET_SIGNING_KEY=azurekms://<vault>.vault.azure.net/<set key> \
#     SDH_REGISTRY=<registry>/sdh scripts/sign-release.sh
#   SDH_IT_STOP=1 scripts/sign-release.sh           # stop the VM afterwards
#   SDH_SKIP_BUILD=1 ...                            # reuse the tarball and images already built
#   SDH_ALLOW_STALE_BASE=1 ...                      # sign although a pinned base image has a newer build (warns)
#
# Covers the four applications: the landing node (landing-connector), the split stage (file-connector, images
# sdh/split-stage), the convert stage (convert-stage), and the transform stage (transform-stage, from the
# healthcare-data-transformer project beside this one, SDH_TRANSFORMER, at its own version). Signs:
#   - each distribution tarball: a detached signature (<app>-<v>-dist.tar.gz.sig), verifiable with cosign or with
#     openssl alone;
#   - each customer image and service image: cosign signatures in the registry, next to each image, plus a signed
#     CycloneDX SBOM of each image as an attestation.
#   - the WSTL set kit: its tarball (wstl-set-kit-<v>.tar.gz) and its image (wstl-set-kit), built from the transform
#     stage's image by the digest just pushed.
#   - the release's chain of custody (docs/security/CHAIN-OF-CUSTODY.md, scripts/release-evidence.py): SLSA v1
#     build provenance (level 1: built on a workstation) attested to every image and, beside each signed file, as
#     <file>.provenance.json; an OpenVEX document per image, attested to it, from docker/vuln-accepted.yaml, and the
#     release's, vex.json, signed. A release (SDH_SIGNING_KEY set) is refused if any repository it is built from has
#     uncommitted changes or untracked files.
#   - the source of the customer images' base (sdh-base-sources-<base digest>.tar, scripts/base-sources.py): every
#     Debian source package and the Temurin runtime's source, at the versions the images hold, which the GPL and
#     LGPL binaries in them require be available. A detached signature, as a tarball's. One archive per base: a
#     release on the same base makes the same bytes, and the downloads are cached.
#   - the product's FHIR package (com.smiledigitalhealth.sdh-<v>.tgz, its own version, TRANSFORM-PROVENANCE.md
#     §7.1), which the transform stage's -Pdist build packs: a detached signature, as a tarball's. A release
#     (SDH_SIGNING_KEY set) is refused unless the package is recorded, file for file, in the transformer's
#     fhir-package/released/<v>/package, which the next release's breaking-change check compares with. It is also
#     signed in the FHIR package registry's form (<package>.tgz.sigstore.json, PROVENANCE-RUNBOOKS.md Gap 2): the
#     release key over an in-toto statement naming the package and its sha512, which the registry checks against
#     the keys its package-feeds.json lists for the feed.
#   - each standards WSTL set the release ships (STANDARDS_SETS, built from the mapping repository at the
#     transformer's mapping.version, and refused unless the same bytes as the set installed in the local Maven
#     repository, which the transformer was tested with): its statement, the line the transform stage's
#     set-digest prints (<digest>  <name>@<version>), with the vendor's set-signing key, which is NOT the release
#     key (PROVENANCE-RUNBOOKS.md R2): a pipeline loads a set only if a key in sdh.transform.wstl-signers signed it
#     (WSTL-SET-KIT.md §9), and a compromise of either key leaves the other's signatures standing. A release is
#     refused if the two are one key, if the set key isn't published and active in provenance-site/keys, or if a
#     set version is recorded there with other content or another signer (a new key means a new set version).
# After a release, the signed package, the release's page and each new set version's page are recorded for hosting
# with scripts/provenance-site.py, as the last lines it prints say (PROVENANCE-MAINTENANCE.md §4).
# Writes to target/release/: the tarballs and their signatures, the base's source archive and its signature, each
# signed file's provenance (<file>.provenance.json), provenance.json, the VEX (vex.json and its signature, and
# <image>-<v>.vex.json), the FHIR package's registry signature, the public key (cosign.pub), the SBOMs (each jar,
# customer image and service image), their vulnerability reports (*.vulns.json, not published), image-digests.txt,
# and each set (<set>-<v>.tar.gz), its statement (<set>-<v>.statement), its signature (<set>-<v>.tar.gz.sig, over
# the statement) and the set key's public key (set-signers.pem), which a buyer gives as WSTL_SIGNATURE,
# WSTL_DIGEST and WSTL_SIGNERS to deploy/reference/k8s/render.sh.
#
# Environment:
#   SDH_SIGNING_KEY   cosign key reference. Unset: a throwaway key pair is generated for this run (testing only).
#                     Release: azurekms://<vault>.vault.azure.net/<key>; the private key never leaves Key Vault.
#                     Azure credentials come from AZURE_TENANT_ID, AZURE_CLIENT_ID and AZURE_CLIENT_SECRET (a service
#                     principal with the Key Vault Crypto User role on the key). A key file path also works, with
#                     COSIGN_PASSWORD.
#   SDH_SET_SIGNING_KEY  the vendor's set-signing key, as SDH_SIGNING_KEY is given; required with it, and never
#                     the same key. Unset in a test run: a second throwaway key pair. A key file's password is
#                     SDH_SET_COSIGN_PASSWORD (default COSIGN_PASSWORD). In Key Vault, give it a service principal
#                     of its own, SDH_SET_AZURE_CLIENT_ID and SDH_SET_AZURE_CLIENT_SECRET (default the AZURE_ ones),
#                     with the Key Vault Crypto User role on the set key alone, and the release's on its key alone.
#   SDH_TRANSFORMER   the healthcare-data-transformer folder (default: ../healthcare-data-transformer). It is built
#                     on this repository's libraries, so they are installed in the local Maven repository first.
#   SDH_DEBIAN_KEYRING, SDH_ADOPTIUM_KEYRING  the keyrings base-sources.py checks the sources' signatures with
#                     (Debian's: the debian-keyring package's, current and older, separated by colons; Adoptium's
#                     public key). Required with SDH_SIGNING_KEY; a test run without them only checks checksums.
#   SDH_SOURCES_CACHE where base-sources.py keeps its downloads (default ~/.cache/sdh-base-sources).
#   SDH_MAPPING, SDH_HARMONIZATION  the mapping and harmonization repositories, recorded in the provenance with
#                     the connectors' and the transformer's (defaults ../mapping, ../healthcare-data-harmonization).
#   SDH_SOURCE_BASE   the URI the provenance names the repositories under (default
#                     git+https://source.smiledigitalhealth.com/sdh), never a clone's remote.
#   SDH_REGISTRY      where images are pushed and signed, e.g. myregistry.azurecr.io/sdh. Unset: a throwaway
#                     registry (registry:2) on localhost:5000 inside the VM. Log in with `docker login` first; the
#                     credentials in ~/.docker/config.json are passed to cosign.
#
# Signatures are not uploaded to Sigstore's public transparency log (Rekor), which would publish the artifact digests
# and key fingerprint; verification therefore passes --insecure-ignore-tlog=true (the key is the trust anchor).
# cosign, syft and the registry run as pinned containers in the minikube VM (see minikube-env.sh); nothing is
# installed on the host.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COSIGN_IMAGE="gcr.io/projectsigstore/cosign:v2.4.1"
SYFT_IMAGE="anchore/syft:v1.54.1"
REGISTRY_IMAGE="registry:2.8.3"
APPS=(landing-connector file-connector convert-stage)
TRANSFORMER="$(cd "${SDH_TRANSFORMER:-$ROOT/../healthcare-data-transformer}" && pwd)"
TRANSFORM="$TRANSFORMER/transform-stage"
[[ -f "$TRANSFORM/pom.xml" ]] || { echo "No transform stage at $TRANSFORM: set SDH_TRANSFORMER" >&2; exit 1; }
OUT="$ROOT/target/release"

echo ">> Base images (docker/base-images.env)"
if ! "$ROOT/scripts/base-images.sh"; then
  if [[ "${SDH_ALLOW_STALE_BASE:-0}" == "1" ]]; then
    echo "   WARNING: signing with a stale base image (SDH_ALLOW_STALE_BASE=1)"
  else
    echo "   Update the pins, rebuild and re-run the image tests first (or set SDH_ALLOW_STALE_BASE=1)" >&2
    exit 1
  fi
fi

# The release's chain of custody (docs/security/CHAIN-OF-CUSTODY.md): the repositories it is built from, recorded in
# its provenance. A release is built from committed source only, so the commits named are what was built.
STARTED="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
EVIDENCE_REPOS=(--repo "connectors=$ROOT" --repo "transformer=$TRANSFORMER")
for extra in "mapping=${SDH_MAPPING:-$ROOT/../mapping}" \
  "harmonization=${SDH_HARMONIZATION:-$ROOT/../healthcare-data-harmonization}"; do
  [[ -d "${extra#*=}/.git" ]] && EVIDENCE_REPOS+=(--repo "${extra%%=*}=$(cd "${extra#*=}" && pwd)")
done
if [[ -n "${SDH_SIGNING_KEY:-}" ]]; then
  echo ">> Source committed"
  python3 -I "$ROOT/scripts/release-evidence.py" check-clean "${EVIDENCE_REPOS[@]}"
fi

if [[ "${SDH_SKIP_BUILD:-0}" != "1" ]]; then
  # Installed, not only verified: the transform stage is built on these libraries from the local repository.
  (cd "$ROOT" && ./mvnw -q -Pdist install -DskipTests)
  (cd "$TRANSFORMER" && ./mvnw -q -Pdist verify -DskipTests)
fi
VERSION="$(cd "$ROOT" && ./mvnw -q -N help:evaluate -Dexpression=project.version -DforceStdout)"
TRANSFORM_VERSION="$(cd "$TRANSFORMER" && ./mvnw -q -N help:evaluate -Dexpression=project.version -DforceStdout)"
# Each application's folder and version, for its tarball and jar SBOM.
declare -A APP_DIR=() APP_VERSION=()
for app in "${APPS[@]}"; do APP_DIR[$app]="$ROOT/$app"; APP_VERSION[$app]="$VERSION"; done
APPS+=(transform-stage)
APP_DIR[transform-stage]="$TRANSFORM"; APP_VERSION[transform-stage]="$TRANSFORM_VERSION"
for app in "${APPS[@]}"; do
  tarball="${APP_DIR[$app]}/target/$app-${APP_VERSION[$app]}-dist.tar.gz"
  [[ -f "$tarball" ]] || { echo "No tarball at $tarball; build with -Pdist" >&2; exit 1; }
done
# The WSTL set kit (WSTL-SET-KIT.md §11 question 2), which the transform stage's -Pdist build makes beside its own.
KIT_TARBALL="$TRANSFORM/target/wstl-set-kit-$TRANSFORM_VERSION.tar.gz"
[[ -f "$KIT_TARBALL" ]] || { echo "No WSTL set kit at $KIT_TARBALL; build the transformer with -Pdist" >&2; exit 1; }
# The product's FHIR package, at the version the transformer's pom gives it.
FHIR_PACKAGE_VERSION="$(cd "$TRANSFORMER" && ./mvnw -q -pl transform-stage help:evaluate \
  -Dexpression=fhir-package.version -DforceStdout)"
FHIR_PACKAGE="$TRANSFORM/target/com.smiledigitalhealth.sdh-$FHIR_PACKAGE_VERSION.tgz"
[[ -f "$FHIR_PACKAGE" ]] || { echo "No FHIR package at $FHIR_PACKAGE; build the transformer with -Pdist" >&2; exit 1; }
# Each released package is recorded, as signed, in the transformer's fhir-package/released/<v>/package: the next
# release's breaking-change check (FhirPackageCompatibilityTest, TRANSFORM-PROVENANCE.md §7.1) compares with it. A
# release whose package isn't recorded so is refused; a test run is only warned.
FHIR_RECORDED="$TRANSFORMER/fhir-package/released/$FHIR_PACKAGE_VERSION/package"
fhir_recorded() {  # the package folder or tarball given is the recorded release, file for file
  local from="$1" unpacked
  if [[ -f "$from" ]]; then
    unpacked="$(mktemp -d)"
    tar -xzf "$from" -C "$unpacked"
    from="$unpacked/package"
  fi
  diff -rq "$from" "$FHIR_RECORDED" >/dev/null 2>&1
  local same=$?
  [[ -z "${unpacked:-}" ]] || rm -r "$unpacked"
  return "$same"
}
fhir_unrecorded() {
  local message="The FHIR package $FHIR_PACKAGE_VERSION ($1) isn't recorded as released at $FHIR_RECORDED: copy"
  message+=" fhir-package/package there, commit it with the release, and build again (a version recorded already"
  message+=" with other content is a released one: raise fhir-package.version and package.json instead)"
  if [[ -n "${SDH_SIGNING_KEY:-}" ]]; then
    echo "$message" >&2; exit 1
  fi
  echo "Warning, test run only: $message" >&2
}
fhir_recorded "$TRANSFORMER/fhir-package/package" || fhir_unrecorded "fhir-package/package"

# The standards sets the release ships, each signed with the set key (PROVENANCE-RUNBOOKS.md R4): built here
# from the mapping repository the provenance names (committed, in a release), so the set shipped is the commit
# recorded; and the same bytes as the set the transformer was built and tested with, from the local Maven
# repository. The mapping build is reproducible (project.build.outputTimestamp), so a difference means the
# installed set came from other source: install the mapping project again.
STANDARDS_SETS=(ccda-us-core-6.1)
declare -A SET_MODULE=([ccda-us-core-6.1]=us-core-6.1)
MAPPING="$(cd "${SDH_MAPPING:-$ROOT/../mapping}" && pwd)"
MAPPING_VERSION="$(cd "$TRANSFORMER" && ./mvnw -q -N help:evaluate -Dexpression=mapping.version -DforceStdout)"
LOCAL_REPO="$(cd "$TRANSFORMER" && ./mvnw -q -N help:evaluate -Dexpression=settings.localRepository -DforceStdout)"
TRANSFORM_JAR="$TRANSFORM/target/transform-stage-$TRANSFORM_VERSION.jar"
[[ -f "$TRANSFORM_JAR" ]] || { echo "No transform stage jar at $TRANSFORM_JAR" >&2; exit 1; }
declare -A SET_FILE=() SET_STATEMENT=()
for set in "${STANDARDS_SETS[@]}"; do
  tested="$LOCAL_REPO/sdh/mapping/$set/$MAPPING_VERSION/$set-$MAPPING_VERSION.tar.gz"
  [[ -f "$tested" ]] \
    || { echo "No set at $tested: install the mapping project (mvn install) first" >&2; exit 1; }
  (cd "$MAPPING" && mvn -q -o -pl "${SET_MODULE[$set]}" package -DskipTests)
  SET_FILE[$set]="$MAPPING/${SET_MODULE[$set]}/target/$set-$MAPPING_VERSION.tar.gz"
  [[ -f "${SET_FILE[$set]}" ]] || { echo "The mapping build made no set at ${SET_FILE[$set]}" >&2; exit 1; }
  if ! cmp -s "$tested" "${SET_FILE[$set]}"; then
    message="The set $set built from $MAPPING differs from the one the transformer was tested with ($tested):"
    message+=" install the mapping project again, then build and test the transformer"
    [[ -n "${SDH_SIGNING_KEY:-}" ]] && { echo "$message" >&2; exit 1; }
    echo "Warning, test run only: $message" >&2
  fi
  # The stage's own statement of the set, which is what a pipeline checks the signature against.
  SET_STATEMENT[$set]="$(java -jar "$TRANSFORM_JAR" set-digest "${SET_FILE[$set]}")"
  [[ "${SET_STATEMENT[$set]}" == *"  $set@$MAPPING_VERSION" ]] \
    || { echo "The set ${SET_FILE[$set]} doesn't name itself $set@$MAPPING_VERSION" >&2; exit 1; }
done
if [[ -n "${SDH_SIGNING_KEY:-}" && -z "${SDH_SET_SIGNING_KEY:-}" ]]; then
  echo "A release signs the standards sets: set SDH_SET_SIGNING_KEY to the vendor's set-signing key" >&2; exit 1
fi
if [[ -n "${SDH_SIGNING_KEY:-}" && "$SDH_SIGNING_KEY" == "${SDH_SET_SIGNING_KEY:-}" ]]; then
  echo "SDH_SET_SIGNING_KEY is SDH_SIGNING_KEY: the set key must be a key of its own" >&2; exit 1
fi

source "$ROOT/scripts/minikube-env.sh"
if [[ "${SDH_SKIP_BUILD:-0}" != "1" ]]; then
  for app in "${APPS[@]}"; do
    target="$app"; [[ "$app" == transform-stage ]] && target="$TRANSFORM"   # a module of another project
    SDH_IT_STOP=0 SDH_SKIP_MAVEN=1 "$ROOT/scripts/build-image.sh" "$target" customer
    SDH_IT_STOP=0 SDH_SKIP_MAVEN=1 "$ROOT/scripts/build-image.sh" "$target" service
  done
fi

# Files reach the tool containers through a volume in the VM: the host's directories aren't mounted there.
WORK_VOL="sdh-sign-$$"
docker volume create "$WORK_VOL" >/dev/null
HELPER="$(docker create -v "$WORK_VOL:/work" busybox:1.37.0 true)"
LOCAL_REGISTRY=""
cleanup() {
  docker rm -f "$HELPER" >/dev/null 2>&1 || true
  docker volume rm "$WORK_VOL" >/dev/null 2>&1 || true
  [[ -n "$LOCAL_REGISTRY" ]] && docker rm -f "$LOCAL_REGISTRY" >/dev/null 2>&1 || true
  stop_vm_if_asked
}
trap cleanup EXIT
put() { docker cp "$1" "$HELPER:/work/$2" >/dev/null; }
get() { docker cp "$HELPER:/work/$1" "$2" >/dev/null; }
AZURE_ENV=()
for v in AZURE_TENANT_ID AZURE_CLIENT_ID AZURE_CLIENT_SECRET; do
  [[ -n "${!v:-}" ]] && AZURE_ENV+=(-e "$v")
done
# COSIGN_MAX_ATTACHMENT_SIZE: a blob attestation is checked against its file, which cosign otherwise limits to
# 128 MiB (the tarballs and the base's source archive are larger).
cosign() {
  docker run --rm --network host --user 0 -v "$WORK_VOL:/work" -w /work -e COSIGN_PASSWORD \
    -e COSIGN_MAX_ATTACHMENT_SIZE=2GiB \
    -e DOCKER_CONFIG=/work/.docker "${AZURE_ENV[@]}" "$COSIGN_IMAGE" "$@"
}
SYFT_ENV=()
syft() {
  docker run --rm --network host --user 0 -v "$WORK_VOL:/work" -w /work -e DOCKER_CONFIG=/work/.docker \
    "${SYFT_ENV[@]}" "$SYFT_IMAGE" "$@"
}

mkdir -p "$OUT"
rm -f "$OUT"/*
docker run --rm -v "$WORK_VOL:/work" busybox:1.37.0 mkdir -p /work/.docker >/dev/null
[[ -f "$HOME/.docker/config.json" ]] && put "$HOME/.docker/config.json" .docker/config.json

echo ">> Signing key"
if [[ -z "${SDH_SIGNING_KEY:-}" ]]; then
  echo "   SDH_SIGNING_KEY is unset: generating a throwaway key pair (testing only)"
  export COSIGN_PASSWORD="test-only-$$"
  cosign generate-key-pair >/dev/null 2>&1
  KEY="/work/cosign.key"
elif [[ "$SDH_SIGNING_KEY" == *"://"* ]]; then
  KEY="$SDH_SIGNING_KEY"   # a KMS reference: the private key stays in the KMS
else
  put "$SDH_SIGNING_KEY" cosign.key
  KEY="/work/cosign.key"
fi
cosign public-key --key "$KEY" > "$OUT/cosign.pub"
put "$OUT/cosign.pub" cosign.pub
echo "   public key: $OUT/cosign.pub"

echo ">> Set-signing key"
SET_PASSWORD="${SDH_SET_COSIGN_PASSWORD:-${COSIGN_PASSWORD:-}}"
# The set key's password, if a file; its own Azure principal, if given, so the release's can't sign sets.
cosign_set() {
  local COSIGN_PASSWORD="$SET_PASSWORD"
  local AZURE_CLIENT_ID="${SDH_SET_AZURE_CLIENT_ID:-${AZURE_CLIENT_ID:-}}"
  local AZURE_CLIENT_SECRET="${SDH_SET_AZURE_CLIENT_SECRET:-${AZURE_CLIENT_SECRET:-}}"
  export COSIGN_PASSWORD AZURE_CLIENT_ID AZURE_CLIENT_SECRET
  local AZURE_ENV=() v
  for v in AZURE_TENANT_ID AZURE_CLIENT_ID AZURE_CLIENT_SECRET; do
    [[ -n "${!v:-}" ]] && AZURE_ENV+=(-e "$v")
  done
  cosign "$@"
}
if [[ -z "${SDH_SET_SIGNING_KEY:-}" ]]; then
  echo "   SDH_SET_SIGNING_KEY is unset: generating a second throwaway key pair (testing only)"
  SET_PASSWORD="$COSIGN_PASSWORD"
  docker run --rm -v "$WORK_VOL:/work" busybox:1.37.0 mkdir -p /work/set >/dev/null
  docker run --rm --user 0 -v "$WORK_VOL:/work" -w /work/set -e COSIGN_PASSWORD="$SET_PASSWORD" "$COSIGN_IMAGE" \
    generate-key-pair >/dev/null 2>&1
  SET_KEY="/work/set/cosign.key"
elif [[ "$SDH_SET_SIGNING_KEY" == *"://"* ]]; then
  SET_KEY="$SDH_SET_SIGNING_KEY"
else
  docker run --rm -v "$WORK_VOL:/work" busybox:1.37.0 mkdir -p /work/set >/dev/null
  put "$SDH_SET_SIGNING_KEY" set/cosign.key
  SET_KEY="/work/set/cosign.key"
fi
cosign_set public-key --key "$SET_KEY" > "$OUT/set-signers.pem"
put "$OUT/set-signers.pem" set-signers.pem
key_digest() { openssl pkey -pubin -in "$1" -outform DER | sha256sum | cut -d' ' -f1; }
SET_KEY_DIGEST="$(key_digest "$OUT/set-signers.pem")"
# Compared by the keys themselves, not their names: two references may name one key.
if [[ "$SET_KEY_DIGEST" == "$(key_digest "$OUT/cosign.pub")" ]]; then
  echo "The set key is the release key: the set key must be a key of its own" >&2; exit 1
fi
echo "   public key: $OUT/set-signers.pem (sha256-$SET_KEY_DIGEST)"
# Each set version is signed by one published, active key for good (provenance-site.py set-status).
NEW_SETS=()
for set in "${STANDARDS_SETS[@]}"; do
  statement="$OUT/$set-$MAPPING_VERSION.statement"
  printf '%s\n' "${SET_STATEMENT[$set]}" > "$statement"
  if said="$(python3 -I "$ROOT/scripts/provenance-site.py" set-status "$statement" --signer "$SET_KEY_DIGEST" 2>&1)"
  then
    echo "   $said"
    [[ "$said" == *"not recorded" ]] && NEW_SETS+=("$set")
  elif [[ -n "${SDH_SIGNING_KEY:-}" ]]; then
    echo "$said" >&2; exit 1
  else
    echo "   Warning, test run only: $said"
  fi
done

echo ">> Registry"
if [[ -z "${SDH_REGISTRY:-}" ]]; then
  LOCAL_REGISTRY="sdh-test-registry-$$"
  docker run -d --name "$LOCAL_REGISTRY" -p 127.0.0.1:5000:5000 "$REGISTRY_IMAGE" >/dev/null
  REGISTRY="localhost:5000/sdh"
  SYFT_ENV=(-e SYFT_REGISTRY_INSECURE_USE_HTTP=true)   # cosign treats localhost as plain HTTP by itself
  echo "   SDH_REGISTRY is unset: throwaway registry at $REGISTRY (inside the VM)"
else
  REGISTRY="$SDH_REGISTRY"
fi

echo ">> Distribution tarballs"
TAR_NAMES=()
for app in "${APPS[@]}"; do
  tarball="${APP_DIR[$app]}/target/$app-${APP_VERSION[$app]}-dist.tar.gz"
  TAR_NAMES+=("$(basename "$tarball")")
  cp "$tarball" "$OUT/"
  cp "${APP_DIR[$app]}/target/sbom.cdx.json" "$OUT/$app-${APP_VERSION[$app]}-jar.cdx.json"
  put "$tarball" "$(basename "$tarball")"
  echo "   $(basename "$tarball")"
done
TAR_NAMES+=("$(basename "$KIT_TARBALL")")
cp "$KIT_TARBALL" "$OUT/"
put "$KIT_TARBALL" "$(basename "$KIT_TARBALL")"
echo "   $(basename "$KIT_TARBALL")"
# The package as built, not only its folder: what is signed is what the next release is compared with.
fhir_recorded "$FHIR_PACKAGE" || fhir_unrecorded "$(basename "$FHIR_PACKAGE")"
TAR_NAMES+=("$(basename "$FHIR_PACKAGE")")
cp "$FHIR_PACKAGE" "$OUT/"
put "$FHIR_PACKAGE" "$(basename "$FHIR_PACKAGE")"
echo "   $(basename "$FHIR_PACKAGE")"

: > "$OUT/image-digests.txt"
for image in landing-connector:$VERSION landing-connector-service:$VERSION split-stage:$VERSION \
  split-stage-service:$VERSION convert-stage:$VERSION convert-stage-service:$VERSION \
  transform-stage:$TRANSFORM_VERSION transform-stage-service:$TRANSFORM_VERSION wstl-set-kit:$TRANSFORM_VERSION; do
  name="${image%%:*}"; version="${image#*:}"
  local_tag="sdh/$name:$version"
  remote_tag="$REGISTRY/$name:$version"
  if [[ "$name" == wstl-set-kit ]]; then
    # Built from the stage's image as pushed, by digest, so the kit runs exactly the stage's signed code.
    SDH_IT_STOP=0 SDH_SKIP_MAVEN=1 SDH_STAGE_IMAGE="$STAGE_REF" "$ROOT/scripts/build-image.sh" "$TRANSFORM" kit
  fi
  echo ">> Image $local_tag"
  docker tag "$local_tag" "$remote_tag"
  docker push -q "$remote_tag" >/dev/null
  ref="$(docker inspect --format '{{range .RepoDigests}}{{println .}}{{end}}' "$remote_tag" | grep "^$REGISTRY/$name@" | head -n 1)"
  [[ -n "$ref" ]] || { echo "No digest for $remote_tag" >&2; exit 1; }
  echo "$ref" >> "$OUT/image-digests.txt"
  echo "   pushed: $ref"
  [[ "$name" != transform-stage ]] || STAGE_REF="$ref"
  # The image's own SBOM: OS packages and the Java components in app.jar.
  syft "registry:$ref" -q -o "cyclonedx-json=/work/$name.cdx.json"
  get "$name.cdx.json" "$OUT/$name-$version-image.cdx.json"
  echo "   SBOM: $name-$version-image.cdx.json"
done

# Pushed but not yet signed: an unsigned image doesn't verify, so nothing trusts it if the scan stops the release.
SDH_VULN_SCAN_IN_VM=1 "$ROOT/scripts/vuln-scan.sh" "$OUT"/*.cdx.json

# The source of the GPL and LGPL binaries the customer images redistribute (DESIGN.md §14.2, "Source of the base
# image"): every customer image is on the one pinned base, so its packages are read from each image and must agree;
# base-sources.py fetches and checks each package's source at its exact version and writes one archive per base
# digest, which is signed and verified below with the tarballs. A release checks every source's signature.
echo ">> Source of the customer images' base"
DISTROLESS_IMAGE="$(grep '^DISTROLESS_IMAGE=' "$ROOT/docker/base-images.env" | cut -d= -f2-)"
OS_PACKAGES=""
for image in landing-connector:$VERSION split-stage:$VERSION convert-stage:$VERSION \
  transform-stage:$TRANSFORM_VERSION wstl-set-kit:$TRANSFORM_VERSION; do
  container="$(docker create "sdh/$image")"
  docker cp "$container:/app/legal/os-packages.txt" "$OUT/.os-packages-${image%%:*}.txt" >/dev/null
  docker rm "$container" >/dev/null
  if [[ -z "$OS_PACKAGES" ]]; then
    OS_PACKAGES="$OUT/.os-packages-${image%%:*}.txt"
  elif ! cmp -s "$OS_PACKAGES" "$OUT/.os-packages-${image%%:*}.txt"; then
    echo "sdh/$image holds other OS packages than the rest: every customer image must be on the one base" >&2
    exit 1
  fi
done
[[ -z "${SDH_SIGNING_KEY:-}" ]] || export SDH_SOURCES_REQUIRE_SIGNATURES=1
python3 -I "$ROOT/scripts/base-sources.py" "$OS_PACKAGES" --base "$DISTROLESS_IMAGE" --out "$OUT"
SOURCES_NAME="sdh-base-sources-$(sed -E 's/.*@sha256:([0-9a-f]{12}).*/\1/' <<< "$DISTROLESS_IMAGE").tar"
rm -f "$OUT"/.os-packages-*.txt
chmod 0644 "$OUT/$SOURCES_NAME"
put "$OUT/$SOURCES_NAME" "$SOURCES_NAME"
TAR_NAMES+=("$SOURCES_NAME")

echo ">> Provenance and VEX"
# One provenance predicate for every artifact of the release (cosign puts each one's digest in its statement), and a
# VEX document per image and for the release, from the acceptances the scan just applied.
python3 -I "$ROOT/scripts/release-evidence.py" provenance --out "$OUT/provenance.json" "${EVIDENCE_REPOS[@]}" \
  --base-images "$ROOT/docker/base-images.env" \
  --source-base "${SDH_SOURCE_BASE:-git+https://source.smiledigitalhealth.com/sdh}" \
  --tool "cosign=$COSIGN_IMAGE" --tool "syft=$SYFT_IMAGE" \
  --param "version=$VERSION" --param "transformVersion=$TRANSFORM_VERSION" \
  --param "mappingVersion=$MAPPING_VERSION" --param "fhirPackageVersion=$FHIR_PACKAGE_VERSION" \
  --param "registry=$REGISTRY" --param "skipBuild=${SDH_SKIP_BUILD:-0}" \
  --param "allowStaleBase=${SDH_ALLOW_STALE_BASE:-0}" \
  --param "release=$([[ -n "${SDH_SIGNING_KEY:-}" ]] && echo true || echo false)" --started "$STARTED"
put "$OUT/provenance.json" provenance.json
python3 -I "$ROOT/scripts/release-evidence.py" vex --accepted "$ROOT/docker/vuln-accepted.yaml" --sboms "$OUT" \
  --images "$OUT/image-digests.txt" --tarballs "$OUT" --release "$VERSION" --out "$OUT"
for vex in "$OUT"/*.vex.json "$OUT/vex.json"; do put "$vex" "$(basename "$vex")"; done
# Each artifact signed as a blob also gets the provenance, attested with the release key.
BLOB_NAMES=("${TAR_NAMES[@]}")
for set in "${STANDARDS_SETS[@]}"; do BLOB_NAMES+=("$set-$MAPPING_VERSION.tar.gz"); done

echo ">> Signing"
for TAR_NAME in "${TAR_NAMES[@]}"; do
  cosign sign-blob --yes --key "$KEY" --tlog-upload=false --output-signature "/work/$TAR_NAME.sig" \
    "/work/$TAR_NAME" >/dev/null 2>&1
  get "$TAR_NAME.sig" "$OUT/$TAR_NAME.sig"
  chmod 0644 "$OUT/$TAR_NAME.sig"   # published alongside the tarball
  echo "   $TAR_NAME.sig"
done
# The FHIR package's registry signature: the release key over the statement's DSSE encoding, through cosign as the
# rest, so a key in Key Vault never leaves it; provenance-site.py makes the statement and the bundle.
FHIR_NAME="$(basename "$FHIR_PACKAGE")"
python3 -I "$ROOT/scripts/provenance-site.py" package-statement "$OUT/$FHIR_NAME" --out "$OUT/.fhir-statement" \
  --tool "sign-release.sh $TRANSFORM_VERSION" >/dev/null
put "$OUT/.fhir-statement.pae" fhir-statement.pae
cosign sign-blob --yes --key "$KEY" --tlog-upload=false --output-signature /work/fhir-statement.sig \
  /work/fhir-statement.pae >/dev/null 2>&1
get fhir-statement.sig "$OUT/.fhir-statement.sig"
python3 -I "$ROOT/scripts/provenance-site.py" package-bundle "$OUT/.fhir-statement" --sig "$OUT/.fhir-statement.sig" \
  --pub "$OUT/cosign.pub" --out "$OUT/$FHIR_NAME.sigstore.json" >/dev/null
rm -f "$OUT/.fhir-statement" "$OUT/.fhir-statement.pae" "$OUT/.fhir-statement.sig"
chmod 0644 "$OUT/$FHIR_NAME.sigstore.json"
echo "   $FHIR_NAME.sigstore.json, the registry's form"
for set in "${STANDARDS_SETS[@]}"; do
  base="$set-$MAPPING_VERSION"
  cp "${SET_FILE[$set]}" "$OUT/"
  put "$OUT/$base.statement" "$base.statement"
  # Over the statement, not the tarball: the statement names the set and its version, and the stage checks it.
  cosign_set sign-blob --yes --key "$SET_KEY" --tlog-upload=false --output-signature "/work/$base.tar.gz.sig" \
    "/work/$base.statement" >/dev/null 2>&1
  get "$base.tar.gz.sig" "$OUT/$base.tar.gz.sig"
  chmod 0644 "$OUT/$base.tar.gz.sig"
  echo "   $base.tar.gz.sig, with the set key"
done
# The release's VEX, signed as a file; each blob's provenance, attested (an in-toto statement naming the blob's
# digest, in a DSSE envelope).
cosign sign-blob --yes --key "$KEY" --tlog-upload=false --output-signature /work/vex.json.sig /work/vex.json \
  >/dev/null 2>&1
get vex.json.sig "$OUT/vex.json.sig"
chmod 0644 "$OUT/vex.json.sig"
echo "   vex.json.sig"
for blob in "${BLOB_NAMES[@]}"; do
  put "$OUT/$blob" "$blob"
  cosign attest-blob --yes --key "$KEY" --tlog-upload=false --type slsaprovenance1 \
    --predicate /work/provenance.json --output-signature "/work/$blob.provenance.json" "/work/$blob" >/dev/null 2>&1
  get "$blob.provenance.json" "$OUT/$blob.provenance.json"
  chmod 0644 "$OUT/$blob.provenance.json"
done
echo "   provenance attested to ${#BLOB_NAMES[@]} files"
while read -r ref; do
  name="${ref##*/}"; name="${name%@*}"
  # Signed by digest, never by tag, so the signature covers exactly these bytes.
  cosign sign --yes --key "$KEY" --tlog-upload=false "$ref" >/dev/null 2>&1
  cosign attest --yes --key "$KEY" --tlog-upload=false --type cyclonedx --predicate "/work/$name.cdx.json" \
    "$ref" >/dev/null 2>&1
  cosign attest --yes --key "$KEY" --tlog-upload=false --type slsaprovenance1 --predicate /work/provenance.json \
    "$ref" >/dev/null 2>&1
  vex="$(cd "$OUT" && ls "$name"-[0-9]*.vex.json)"
  cosign attest --yes --key "$KEY" --tlog-upload=false --type openvex --predicate "/work/$vex" "$ref" >/dev/null 2>&1
  echo "   $name, with its SBOM, provenance and VEX attested"
done < "$OUT/image-digests.txt"

echo ">> Verifying, as a customer would (public key only)"
failures=0
ok() { echo "   ok    $1"; }
bad() { echo "   FAIL  $1"; failures=$((failures + 1)); }
for TAR_NAME in "${TAR_NAMES[@]}"; do
  if cosign verify-blob --key /work/cosign.pub --insecure-ignore-tlog=true --signature "/work/$TAR_NAME.sig" \
    "/work/$TAR_NAME" >/dev/null 2>&1; then ok "$TAR_NAME signature (cosign)"; else bad "$TAR_NAME signature (cosign)"; fi
  # Without cosign: the signature is base64 ECDSA over the file's SHA-256.
  if base64 -d "$OUT/$TAR_NAME.sig" > "$OUT/.sig.der" \
    && openssl dgst -sha256 -verify "$OUT/cosign.pub" -signature "$OUT/.sig.der" "$OUT/$TAR_NAME" >/dev/null; then
    ok "$TAR_NAME signature (openssl)"; else bad "$TAR_NAME signature (openssl)"; fi
  rm -f "$OUT/.sig.der"
done
for set in "${STANDARDS_SETS[@]}"; do
  base="$set-$MAPPING_VERSION"
  if cosign verify-blob --key /work/set-signers.pem --insecure-ignore-tlog=true \
    --signature "/work/$base.tar.gz.sig" "/work/$base.statement" >/dev/null 2>&1
  then ok "$base set signature (cosign)"; else bad "$base set signature (cosign)"; fi
  # As the stage checks it: the signature over the statement it computes itself.
  if base64 -d "$OUT/$base.tar.gz.sig" > "$OUT/.sig.der" \
    && java -jar "$TRANSFORM_JAR" set-digest "$OUT/$base.tar.gz" \
    | openssl dgst -sha256 -verify "$OUT/set-signers.pem" -signature "$OUT/.sig.der" >/dev/null; then
    ok "$base set signature (openssl, statement remade)"; else bad "$base set signature (openssl, statement remade)"; fi
  # The two keys are kept apart: neither verifies what the other signed.
  if openssl dgst -sha256 -verify "$OUT/cosign.pub" -signature "$OUT/.sig.der" "$OUT/$base.statement" \
    >/dev/null 2>&1
  then bad "the release key rejects $base's signature"; else ok "the release key rejects $base's signature"; fi
  rm -f "$OUT/.sig.der"
done
# The registry's signature, as the registry checks it: against the release key, the package's sha512 and its name.
registry_check() {  # tgz, public key
  python3 -I "$ROOT/scripts/provenance-site.py" package-verify "$1" "$OUT/$FHIR_NAME.sigstore.json" --pub "$2" \
    >/dev/null 2>&1
}
if registry_check "$OUT/$FHIR_NAME" "$OUT/cosign.pub"; then ok "$FHIR_NAME registry signature"
else bad "$FHIR_NAME registry signature"; fi
if registry_check "$OUT/$FHIR_NAME" "$OUT/set-signers.pem"; then
  bad "the set key rejects $FHIR_NAME's registry signature"
else ok "the set key rejects $FHIR_NAME's registry signature"; fi
cp "$OUT/$FHIR_NAME" "$OUT/.tampered"
printf 'x' >> "$OUT/.tampered"
if registry_check "$OUT/.tampered" "$OUT/cosign.pub"; then bad "a changed package fails its registry signature"
else ok "a changed package fails its registry signature"; fi
rm -f "$OUT/.tampered"
TAR_NAME="${TAR_NAMES[0]}"
if base64 -d "$OUT/$TAR_NAME.sig" | openssl dgst -sha256 -verify "$OUT/set-signers.pem" -signature /dev/stdin \
  "$OUT/$TAR_NAME" >/dev/null 2>&1; then bad "the set key rejects $TAR_NAME's signature"
else ok "the set key rejects $TAR_NAME's signature"; fi
# A changed byte must fail.
cp "$OUT/$TAR_NAME" "$OUT/.tampered"
printf 'x' | dd of="$OUT/.tampered" bs=1 seek=1000 conv=notrunc status=none
if base64 -d "$OUT/$TAR_NAME.sig" | openssl dgst -sha256 -verify "$OUT/cosign.pub" -signature /dev/stdin \
  "$OUT/.tampered" >/dev/null 2>&1; then bad "a tampered tarball is rejected"; else ok "a tampered tarball is rejected"; fi
rm -f "$OUT/.tampered"
while read -r ref; do
  name="${ref##*/}"; name="${name%@*}"
  if cosign verify --key /work/cosign.pub --insecure-ignore-tlog=true "$ref" >/dev/null 2>&1; then
    ok "$name signature"; else bad "$name signature"; fi
  if cosign verify-attestation --key /work/cosign.pub --insecure-ignore-tlog=true --type cyclonedx "$ref" \
    >/dev/null 2>&1; then ok "$name SBOM attestation"; else bad "$name SBOM attestation"; fi
  for type in slsaprovenance1 openvex; do
    if cosign verify-attestation --key /work/cosign.pub --insecure-ignore-tlog=true --type "$type" "$ref" \
      >/dev/null 2>&1; then ok "$name $type attestation"; else bad "$name $type attestation"; fi
  done
done < "$OUT/image-digests.txt"
for blob in "${BLOB_NAMES[@]}"; do
  [[ -f "$OUT/$blob.provenance.json" ]] || continue
  if cosign verify-blob-attestation --key /work/cosign.pub --insecure-ignore-tlog=true --type slsaprovenance1 \
    --signature "/work/$blob.provenance.json" "/work/$blob" >/dev/null 2>&1
  then ok "$blob provenance"; else bad "$blob provenance"; fi
done
# Provenance names the blob it was attested to: another file fails against it.
if cosign verify-blob-attestation --key /work/cosign.pub --insecure-ignore-tlog=true --type slsaprovenance1 \
  --signature "/work/${BLOB_NAMES[0]}.provenance.json" "/work/${BLOB_NAMES[1]}" >/dev/null 2>&1
then bad "provenance is bound to its own file"; else ok "provenance is bound to its own file"; fi
if cosign verify-blob --key /work/cosign.pub --insecure-ignore-tlog=true --signature /work/vex.json.sig \
  /work/vex.json >/dev/null 2>&1; then ok "vex.json signature"; else bad "vex.json signature"; fi
# Another key must not verify.
docker run --rm -v "$WORK_VOL:/work" busybox:1.37.0 mkdir -p /work/other >/dev/null
docker run --rm --user 0 -v "$WORK_VOL:/work" -w /work/other -e COSIGN_PASSWORD=other "$COSIGN_IMAGE" \
  generate-key-pair >/dev/null 2>&1
first="$(head -n 1 "$OUT/image-digests.txt")"
if cosign verify --key /work/other/cosign.pub --insecure-ignore-tlog=true "$first" >/dev/null 2>&1; then
  bad "another key is rejected"; else ok "another key is rejected"; fi

echo
ls -1 "$OUT"
if ((failures == 0)); then echo ">> Signed and verified"; else echo ">> $failures check(s) failed"; exit 1; fi
if [[ -n "${SDH_SIGNING_KEY:-}" ]]; then
  # The hosted content is published from these signed files (PROVENANCE-MAINTENANCE.md §3, §4).
  echo ">> Next, for the hosted provenance content (PROVENANCE-MAINTENANCE.md §4), recorded for review:"
  echo "   python3 -I scripts/provenance-site.py record-package $OUT/$FHIR_NAME --sig $OUT/$FHIR_NAME.sig" \
    "--bundle $OUT/$FHIR_NAME.sigstore.json"
  echo "   python3 -I scripts/provenance-site.py record-release $TRANSFORM_VERSION" \
    "--package $FHIR_PACKAGE_VERSION --images $OUT/image-digests.txt --changes <what changed in the output>"
  for set in "${NEW_SETS[@]}"; do
    echo "   python3 -I scripts/provenance-site.py record-set $OUT/$set-$MAPPING_VERSION.tar.gz" \
      "--signature $OUT/$set-$MAPPING_VERSION.tar.gz.sig --signer $SET_KEY_DIGEST" \
      "--changes <what changed in the mapping>"
  done
  # The feed's entry in package-feeds.json lists the release key (PROVENANCE-RUNBOOKS.md Gap 2); a new release key
  # is added there, the old one kept with its expiry, before a release signs with it.
  echo ">> The release key as the feed's entry in package-feeds.json lists it (signing.keys):"
  python3 -I "$ROOT/scripts/provenance-site.py" feed-signing "$OUT/cosign.pub" --required | sed 's/^/   /'
fi
