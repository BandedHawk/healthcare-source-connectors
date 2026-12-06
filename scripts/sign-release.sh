#!/usr/bin/env bash
# Builds the release artifacts, generates their SBOMs, scans them for vulnerabilities and signs them, then verifies
# every signature (design §14.4, §14.5). Nothing is signed if a base image is stale or the scan fails its policy.
#
#   scripts/sign-release.sh                         # test run: throwaway key, throwaway registry in the VM
#   SDH_SIGNING_KEY=azurekms://<vault>.vault.azure.net/<key> SDH_REGISTRY=<registry>/sdh scripts/sign-release.sh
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
#   - the product's FHIR package (com.smiledigitalhealth.sdh-<v>.tgz, its own version, TRANSFORM-PROVENANCE.md
#     §7.1), which the transform stage's -Pdist build packs: a detached signature, as a tarball's. A release
#     (SDH_SIGNING_KEY set) is refused unless the package is recorded, file for file, in the transformer's
#     fhir-package/released/<v>/package, which the next release's breaking-change check compares with.
# After a release, the signed package and the release's page are recorded for hosting with
# scripts/provenance-site.py, as the last lines it prints say (PROVENANCE-MAINTENANCE.md §4).
# Writes to target/release/: the tarballs and their signatures, the public key (cosign.pub), the SBOMs (each jar,
# customer image and service image), their vulnerability reports (*.vulns.json, not published) and
# image-digests.txt.
#
# Environment:
#   SDH_SIGNING_KEY   cosign key reference. Unset: a throwaway key pair is generated for this run (testing only).
#                     Release: azurekms://<vault>.vault.azure.net/<key>; the private key never leaves Key Vault.
#                     Azure credentials come from AZURE_TENANT_ID, AZURE_CLIENT_ID and AZURE_CLIENT_SECRET (a service
#                     principal with the Key Vault Crypto User role on the key). A key file path also works, with
#                     COSIGN_PASSWORD.
#   SDH_TRANSFORMER   the healthcare-data-transformer folder (default: ../healthcare-data-transformer). It is built
#                     on this repository's libraries, so they are installed in the local Maven repository first.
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
cosign() {
  docker run --rm --network host --user 0 -v "$WORK_VOL:/work" -w /work -e COSIGN_PASSWORD \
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

echo ">> Signing"
for TAR_NAME in "${TAR_NAMES[@]}"; do
  cosign sign-blob --yes --key "$KEY" --tlog-upload=false --output-signature "/work/$TAR_NAME.sig" \
    "/work/$TAR_NAME" >/dev/null 2>&1
  get "$TAR_NAME.sig" "$OUT/$TAR_NAME.sig"
  chmod 0644 "$OUT/$TAR_NAME.sig"   # published alongside the tarball
  echo "   $TAR_NAME.sig"
done
while read -r ref; do
  name="${ref##*/}"; name="${name%@*}"
  # Signed by digest, never by tag, so the signature covers exactly these bytes.
  cosign sign --yes --key "$KEY" --tlog-upload=false "$ref" >/dev/null 2>&1
  cosign attest --yes --key "$KEY" --tlog-upload=false --type cyclonedx --predicate "/work/$name.cdx.json" \
    "$ref" >/dev/null 2>&1
  echo "   $name, with its SBOM attested"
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
TAR_NAME="${TAR_NAMES[0]}"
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
done < "$OUT/image-digests.txt"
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
  FHIR_NAME="$(basename "$FHIR_PACKAGE")"
  echo ">> Next, for the hosted provenance content (PROVENANCE-MAINTENANCE.md §4), recorded for review:"
  echo "   python3 -I scripts/provenance-site.py record-package $OUT/$FHIR_NAME --sig $OUT/$FHIR_NAME.sig"
  echo "   python3 -I scripts/provenance-site.py record-release $TRANSFORM_VERSION --build <the Device's version>" \
    "--package $FHIR_PACKAGE_VERSION --images $OUT/image-digests.txt --changes <what changed in the output>"
fi
