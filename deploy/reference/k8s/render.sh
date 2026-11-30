#!/usr/bin/env bash
# Renders one pipeline's manifests (README.md here, "Deploying"), from its values, into a new folder to apply:
#
#   deploy/reference/k8s/render.sh claims.env out/claims
#   kubectl apply -k out/claims
#
# The values file is values.env's form: NAME=value lines, read as data, never run. Each ${NAME} it names is filled
# in, in these manifests and in the stages' settings (../*-application.yml, ../network-policies.yaml); the
# ${SDH_...} in the settings are left for Spring, which reads them from the stage's Secret. The WSTL set is copied
# in: WSTL_SET and WSTL_DIGEST, or instead WSTL_BUNDLE, a .wstlset the WSTL set kit made, which gives both (run
# wstl-set verify on it first: this script checks only that it is a bundle). With WSTL_SIGNERS, a PEM file of the
# public keys whose signature a set needs, the pipeline itself checks the set's signature at every start
# (sdh.transform.wstl-signers): the bundle's, which it must then have, or WSTL_SIGNATURE's beside WSTL_SET. The
# folder must not exist yet. It holds no secret, and nothing is applied: the rendering is then built with kubectl
# kustomize, and refused if anything is left unfilled.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
die() { printf 'render.sh: %s\n' "$*" >&2; exit 2; }

[[ $# -eq 2 ]] || die "usage: render.sh <values file> <new folder>"
values="$1" out="$2"
[[ -f "$values" ]] || die "no values file: $values"
[[ ! -e "$out" ]] || die "$out exists: render into a new folder"
command -v envsubst >/dev/null || die "envsubst is needed (gettext)"
command -v kubectl >/dev/null || die "kubectl is needed"

names=()
declare -A seen=()
while IFS= read -r line || [[ -n "$line" ]]; do
  [[ -z "$line" || "$line" == \#* ]] && continue
  [[ "$line" =~ ^([A-Z][A-Z0-9_]*)=(.+)$ ]] || die "$values: not NAME=value: ${line%%=*}"
  name="${BASH_REMATCH[1]}" value="${BASH_REMATCH[2]}"
  [[ "$name" != SDH_* ]] || die "$values: $name is a stage's setting: it belongs in its Secret (secrets.sh)"
  [[ -z "${seen[$name]:-}" ]] || die "$values: $name is named twice"
  [[ "$value" != *'$'* && "$value" != *'"'* ]] || die "$values: $name: no \$ or \" in a value"
  seen[$name]=1
  names+=("$name")
  export "$name=$value"
done < "$values"
[[ ${#names[@]} -gt 0 ]] || die "$values names nothing"
[[ "${PIPELINE:-}" =~ ^[a-z][a-z0-9]{0,30}$ ]] || die "PIPELINE is lower-case letters and digits, from a letter"
[[ "${INTAKE:-}" == "$PIPELINE" ]] || die "INTAKE must be PIPELINE: the reference settings' sdh.landing.intake"
if [[ -n "${WSTL_BUNDLE:-}" ]]; then
  # A bundle (the WSTL set kit, WSTL-SET-KIT.md §7): a tar of the set, its digest line, its report and maybe its
  # signature, nothing else.
  [[ -z "${WSTL_SET:-}" && -z "${WSTL_DIGEST:-}" ]] || die "give WSTL_BUNDLE, or WSTL_SET and WSTL_DIGEST, not both"
  [[ -f "$WSTL_BUNDLE" ]] || die "no WSTL bundle: WSTL_BUNDLE=$WSTL_BUNDLE"
  members="$(tar -tf "$WSTL_BUNDLE" 2>/dev/null | LC_ALL=C sort | tr '\n' ' ')" || die "$WSTL_BUNDLE isn't a tar"
  [[ "$members" == "report.txt set.digest set.sig set.tar.gz " || "$members" == "report.txt set.digest set.tar.gz " ]] \
    || die "$WSTL_BUNDLE isn't a WSTL set bundle (wstl-set bundle makes one)"
  bundle="$(mktemp -d)"
  trap 'rm -rf "$bundle"' EXIT
  tar -xf "$WSTL_BUNDLE" -C "$bundle"
  read -r WSTL_DIGEST _ < "$bundle/set.digest"
  [[ "$WSTL_DIGEST" =~ ^[0-9a-f]{64}$ ]] || die "$WSTL_BUNDLE's set.digest isn't a digest line"
  [[ -z "${WSTL_SIGNATURE:-}" ]] || die "WSTL_SIGNATURE is for WSTL_SET: a bundle carries its own signature"
  if [[ -n "${WSTL_SIGNERS:-}" ]]; then
    [[ -f "$bundle/set.sig" ]] || die "$WSTL_BUNDLE isn't signed, and WSTL_SIGNERS asks the pipeline to check it"
    export WSTL_SIGNATURE="$bundle/set.sig"
  fi
  export WSTL_SET="$bundle/set.tar.gz" WSTL_DIGEST
  names+=(WSTL_DIGEST)
fi
if [[ -n "${WSTL_SIGNERS:-}" ]]; then
  [[ -f "$WSTL_SIGNERS" ]] || die "no signers' keys: WSTL_SIGNERS=$WSTL_SIGNERS"
  grep -q -- '-----BEGIN PUBLIC KEY-----' "$WSTL_SIGNERS" || die "WSTL_SIGNERS isn't a PEM file of public keys"
  ! grep -q -- 'PRIVATE KEY-----' "$WSTL_SIGNERS" || die "WSTL_SIGNERS holds a private key: give public keys only"
  [[ -f "${WSTL_SIGNATURE:-}" ]] || die "WSTL_SIGNERS needs the set's signature: WSTL_SIGNATURE, or a signed bundle"
elif [[ -n "${WSTL_SIGNATURE:-}" ]]; then
  die "WSTL_SIGNATURE without WSTL_SIGNERS: give the keys the pipeline checks it against"
fi
[[ -f "${WSTL_SET:-}" ]] || die "no WSTL set: WSTL_SET=${WSTL_SET:-}"
(( $(wc -c < "$WSTL_SET") <= 1048576 )) || die "the WSTL set is over 1 MiB, more than a ConfigMap holds"

shell_format="$(printf '${%s} ' "${names[@]}")"
mkdir -p "$out/wstl"
for f in "$HERE"/*.yaml "$HERE"/control-application.yml "$HERE"/../*-application.yml \
         "$HERE"/../network-policies.yaml; do
  envsubst "$shell_format" < "$f" > "$out/$(basename "$f")"
done
cp "$WSTL_SET" "$out/wstl/set.tar.gz"
if [[ -n "${WSTL_SIGNERS:-}" ]]; then
  # The signature and the signers' public keys go into the set's immutable ConfigMap beside it, and the transform
  # stage and its control API are told where they are; a set no signer signed then doesn't load.
  cp "$WSTL_SIGNATURE" "$out/wstl/set.sig"
  cp "$WSTL_SIGNERS" "$out/wstl/signers.pem"
  generator='files: [set.tar.gz=wstl/set.tar.gz]'
  signed='files: [set.tar.gz=wstl/set.tar.gz, set.sig=wstl/set.sig, signers.pem=wstl/signers.pem]'
  kustomization="$(<"$out/kustomization.yaml")"
  [[ "$kustomization" == *"$generator"* ]] || die "kustomization.yaml's transform-wstl isn't as render.sh expects"
  printf '%s\n' "${kustomization/"$generator"/"$signed"}" > "$out/kustomization.yaml"
  [[ "$(grep -v '^[[:space:]#]' "$out/kustomization.yaml" | grep -v '^$' | tail -1)" == patches: ]] \
    || die "kustomization.yaml's last section isn't patches, which render.sh adds to"
  for deployment in transform:transform-stage sdh-control-transform:control; do
    cat >> "$out/kustomization.yaml" <<PATCH
  - patch: |-
      apiVersion: apps/v1
      kind: Deployment
      metadata: { name: ${deployment%%:*} }
      spec:
        template:
          spec:
            containers:
              - name: ${deployment#*:}
                env:
                  - { name: SDH_TRANSFORM_WSTLSIGNATURE, value: /etc/sdh/wstl/set.sig }
                  - { name: SDH_TRANSFORM_WSTLSIGNERS, value: /etc/sdh/wstl/signers.pem }
PATCH
  done
elif [[ -n "${WSTL_BUNDLE:-}" ]]; then
  printf 'render.sh: the pipeline pins the set by its digest but will not check its signature; give\n' >&2
  printf 'render.sh: WSTL_SIGNERS to have it refuse a set none of the signers signed\n' >&2
fi

built="$(kubectl kustomize "$out")" || die "kubectl kustomize couldn't build $out"
left="$(grep -o '\${[A-Z][A-Z0-9_]*}' <<<"$built" | grep -v '^\${SDH_' | sort -u | tr '\n' ' ' || true)"
[[ -z "$left" ]] || die "not filled in by $values: $left"
printf 'render.sh: %s rendered; apply it with kubectl apply -k %s\n' "$PIPELINE" "$out"
