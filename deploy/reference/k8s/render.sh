#!/usr/bin/env bash
# Renders one pipeline's manifests (README.md here, "Deploying"), from its values, into a new folder to apply:
#
#   deploy/reference/k8s/render.sh claims.env out/claims
#   kubectl apply -k out/claims
#
# The values file is values.env's form: NAME=value lines, read as data, never run. Each ${NAME} it names is filled
# in, in these manifests and in the stages' settings (../*-application.yml, ../network-policies.yaml); the
# ${SDH_...} in the settings are left for Spring, which reads them from the stage's Secret. The WSTL set is copied
# in. The folder must not exist yet. It holds no secret, and nothing is applied: the rendering is then built with
# kubectl kustomize, and refused if anything is left unfilled.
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
[[ -f "${WSTL_SET:-}" ]] || die "no WSTL set: WSTL_SET=${WSTL_SET:-}"
(( $(wc -c < "$WSTL_SET") <= 1048576 )) || die "the WSTL set is over 1 MiB, more than a ConfigMap holds"

shell_format="$(printf '${%s} ' "${names[@]}")"
mkdir -p "$out/wstl"
for f in "$HERE"/*.yaml "$HERE"/control-application.yml "$HERE"/../*-application.yml \
         "$HERE"/../network-policies.yaml; do
  envsubst "$shell_format" < "$f" > "$out/$(basename "$f")"
done
cp "$WSTL_SET" "$out/wstl/set.tar.gz"

built="$(kubectl kustomize "$out")" || die "kubectl kustomize couldn't build $out"
left="$(grep -o '\${[A-Z][A-Z0-9_]*}' <<<"$built" | grep -v '^\${SDH_' | sort -u | tr '\n' ' ' || true)"
[[ -z "$left" ]] || die "not filled in by $values: $left"
printf 'render.sh: %s rendered; apply it with kubectl apply -k %s\n' "$PIPELINE" "$out"
