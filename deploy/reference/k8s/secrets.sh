#!/usr/bin/env bash
# Makes one pipeline's Secrets in its namespace (README.md here, "Deploying"), from a folder the key ceremony left
# (KEYS.md §2): never written in these manifests, a values file or shell history.
#
#   deploy/reference/k8s/secrets.sh claims /secure/claims
#
# The folder holds, each file readable by its owner only:
#   ca/postgres-ca.crt, ca/kafka-ca.crt   the database's and the broker's CAs, in every stage's keys
#   <stage>/<file>                        each stage's key files, KEY_FILES below: inbox key pairs, the next
#                                         stage's inbox public key, the previous stage's signing public key
#   <stage>.env                           each stage's environment, ENV_KEYS below, as NAME=value lines
#   control/<stage>.crt, <stage>.key      each control API's TLS certificate and key
#                                         (CONTROL-API-DEPLOYMENT.md §2.1)
#   keda.env                              KEDA's Kafka login: username=keda-<pipeline> and password=...
# for the stages landing, splitter, convert and transform, and control/ for landing, split, convert and transform.
# Each Secret is <stage>-keys (mounted at /run/secrets), <stage>-env (the environment), sdh-control-<stage>-tls and
# keda-kafka. Applied server side, so no copy of a Secret's data is kept in an annotation. Running it again
# replaces each Secret; restart the Deployments that use one (kubectl rollout restart) to take it up.
set -euo pipefail

# The files each stage's settings name under /run/secrets (../*-application.yml), beside the CAs.
CA_FILES="postgres-ca.crt kafka-ca.crt"
declare -A KEY_FILES=(
  [landing]="splitter-inbox.pem"
  [splitter]="recipient.pem inbox.pem inbox-public.pem landing-signer.pem"
  [convert]="recipient.pem inbox.pem inbox-public.pem split-signer.pem"
  [transform]="recipient.pem inbox.pem inbox-public.pem convert-signer.pem"
)
# The environment each stage's settings read: its database password, its Kafka login (the SCRAM JAAS line,
# DEPLOYMENT.md "Broker rights"), and for a stage with an inbox, its private key's passphrase.
declare -A ENV_KEYS=(
  [landing]="SDH_LEASE_JDBC_PASSWORD SDH_KAFKA_JAAS"
  [splitter]="SDH_LEASE_JDBC_PASSWORD SDH_KAFKA_JAAS SDH_CRYPTO_KEYS_INBOX_PASSPHRASE"
  [convert]="SDH_LEASE_JDBC_PASSWORD SDH_KAFKA_JAAS SDH_CRYPTO_KEYS_INBOX_PASSPHRASE"
  [transform]="SDH_LEASE_JDBC_PASSWORD SDH_KAFKA_JAAS SDH_CRYPTO_KEYS_INBOX_PASSPHRASE"
)
CONTROLS="landing split convert transform"

die() { printf 'secrets.sh: %s\n' "$*" >&2; exit 2; }

[[ $# -eq 2 ]] || die "usage: secrets.sh <pipeline> <folder>"
pipeline="$1" dir="$2"
[[ "$pipeline" =~ ^[a-z][a-z0-9]{0,30}$ ]] || die "a pipeline's name is lower-case letters and digits"
[[ -d "$dir" ]] || die "no folder: $dir"
ns="sdh-$pipeline"
kubectl get namespace "$ns" >/dev/null || die "no namespace $ns: render and apply the manifests first"

# private <file>: the file is there, and only its owner may read it.
private() {
  [[ -f "$1" ]] || die "missing: $1"
  local mode
  mode="$(stat -c '%a' "$1")"
  [[ "$mode" =~ ^[4-7]00$ ]] || die "$1 is readable by others (mode $mode): chmod 600 it"
}

# env_keys <file> <names>: the file names exactly those, each once, each with a value. Names only are read here.
env_keys() {
  local file="$1" want got
  want="$(tr ' ' '\n' <<<"$2" | sort)"
  got="$(grep -v -e '^#' -e '^$' "$file" | sed -n 's/^\([A-Za-z][A-Za-z0-9_]*\)=.\{1,\}$/\1/p' | sort)"
  [[ "$(grep -cv -e '^#' -e '^$' "$file")" -eq "$(wc -l <<<"$want")" && "$got" == "$want" ]] \
    || die "$file must set exactly, each with a value: $2"
}

apply() {  # <kubectl create secret args>...
  kubectl -n "$ns" create secret "$@" --dry-run=client -o yaml \
    | kubectl apply --server-side --field-manager=sdh-secrets --force-conflicts -f - >/dev/null
}

# Everything is checked before anything is applied, so a missing file leaves the Secrets as they were.
for ca in $CA_FILES; do private "$dir/ca/$ca"; done
for stage in landing splitter convert transform; do
  for f in ${KEY_FILES[$stage]}; do private "$dir/$stage/$f"; done
  private "$dir/$stage.env"
  env_keys "$dir/$stage.env" "${ENV_KEYS[$stage]}"
done
for stage in $CONTROLS; do private "$dir/control/$stage.crt"; private "$dir/control/$stage.key"; done
private "$dir/keda.env"
env_keys "$dir/keda.env" "username password"
grep -qx "username=keda-$pipeline" "$dir/keda.env" \
  || die "$dir/keda.env: KEDA's user is keda-$pipeline (kafka-acls.sh)"

for stage in landing splitter convert transform; do
  args=()
  for ca in $CA_FILES; do args+=("--from-file=$ca=$dir/ca/$ca"); done
  for f in ${KEY_FILES[$stage]}; do args+=("--from-file=$f=$dir/$stage/$f"); done
  apply generic "$stage-keys" "${args[@]}"
  apply generic "$stage-env" "--from-env-file=$dir/$stage.env"
  printf 'secrets.sh: %s-keys, %s-env\n' "$stage" "$stage"
done
for stage in $CONTROLS; do
  apply tls "sdh-control-$stage-tls" "--cert=$dir/control/$stage.crt" "--key=$dir/control/$stage.key"
  printf 'secrets.sh: sdh-control-%s-tls\n' "$stage"
done
# kubectl takes --from-env-file alone, with no --from-file or --from-literal beside it (found on EKS 2026-12-01),
# so the login's two values become files in a folder only this user can read, gone when the script ends; the
# password never goes on a command line.
keda="$(mktemp -d)"
trap 'rm -rf "$keda"' EXIT
sed -n 's/^username=//p' "$dir/keda.env" | tr -d '\n' > "$keda/username"
sed -n 's/^password=//p' "$dir/keda.env" | tr -d '\n' > "$keda/password"
apply generic keda-kafka "--from-file=username=$keda/username" "--from-file=password=$keda/password" \
  --from-literal=sasl=scram_sha512 --from-literal=tls=enable "--from-file=ca=$dir/ca/kafka-ca.crt"
printf 'secrets.sh: keda-kafka\n'
