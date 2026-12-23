#!/usr/bin/env bash
# Client certificates' revocation over the cluster's network, on the harness pipeline's landing node (docs/AWS-SESSION-
# PLAN.md, P5; DESIGN.md (jm)): lists fetched from the address a certificate names, OCSP asked of the responder it
# names. Run it with the harness pipeline up (poc.sh harness-up), before or after scripts/harness.sh aws.
#
#   revocation.sh check [alerts]   all of it, in this order; with alerts, also waits until the two revocation alerts
#                                  fire (alerts.sh; SdhCrlFetchFailing is held for 15 minutes, and stays quiet for an
#                                  hour after a list was fetched, so nothing is served until it has fired)
#     1. The list server and responder down: a good client of each CA is refused (fails closed).
#     2. Both up: the same two clients are let in.
#     3. A client on the fetched list, and one the responder says is revoked, are refused.
#   revocation.sh down             the landing node's settings as they were, and the pod gone; check ends with it
#
# Two CAs are made afresh each run, trusted beside the harness's own: one publishes a list, the other only answers
# OCSP. One CA wouldn't do: the node uses a CA's list, once fetched, for all of its certificates, and never asks
# further. Every client has the harness producer's name, so that only its status can refuse it. Prints statuses only.
# Sourced by scripts/sandbox.sh revocation-check, with its own rev_kc and rev_alert.
set -euo pipefail

REV_HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REV_ROOT="$(cd "$REV_HERE/../../../.." && pwd)"
REV_STATE="${SDH_POC_STATE:-$HOME/.local/state/sdh-poc}"
REV_DIR="$REV_STATE/harness/revocation"
REV_NS=sdh-harness
REV_CLIENT="/O=SDH PoC Harness/CN=harness-producer"
REV_SERVER_CA="$REV_STATE/harness/pki/ca.crt"         # the landing node's certificate's
REV_PRODUCERS_CA="$REV_STATE/harness/pki/ca.crt"      # the producers' CA the node trusts already
REV_BUSYBOX=public.ecr.aws/docker/library/busybox:1.37.0
REV_PORT=18456
REV_FAILED=0

rev_say() { printf '>> %s\n' "$*"; }
rev_ok() { printf '  ok   %s\n' "$*"; }
rev_fail() { printf '  FAIL %s\n' "$*"; REV_FAILED=1; }
rev_kc() { kubectl -n "$REV_NS" "$@"; }
rev_alert() { "$REV_HERE/../infra/alerts.sh" wait "$1" "$2"; }   # <alert> <minutes>

rev_issue() {  # <ca stem> <stem> <subject> <extensions>
  (umask 077; openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "$3" -keyout "$REV_DIR/$2.key" \
    -out "$REV_DIR/$2.csr" 2>/dev/null)
  openssl x509 -req -in "$REV_DIR/$2.csr" -CA "$REV_DIR/$1.crt" -CAkey "$REV_DIR/$1.key" -days 7 \
    -set_serial "0x$(openssl rand -hex 8 | sed 's/^./4/')" -extfile <(printf '%s\n' "$4") \
    -out "$REV_DIR/$2.crt" 2>/dev/null
}
rev_index() {  # <V | R> <stem>: the certificate's line in a CA's index
  local crt="$REV_DIR/$2.crt" ends serial
  ends="$(date -u -d "$(openssl x509 -in "$crt" -noout -enddate | cut -d= -f2)" +%y%m%d%H%M%SZ)"
  serial="$(openssl x509 -in "$crt" -noout -serial | cut -d= -f2)"
  printf '%s\t%s\t%s\t%s\tunknown\t%s\n' "$1" "$ends" "$([[ "$1" == V ]] || date -u -d '1 minute ago' +%y%m%d%H%M%SZ)" \
    "$serial" "$REV_CLIENT"
}

rev_pki() {
  local ca d="$REV_DIR" at="revocation.$REV_NS.svc"
  mkdir -p "$d"; chmod 700 "$d"
  for ca in lists ocsp; do
    (umask 077; openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 7 \
      -subj "/O=SDH PoC Harness/CN=Revocation check CA ($ca)" -addext "keyUsage=critical,keyCertSign,cRLSign" \
      -keyout "$d/$ca.key" -out "$d/$ca.crt" 2>/dev/null)
  done
  for ca in good revoked; do
    rev_issue lists "lists-$ca" "$REV_CLIENT" "extendedKeyUsage=clientAuth
crlDistributionPoints=URI:http://$at/clients.crl"
    rev_issue ocsp "ocsp-$ca" "$REV_CLIENT" "extendedKeyUsage=clientAuth
authorityInfoAccess=OCSP;URI:http://$at:2560"
  done
  rev_issue ocsp responder "/O=SDH PoC Harness/CN=Revocation check responder" "extendedKeyUsage=OCSPSigning
noCheck=ignored"
  { rev_index V lists-good; rev_index R lists-revoked; } > "$d/lists-index.txt"
  { rev_index V ocsp-good; rev_index R ocsp-revoked; } > "$d/index.txt"
  echo 1000 > "$d/crlnumber"
  printf '%s\n' '[ ca ]' 'default_ca = check' '[ check ]' "database = $d/lists-index.txt" "crlnumber = $d/crlnumber" \
    "certificate = $d/lists.crt" "private_key = $d/lists.key" 'default_md = sha256' > "$d/openssl.cnf"
  openssl ca -config "$d/openssl.cnf" -gencrl -crldays 7 -out "$d/clients.crl" 2>/dev/null
  cat "$REV_PRODUCERS_CA" "$d/lists.crt" "$d/ocsp.crt" > "$d/trusted.pem"
}

rev_apply() { rev_kc create "$@" --dry-run=client -o yaml | rev_kc apply -f - >/dev/null; }
rev_restart() {
  rev_kc rollout restart deploy/landing >/dev/null
  rev_kc rollout status deploy/landing --timeout=420s >/dev/null || { rev_fail "the landing node didn't start"
                                                                     rev_kc logs deploy/landing --tail=20; return 1; }
}

rev_up() {
  local d="$REV_DIR"
  rev_kc get deploy/landing >/dev/null 2>&1 \
    || { echo "revocation.sh: no harness pipeline: harness-up first" >&2; return 1; }
  rev_pki
  rev_apply configmap revocation-lists --from-file=clients.crl="$d/clients.crl"
  rev_apply secret generic revocation-responder --from-file=index.txt="$d/index.txt" --from-file=ca.crt="$d/ocsp.crt" \
    --from-file=responder.crt="$d/responder.crt" --from-file=responder.key="$d/responder.key"
  # shellcheck disable=SC2016
  K8S_NS="$REV_NS" BUSYBOX="$REV_BUSYBOX" envsubst '$K8S_NS $BUSYBOX' < "$REV_HERE/revocation.yaml" \
    | rev_kc apply -f - >/dev/null
  # Over the node's settings, by its environment, so that taking them away again is all there is to undo.
  rev_kc patch secret landing-keys --type=merge \
    -p "{\"data\": {\"revocation-cas.pem\": \"$(base64 -w0 "$d/trusted.pem")\"}}" >/dev/null
  rev_kc patch secret landing-env --type=merge -p '{"stringData": {
    "SDH_LANDING_HTTP_MTLS_TRUSTEDCAS": "/run/secrets/revocation-cas.pem",
    "SDH_LANDING_HTTP_MTLS_CRLFETCH": "true", "SDH_LANDING_HTTP_MTLS_OCSP": "true"}}' >/dev/null
  rev_restart
}

rev_cmd_down() {
  local key
  rev_kc delete deploy/revocation svc/revocation networkpolicy/revocation-from-landing \
    networkpolicy/landing-to-revocation configmap/revocation-lists secret/revocation-responder \
    --ignore-not-found >/dev/null
  for key in SDH_LANDING_HTTP_MTLS_TRUSTEDCAS SDH_LANDING_HTTP_MTLS_CRLFETCH SDH_LANDING_HTTP_MTLS_OCSP; do
    rev_kc patch secret landing-env --type=json -p "[{\"op\": \"remove\", \"path\": \"/data/$key\"}]" >/dev/null 2>&1 \
      || true
  done
  rev_kc patch secret landing-keys --type=json -p '[{"op": "remove", "path": "/data/revocation-cas.pem"}]' \
    >/dev/null 2>&1 || true
  rev_restart && rev_say "the landing node's settings are as they were"
}

# rev_push <client>: a small document pushed with its certificate; the HTTP status, 000 for a refused handshake.
rev_push() {
  local forward tries=0 status
  rev_kc port-forward svc/landing "$REV_PORT:8443" >/dev/null 2>&1 &
  forward=$!
  until (exec 3<>"/dev/tcp/127.0.0.1/$REV_PORT") 2>/dev/null; do
    ((++tries < 60)) || { echo "no forward"; kill "$forward"; return; }
    sleep 0.5
  done
  status="$(curl -sS --max-time 60 --cacert "$REV_SERVER_CA" --cert "$REV_DIR/$1.crt" --key "$REV_DIR/$1.key" \
    --resolve "landing.$REV_NS.svc:$REV_PORT:127.0.0.1" -H 'Content-Type: application/octet-stream' \
    --data-binary "<revocation-check client=\"$1\" at=\"$(date -u +%s)\"/>" -o /dev/null -w '%{http_code}' \
    "https://landing.$REV_NS.svc:$REV_PORT/intakes/harness/items" 2>/dev/null)" || true
  pkill -P "$forward" 2>/dev/null || true; kill "$forward" 2>/dev/null || true   # minikube's kubectl is a child
  wait "$forward" 2>/dev/null || true
  echo "$status"
}
rev_let_in() {  # <client> <what>
  local status; status="$(rev_push "$1")"
  if [[ "$status" == 2?? ]]; then rev_ok "$2 is let in ($status)"; else rev_fail "$2 isn't let in ($status)"; fi
}
# rev_refused <client> <what> <audit event> <source>: refused in the handshake, and audited so since: a refusal for
# want of a network is told from one for the certificate. Audited at most once a minute for each result.
rev_refused() {
  local since status tries=0
  sleep 61
  since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  status="$(rev_push "$1")"
  [[ "$status" == 000 ]] || { rev_fail "$2 isn't refused ($status)"; return; }
  until rev_kc logs deploy/landing --since-time="$since" 2>/dev/null | grep -E "(^|[] ])$3( |\$)" | grep -qw "$4"; do
    ((++tries < 10)) || { rev_fail "$2 is refused, but not audited as $3 ($4)"; return; }
    sleep 2
  done
  rev_ok "$2 is refused, audited as $3 ($4)"
}

rev_cmd_check() {
  rev_say "Two CAs, four clients; the landing node set to fetch lists and ask OCSP"
  rev_up || return 1
  rev_say "1. The list server and responder down"
  rev_refused lists-good "a good client whose list can't be fetched" tls.revocation_unavailable none
  rev_refused ocsp-good "a good client whose responder can't be reached" tls.revocation_unavailable none
  if [[ "${1:-}" == alerts ]]; then
    rev_alert SdhClientRevocationUnavailable 10 && rev_ok "SdhClientRevocationUnavailable fires" \
      || rev_fail "SdhClientRevocationUnavailable doesn't fire"
    rev_alert SdhCrlFetchFailing 30 && rev_ok "SdhCrlFetchFailing fires" || rev_fail "SdhCrlFetchFailing doesn't fire"
  fi
  rev_say "2. Both up"
  rev_kc scale deploy/revocation --replicas=1 >/dev/null
  rev_kc rollout status deploy/revocation --timeout=300s >/dev/null || { rev_fail "the pod didn't start"
    rev_kc get pods -l app=revocation; rev_kc logs deploy/revocation --all-containers --tail=10
    rev_cmd_down; return 1; }
  sleep 61   # a list whose fetch failed is asked for again after a minute
  rev_let_in lists-good "a good client, by the fetched list,"
  rev_let_in ocsp-good "a good client, by the responder,"
  rev_say "3. Revoked"
  rev_refused lists-revoked "a client on the fetched list" tls.certificate_revoked crl
  rev_refused ocsp-revoked "a client the responder says is revoked" tls.certificate_revoked ocsp
  rev_cmd_down || true
  if ((REV_FAILED)); then rev_say "revocation check FAILED"; else rev_say "revocation check PASSED"; fi
  return "$REV_FAILED"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  export KUBECONFIG="$REV_STATE/kubeconfig"   # always the PoC's, never a sandbox's
  export AWS_PROFILE="${AWS_PROFILE:-claude-poc}" AWS_REGION=us-east-2
  command="${1:-}"
  if [[ -z "$command" ]] || ! declare -F "rev_cmd_$command" >/dev/null; then
    sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 2
  fi
  shift
  "rev_cmd_$command" "$@"
fi
