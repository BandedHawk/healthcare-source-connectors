#!/usr/bin/env bash
# The lockbox and the restore's checks on the PoC's pipeline, during a session (docs/AWS-SESSION-PLAN.md, P3), with
# SDH_POC_PRIVACY=1. The register is worked through the custodian's signed feed and the stages' own command lines; an
# override is a control API operation only, so control-up gives the transform stage one, for as long as it is needed.
#
#   lockbox.sh people <manifest.json> <dir> [n]   the first n (10) patients with many documents of a distinct load
#                                                 (SDH_LOAD_DISTINCT=1), a file of identifier each: <dir>/<i>.id
#   lockbox.sh feed <name>=<id file>[:inactive]...     a signed file of restrictions, or withdrawals, put in the feed's
#                                                 folder; waits until it is read. A name is of your choosing
#   lockbox.sh add <name>=<id file>               one restriction, through the transform stage's CLI
#   lockbox.sh withdraw <name>                    one withdrawn, through the CLI
#   lockbox.sh status                             the register: restrictions, passes' times, records held, feed's files
#   lockbox.sh settled [minutes]                  waits (60) until no restriction is resolving
#   lockbox.sh kept [minutes]                     waits (5) until every change is in the control log: do it before
#                                                 the database is taken back
#   lockbox.sh save <file>                        the register's versions, to compare after a restore
#   lockbox.sh restored <file>                    whether every version saved is there again, the same
#   lockbox.sh restore-check [stage]...           with the stages stopped (poc.sh db-restore leaves them so): each
#   lockbox.sh restore-repair <ticket> [stage]... stage's check, or repair, in a pod of its own. Every stage unless
#                                                 named: landing split convert transform
#   lockbox.sh rekeyed <restrictions | restrictions-2>     after apply.sh with SDH_RESTRICTIONS_KEY: waits until every
#                                                 sealed row is under that key, then that the next run moves nothing
#   lockbox.sh control-up | control-down          the transform stage's control API, by client certificate
#   lockbox.sh override <name> [minutes]          an operator's override of a restriction, for 15 minutes; needs
#                                                 control-up
#   lockbox.sh overrides                          the overrides by state
#   lockbox.sh audit [stage]...                   each stage's audit journal since yesterday held to its locked copy in
#                                                 the audit archive (audit-verify --archive), in a pod of its own, timed
#   lockbox.sh receipts <period>                  a receipt for every record gold holds of the period (its start, as
#                                                 2026-12-27T00:00:00Z), by scripts/fhir-loader.py; needs control-up
#   lockbox.sh access-log <id file> <from> <to> <span from> <span to>     a patient's access log, without and with the
#                                                 archive, and a span's (four eyes), timed; needs control-up
#   lockbox.sh admin <stage> <command> <argument>...   any operator command of a stage, in a pod of its own: in the
#                                                 stage's it could pass the container's memory, and stop the stage
#   lockbox.sh drill refused | unreadable | stuck      what each lockbox alert is for, caused: a feed file signed by a
#                                                 stranger; the stage's role without its rights on the register (its
#                                                 batches fail and are tried again); the passes over stored records
#                                                 never noted, so a restriction added after it stays resolving
#   lockbox.sh drill-end                          the last two undone. Always run it afterwards
#
# Prints counts, states and times, and the names given here: never an identifier, a value or a Consent. Sourced by
# scripts/sandbox.sh lockbox-session-check, which tries all of it there with its own lbx_db, lbx_put and lbx_kek_ref.
set -euo pipefail

LBX_HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LBX_ROOT="$(cd "$LBX_HERE/../../../.." && pwd)"
LBX_STATE="${SDH_POC_STATE:-$HOME/.local/state/sdh-poc}"
LBX_P="${SDH_PIPELINE:-ccda-push}"
LBX_REASON="PoC session: the lockbox"
LBX_MEMORY="${SDH_ONEOFF_MEMORY:-2Gi}"       # a repair walks every file of its tables
LBX_PORT="${SDH_LOCKBOX_PORT:-18455}"

lbx_say() { printf '>> %s\n' "$*"; }
lbx_die() { printf 'lockbox.sh: %s\n' "$*" >&2; return 1; }

# --- What differs between AWS and the sandbox ----------------------------------------------------------------------

lbx_kc() { kubectl "$@"; }
lbx_db() { lbx_kc -n sdh-infra exec postgres-0 -c postgres -- psql -U postgres -d sdh -At -F' | ' -c "$1"; }
lbx_put() {  # <file> <name>: into the consent feed's folder
  aws s3 cp --only-show-errors "$1" "s3://sdh-poc-intake-493469777520/consents/$LBX_P/$2"
}
lbx_kek_ref() {  # <restrictions | restrictions-2>: the key's name as a sealed row has it, which KMS answers with
  aws kms describe-key --key-id "alias/sdh-poc-$LBX_P-$1" --query KeyMetadata.Arn --output text
}

# --- Helpers -------------------------------------------------------------------------------------------------------

lbx_schema() { echo "transform_${LBX_P//-/_}"; }
lbx_name() { echo "urn:sdh:poc-lockbox|$1"; }
lbx_named() {  # <name>: only what can go into SQL and a file's name
  [[ "$1" =~ ^[A-Za-z0-9._-]{1,64}$ ]] || lbx_die "a restriction's name is letters, digits, . _ and -: $1"
}
lbx_where() {  # <stage>: its namespace and Deployment
  case "$1" in
    landing) echo "sdh-$LBX_P landing" ;; split) echo "sdh-$LBX_P splitter" ;; convert) echo "sdh-$LBX_P convert" ;;
    transform) echo "sdh-fhir transform-$LBX_P" ;;
    *) lbx_die "a stage is landing, split, convert or transform: $1" ;;
  esac
}
lbx_until() {  # <minutes> <command>...: until it succeeds
  local end=$((SECONDS + $1 * 60)); shift
  until "$@"; do ((SECONDS < end)) || return 1; sleep 5; done
}
lbx_none() { [[ "$(lbx_db "$1")" == 0 ]]; }   # <a count's SQL>

# A Consent for each restriction, from scripts/lockbox-check.py's feed: a Bundle of them.
lbx_bundle() {  # <out> <name>=<id file>[:inactive]...
  local out="$1" each named=(); shift
  for each in "$@"; do
    [[ "$each" == *=* ]] || lbx_die "<name>=<id file>[:inactive]: $each" || return
    lbx_named "${each%%=*}" || return
    named+=("$(lbx_name "${each%%=*}")=${each#*=}")
  done
  python3 -I "$LBX_ROOT/scripts/lockbox-check.py" feed --out "$out" "${named[@]}" >/dev/null
}

# lbx_admin <argument>...: an operator command in a running transform pod; standard input goes to it. The profile
# lets the CLI act only as break-glass, which is audited for review.
lbx_admin() {
  local pod
  pod="$(lbx_kc -n sdh-fhir get pods -l "app=transform-$LBX_P" --field-selector=status.phase=Running -o name | head -1)"
  [[ -n "$pod" ]] || lbx_die "no transform pod is running" || return
  lbx_kc -n sdh-fhir exec -i "$pod" -- java @/app/jvm.options @/app/container.options @/app/admin.args "$@" \
    --operator poc-session --break-glass "$LBX_REASON"
}

# lbx_oneoff <stage> <argument>...: an operator command in a pod of its own, for a stage that is stopped; its output,
# and whether it succeeded.
lbx_oneoff() {
  local stage="$1" where n name phase="" end; shift
  where="$(lbx_where "$stage")" || return
  n="${where% *}"; name="oneoff-$stage"
  lbx_kc -n "$n" delete pod "$name" --ignore-not-found --wait=true >/dev/null
  lbx_kc -n "$n" get deploy "${where#* }" -o json \
    | python3 -I "$LBX_HERE/stage-pod.py" admin "$name" "$LBX_MEMORY" "$@" --operator poc-session \
      --break-glass "$LBX_REASON" \
    | lbx_kc apply -f - >/dev/null || return
  end=$((SECONDS + 3600))
  until [[ "$phase" == Succeeded || "$phase" == Failed ]]; do
    ((SECONDS < end)) || { lbx_die "$name didn't end within an hour (left running)"; return 1; }
    sleep 3
    phase="$(lbx_kc -n "$n" get pod "$name" -o jsonpath='{.status.phase}')"
  done
  lbx_kc -n "$n" logs "$name"
  lbx_kc -n "$n" delete pod "$name" --wait=true >/dev/null
  [[ "$phase" == Succeeded ]]
}

# lbx_stopped: every stage's workers gone, which a restore's check and repair need.
lbx_stopped() {
  local stage where
  for stage in landing split convert transform; do
    where="$(lbx_where "$stage")"
    [[ -z "$(lbx_kc -n "${where% *}" get pods -l "app=${where#* }" -o name)" ]] || return 1
  done
}

# lbx_report <stage> <file>: a restore report's lines that matter; the whole of it stays in the file.
lbx_report() {
  { grep -E ': (checked|repaired);|^  (restriction|override) |KEK|^error' "$2" || true; } \
    | awk '/^  (restriction|override) / { n[$1 " " $NF]++; next } { print }
           END { for (k in n) print "  " k ": " n[k] }' | sed "s/^/  $1 /"
}

lbx_restore_one() {  # <directory> <stage> <argument>...
  local dir="$1" stage="$2" tries=0 t0=$SECONDS; shift 2
  until lbx_oneoff "$stage" "$@" > "$dir/$stage" 2>&1; do
    if ! grep -qi "lease" "$dir/$stage" || ((++tries >= 20)); then
      lbx_say "$stage: $1 failed"; tail -5 "$dir/$stage"; return 1
    fi
    sleep 15
  done
  lbx_say "$stage: $1 took $((SECONDS - t0)) s"
  lbx_report "$stage" "$dir/$stage"
}

# lbx_restore <command> <stage>... [-- <argument>...]: one command on each stage. A stopped pod's leases stay live for
# a few minutes, and the command refuses meanwhile, so it is asked again. Checks run at once, repairs one by one.
lbx_restore() {
  local command="$1" stages=() stage failed=0 dir pids=(); shift
  while [[ $# -gt 0 && "$1" != -- ]]; do stages+=("$1"); shift; done
  [[ "${1:-}" != -- ]] || shift
  ((${#stages[@]})) || stages=(landing split convert transform)
  lbx_stopped || lbx_die "the stages are running: $command needs them stopped (poc.sh db-restore)" || return
  dir="$(mktemp -d)"
  if [[ "$command" == restore-check ]]; then
    for stage in "${stages[@]}"; do lbx_restore_one "$dir" "$stage" "$command" "$@" & pids+=($!); done
    for stage in "${pids[@]}"; do wait "$stage" || failed=1; done
  else
    for stage in "${stages[@]}"; do
      lbx_restore_one "$dir" "$stage" "$command" "$@" || { failed=1; break; }
      grep -q '; whole, may start' "$dir/$stage" || { lbx_say "$stage: NOT whole after its repair"; failed=1; }
    done
  fi
  lbx_say "the whole reports are in $dir"
  return "$failed"
}

# --- The commands --------------------------------------------------------------------------------------------------

lbx_cmd_people() {
  python3 -I - "$@" <<'PY'
import json, pathlib, sys
made = json.load(open(sys.argv[1])).get("distinct") or sys.exit("lockbox.sh: not a load of distinct documents")
out = pathlib.Path(sys.argv[2])
out.mkdir(parents=True, exist_ok=True)
count = 0
for patient in made["with_many_documents"]:
    whole = [i for i in patient["identifiers"] if i["root"] and i["extension"]]
    if whole and count < int(sys.argv[3] if len(sys.argv) > 3 else 10):
        (out / f"{count}.id").write_text(f"urn:oid:{whole[0]['root']}|{whole[0]['extension']}")
        print(f"  {count}.id: a patient with {patient['documents']} documents")
        count += 1
PY
}

lbx_cmd_feed() {
  (($#)) || lbx_die "feed <name>=<id file>[:inactive]..." || return
  local work file pass s t0=$SECONDS state="" rc=0
  work="$(mktemp -d)"; s="$(lbx_schema)"
  file="session-$(date -u +%Y%m%d%H%M%S)-$$.json"
  if lbx_bundle "$work/$file" "$@"; then
    pass="$(cat "$LBX_STATE/secrets/consent-signer-passphrase-$LBX_P")"
    openssl dgst -sha256 -sign "$LBX_STATE/keys/$LBX_P-consent-signer.pem" -passin "pass:$pass" \
      -out "$work/$file.sig" "$work/$file" \
      && lbx_put "$work/$file" "$file" && lbx_put "$work/$file.sig" "$file.sig" || rc=1
  else rc=1
  fi
  rm -rf "$work"
  ((rc == 0)) || lbx_die "the feed's file wasn't written" || return
  lbx_say "fed $# Consent(s) as $file; waiting for the transform stage's next maintenance run"
  lbx_read() { state="$(lbx_db "SELECT state FROM $s.sdh_consent_feed WHERE name LIKE '%$file'")"
    [[ "$state" == taken || "$state" == refused ]]; }   # not while its Consents are still being taken
  lbx_until "${SDH_LOCKBOX_WAIT_MIN:-75}" lbx_read || lbx_die "the file wasn't read" || return
  lbx_db "SELECT '  ' || state || ': ' || consents || ' Consents, ' || changed || ' changed, ' || refused || ' refused'
    FROM $s.sdh_consent_feed WHERE name LIKE '%$file'"
  lbx_say "read after $((SECONDS - t0)) s"
  [[ "$state" == taken ]]
}

lbx_cmd_add() {
  local work rc=0
  work="$(mktemp -d)"
  { lbx_bundle "$work/bundle" "${1:?add <name>=<id file>}" \
    && python3 -I -c 'import json, sys; json.dump(json.load(open(sys.argv[1]))["entry"][0]["resource"], sys.stdout)' \
      "$work/bundle" | lbx_admin restriction-add; } || rc=1
  rm -rf "$work"
  return "$rc"
}

lbx_cmd_withdraw() {
  lbx_named "${1:?withdraw <name>}" && lbx_admin restriction-withdraw --restriction "$(lbx_name "$1")" </dev/null
}

lbx_cmd_status() {
  local s; s="$(lbx_schema)"
  lbx_db "WITH latest AS (SELECT DISTINCT ON (restriction_id) * FROM $s.sdh_restriction
                          ORDER BY restriction_id, version DESC)
    SELECT '  restrictions ' || status || ': ' || count(*) || ', first pass after '
      || coalesce(round(percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM matched_at - received_at)))::text,
        '-') || ' s, second after '
      || coalesce(round(percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM tested_at - received_at)))::text,
        '-') || ' s (medians)'
    FROM latest GROUP BY status ORDER BY status;
    SELECT '  records held: ' || count(DISTINCT record_id) || ', by ' || count(DISTINCT restriction_id)
      || ' restrictions' FROM $s.sdh_restricted_record;
    SELECT '  feed files ' || state || ': ' || count(*) || ' (' || sum(consents) || ' Consents)'
    FROM $s.sdh_consent_feed GROUP BY state ORDER BY state;
    SELECT '  versions not yet in the control log: ' || count(*) FROM $s.sdh_restriction WHERE NOT journaled;
    SELECT '  register: ' || pg_size_pretty(pg_total_relation_size('$s.sdh_restriction')
      + pg_total_relation_size('$s.sdh_restricted_record')
      + pg_total_relation_size('$s.sdh_consent_feed') + pg_total_relation_size('$s.sdh_consent_feed_chunk'))"
}

lbx_cmd_settled() {
  local s t0=$SECONDS; s="$(lbx_schema)"
  lbx_until "${1:-60}" lbx_none "SELECT count(*) FROM $s.sdh_restriction r WHERE status = 'resolving' AND version =
      (SELECT max(version) FROM $s.sdh_restriction WHERE restriction_id = r.restriction_id)" \
    || { lbx_cmd_status; lbx_die "restrictions are still resolving"; return 1; }
  lbx_say "none resolving, after $((SECONDS - t0)) s"
}

lbx_cmd_kept() {
  lbx_until "${1:-5}" lbx_none "SELECT count(*) FROM $(lbx_schema).sdh_restriction WHERE NOT journaled" \
    || lbx_die "changes aren't in the control log yet" || return
  lbx_say "every version is in the control log"
}

# A version's digests, its name's and its Consent's, and whether it is a withdrawal: its passes run again after a
# repair, so its status otherwise may differ.
lbx_versions() {
  lbx_db "SELECT md5(restriction_id), version, consent_digest, status = 'withdrawn' FROM $(lbx_schema).sdh_restriction
    ORDER BY 1, 2"
}
lbx_cmd_save() { lbx_versions > "${1:?save <file>}" && lbx_say "$(wc -l < "$1") versions saved"; }
lbx_cmd_restored() {
  local missing
  [[ -s "${1:?restored <file>}" ]] || lbx_die "nothing was saved in $1" || return
  missing="$(comm -23 <(LC_ALL=C sort "$1") <(lbx_versions | LC_ALL=C sort) | wc -l)"
  [[ "$missing" == 0 ]] || lbx_die "$missing of $(wc -l < "$1") versions are missing or changed" || return
  lbx_say "all $(wc -l < "$1") versions are there, the same"
}

lbx_cmd_rekeyed() {
  local s ref left before t0=$SECONDS; s="$(lbx_schema)"
  [[ "${1:-}" =~ ^restrictions(-2)?$ ]] || lbx_die "rekeyed restrictions | restrictions-2" || return
  ref="$(lbx_kek_ref "$1")"
  [[ -n "$ref" ]] || lbx_die "couldn't read the key's name" || return
  left="SELECT (SELECT count(*) FROM $s.sdh_restriction WHERE kek_ref <> '$ref')
      + (SELECT count(*) FROM $s.sdh_consent_feed WHERE kek_ref <> '$ref')"
  lbx_until "${SDH_LOCKBOX_WAIT_MIN:-75}" lbx_none "$left" \
    || { lbx_die "$(lbx_db "$left") sealed rows aren't under $1"; return 1; }
  lbx_say "every sealed row is under $1, after $((SECONDS - t0)) s"
  lbx_cmd_kept 5 || return
  # A row moved again is wrapped afresh, so its wrapped key differs.
  lbx_sealed() { lbx_db "SELECT md5(string_agg(md5(bdk_wrapped::text), '' ORDER BY restriction_id, version))
    FROM $s.sdh_restriction WHERE received_at <= '$1'"; }
  local now; now="$(lbx_db "SELECT now()")"
  before="$(lbx_sealed "$now")"
  [[ -n "$before" ]] || lbx_die "the register has no row to compare" || return
  lbx_say "waiting ${SDH_LOCKBOX_NEXT_RUN_S:-3900} s for the duty's next run, which must move nothing"
  sleep "${SDH_LOCKBOX_NEXT_RUN_S:-3900}"
  [[ "$(lbx_sealed "$now")" == "$before" ]] || lbx_die "a later run moved rows again" || return
  lbx_say "the next run moved nothing"
}

# control-up: one pod in control mode by client certificate, so no identity provider is needed. Its CA is for this
# alone; two people, one who asks and one who reviews. No Service or ingress: it is reached by a port-forward.
lbx_cmd_control-up() {
  local d="$LBX_STATE/lockbox-control" name="sdh-control-transform-$LBX_P" who
  mkdir -p "$d/db"; chmod 700 "$d"
  if ! openssl x509 -in "$d/ca.crt" -noout -checkend 864000 >/dev/null 2>&1 || [[ ! -s "$d/loader.crt" ]]; then
    (umask 077; openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 30 \
      -subj "/O=SDH PoC/CN=PoC control clients CA" -addext "keyUsage=critical,keyCertSign,cRLSign" \
      -keyout "$d/ca.key" -out "$d/ca.crt" 2>/dev/null)
    for who in "server serverAuth" "asker clientAuth" "reviewer clientAuth" "loader clientAuth"; do
      (umask 077; openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/O=SDH PoC/CN=poc-${who% *}" \
        -keyout "$d/${who% *}.key" -out "$d/request.csr" 2>/dev/null)
      openssl x509 -req -in "$d/request.csr" -CA "$d/ca.crt" -CAkey "$d/ca.key" -CAcreateserial -days 30 \
        -extfile <(printf 'extendedKeyUsage=%s\nsubjectAltName=DNS:localhost\n' "${who#* }") \
        -out "$d/${who% *}.crt" 2>/dev/null
    done
  fi
  : > "$d/db/index.txt"; echo 1000 > "$d/db/crlnumber"
  printf '%s\n' '[ ca ]' 'default_ca = poc' '[ poc ]' "database = $d/db/index.txt" "crlnumber = $d/db/crlnumber" \
    "certificate = $d/ca.crt" "private_key = $d/ca.key" 'default_md = sha256' > "$d/db/openssl.cnf"
  openssl ca -config "$d/db/openssl.cnf" -gencrl -crldays 30 -out "$d/ca.crl" 2>/dev/null
  cat > "$d/application.yml" <<YAML
sdh:
  control:
    tls: { certificate: /run/control/tls.crt, key: /run/control/tls.key }
    shared-schema: "control_${LBX_P//-/_}"
    auth:
      mode: mtls
      mtls:
        trusted-ca: /run/control-clients/ca.crt
        crl: /run/control-clients/ca.crl
        roles:
          "[CN=poc-asker,O=SDH PoC]": [pipeline.view, restriction.override, phi.export]
          "[CN=poc-reviewer,O=SDH PoC]": [pipeline.view, restriction.review, phi.export, keys.admin]
          "[CN=poc-loader,O=SDH PoC]": [accounting.deliver]
    permissions:
      "[pipeline.view]": [pipeline.view]
      "[restriction.override]": [restriction.override]
      "[restriction.review]": [restriction.review]
      "[phi.export]": [phi.export]
      "[keys.admin]": [keys.admin]
      "[accounting.deliver]": [accounting.deliver]
YAML
  lbx_apply() { lbx_kc -n sdh-fhir create "$@" --dry-run=client -o yaml | lbx_kc apply -f - >/dev/null; }
  lbx_apply configmap "$name" --from-file=application.yml="$d/application.yml"
  lbx_apply secret tls "$name-tls" --cert="$d/server.crt" --key="$d/server.key"
  lbx_apply secret generic "$name-clients" --from-file=ca.crt="$d/ca.crt" --from-file=ca.crl="$d/ca.crl"
  lbx_kc -n sdh-fhir get deploy "transform-$LBX_P" -o json \
    | python3 -I "$LBX_HERE/stage-pod.py" control "$name" "${SDH_CONTROL_MEMORY:-1536Mi}" \
    | lbx_kc apply -f - >/dev/null
  if ! lbx_kc -n sdh-fhir rollout status "deploy/$name" --timeout=420s >/dev/null; then
    lbx_kc -n sdh-fhir get pods -l "app=$name" -o wide
    lbx_kc -n sdh-fhir logs "deploy/$name" --tail=30 || true
    lbx_die "the control API didn't start"; return 1
  fi
  lbx_say "the transform stage's control API is up ($name)"
}
lbx_cmd_control-down() {
  local name="sdh-control-transform-$LBX_P"
  lbx_kc -n sdh-fhir delete "deploy/$name" "configmap/$name" "secret/$name-tls" "secret/$name-clients" \
    --ignore-not-found >/dev/null
  lbx_say "the control API is gone"
}

lbx_call() {  # <asker | reviewer> <method> <path> [<body>]: the control API's answer, then its status on a line
  local d="$LBX_STATE/lockbox-control" forward rc=0 tries=0
  lbx_kc -n sdh-fhir port-forward "deploy/sdh-control-transform-$LBX_P" "$LBX_PORT:8443" >/dev/null 2>&1 &
  forward=$!
  until (exec 3<>"/dev/tcp/127.0.0.1/$LBX_PORT") 2>/dev/null; do
    ((++tries < 60)) || { kill "$forward"; lbx_die "the forward to the control API didn't open"; return 1; }
    sleep 0.5
  done
  curl -sS --cacert "$d/ca.crt" --cert "$d/$1.crt" --key "$d/$1.key" -X "$2" -w '\n%{http_code}\n' \
    -H 'Content-Type: application/json' -H "Idempotency-Key: $(cat /proc/sys/kernel/random/uuid)" ${4:+--data "$4"} "https://localhost:$LBX_PORT/api/v1$3" || rc=1
  pkill -P "$forward" 2>/dev/null || true; kill "$forward" 2>/dev/null || true   # minikube's kubectl is a child
  wait "$forward" 2>/dev/null || true
  return "$rc"
}

lbx_through() {  # <command>...: with the control API forwarded to LBX_PORT meanwhile
  local forward rc=0 tries=0
  lbx_kc -n sdh-fhir port-forward "deploy/sdh-control-transform-$LBX_P" "$LBX_PORT:8443" >/dev/null 2>&1 &
  forward=$!
  until (exec 3<>"/dev/tcp/127.0.0.1/$LBX_PORT") 2>/dev/null; do
    ((++tries < 60)) || { kill "$forward"; lbx_die "the forward to the control API didn't open"; return 1; }
    sleep 0.5
  done
  "$@" || rc=1
  pkill -P "$forward" 2>/dev/null || true; kill "$forward" 2>/dev/null || true
  wait "$forward" 2>/dev/null || true
  return "$rc"
}

lbx_cmd_receipts() {
  local d="$LBX_STATE/lockbox-control" t0=$SECONDS
  lbx_through python3 -I "$LBX_ROOT/scripts/fhir-loader.py" --url "https://localhost:$LBX_PORT" \
    --server-ca "$d/ca.crt" --cert "$d/loader.crt" --key "$d/loader.key" --period "${1:?receipts <period>}" || return
  lbx_say "receipts took $((SECONDS - t0)) s"
}

lbx_cmd_access-log() {
  (($# == 5)) || lbx_die "access-log <id file> <from> <to> <span from> <span to>" || return
  lbx_through python3 -I "$LBX_HERE/access-log-time.py" "https://localhost:$LBX_PORT" "$LBX_STATE/lockbox-control" "$@"
}

lbx_cmd_override() {
  local answer
  lbx_named "${1:?override <name> [minutes]}" || return
  answer="$(lbx_call asker POST /restriction-overrides "{\"reason\": \"$LBX_REASON\", \"restriction\":
    \"$(lbx_name "$1")\", \"granteeKind\": \"operator\", \"grantee\": \"cn=poc-asker,o=sdh poc\",
    \"ground\": \"risk-of-harm-to-others\", \"minutes\": ${2:-15}}")" || return
  if [[ "$(tail -1 <<<"$answer")" != 200 ]]; then lbx_die "refused: $answer"; return 1; fi
  lbx_say "override $(python3 -I -c 'import json, sys
o = json.loads(sys.stdin.read().rsplit("\n", 2)[0]); print(o["id"][:8], o["state"])' <<<"$answer")"
}
lbx_cmd_overrides() {
  lbx_db "SELECT '  overrides ' || state || ': ' || count(*) FROM $(lbx_schema).sdh_restriction_override
    GROUP BY state ORDER BY state"
}

lbx_cmd_admin() {
  (($# >= 2)) || lbx_die "admin <stage> <command> <argument>..." || return
  lbx_oneoff "$@"
}

lbx_cmd_audit() {
  local stage out t0 failed=0 stages=("$@")
  ((${#stages[@]})) || stages=(landing split convert transform)
  out="$(mktemp)"
  for stage in "${stages[@]}"; do
    t0=$SECONDS
    if lbx_oneoff "$stage" audit-verify --from "$(date -u -d yesterday +%F)" --archive > "$out" 2>&1; then
      lbx_say "$stage: the journal and its archive agree ($((SECONDS - t0)) s)"
    else
      lbx_say "$stage: audit-verify FAILED ($((SECONDS - t0)) s)"; failed=1
    fi
    grep -vE '^\{|^[0-9-]+T|^ +at ' "$out" | tail -8 | sed 's/^/  /'
  done
  rm -f "$out"
  return "$failed"
}

lbx_owner() {  # the register table's owner, which is the stage's role
  lbx_db "SELECT relowner::regrole FROM pg_class WHERE oid = '$(lbx_schema).sdh_restriction'::regclass"
}
lbx_cmd_drill() {
  local s work file; s="$(lbx_schema)"
  case "${1:-}" in
    refused)
      work="$(mktemp -d)"; file="drill-$(date -u +%Y%m%d%H%M%S)-$$.json"
      echo '{"resourceType": "Bundle", "type": "collection"}' > "$work/$file"
      openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$work/key" 2>/dev/null
      openssl dgst -sha256 -sign "$work/key" -out "$work/$file.sig" "$work/$file"
      lbx_put "$work/$file" "$file" && lbx_put "$work/$file.sig" "$file.sig" || { rm -rf "$work"; return 1; }
      rm -rf "$work"
      lbx_say "a feed file signed by a stranger is put as $file" ;;
    unreadable)
      lbx_db "REVOKE ALL ON $s.sdh_restriction FROM $(lbx_owner)" >/dev/null || return
      lbx_say "the stage can't read or write the register, until drill-end" ;;
    stuck)
      # Dropped, not refused: the pass finds its version changed under it, as after another pod's pass.
      lbx_db "CREATE OR REPLACE FUNCTION $s.sdh_drill_stuck() RETURNS trigger LANGUAGE plpgsql AS
          'BEGIN IF NEW.passes > OLD.passes THEN RETURN NULL; END IF; RETURN NEW; END';
        CREATE OR REPLACE TRIGGER sdh_drill_stuck BEFORE UPDATE ON $s.sdh_restriction
          FOR EACH ROW EXECUTE FUNCTION $s.sdh_drill_stuck()" >/dev/null || return
      lbx_say "no pass is noted, until drill-end: add a restriction now" ;;
    *) lbx_die "drill refused | unreadable | stuck" ;;
  esac
}
lbx_cmd_drill-end() {
  local s; s="$(lbx_schema)"
  lbx_db "GRANT ALL ON $s.sdh_restriction TO $(lbx_owner);
    DROP TRIGGER IF EXISTS sdh_drill_stuck ON $s.sdh_restriction;
    DROP FUNCTION IF EXISTS $s.sdh_drill_stuck()" >/dev/null 2>&1 || lbx_die "the drill isn't undone" || return
  lbx_say "the register is as it was"
}

lbx_cmd_restore-check() { lbx_restore restore-check "$@"; }
lbx_cmd_restore-repair() {
  local ticket="${1:?restore-repair <ticket> [stage]...}"; shift
  lbx_restore restore-repair "$@" -- --ticket "$ticket"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  export AWS_PROFILE="${AWS_PROFILE:-claude-poc}" AWS_REGION=us-east-2 AWS_PAGER=""
  export KUBECONFIG="$LBX_STATE/kubeconfig"   # always the PoC's, never a sandbox's
  command="${1:-}"
  if [[ -z "$command" ]] || ! declare -F "lbx_cmd_$command" >/dev/null; then
    sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 2
  fi
  shift
  "lbx_cmd_$command" "$@"
fi
