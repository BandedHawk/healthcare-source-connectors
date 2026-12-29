#!/usr/bin/env bash
# An accounting period closed with failures and a purge in it, and the landing node started after its last item was
# purged, on the PoC's pipeline during a session (docs/AWS-SESSION-PLAN.md §10, N2). Synthetic data only.
#
#   close-drill.sh purge [item id]        purges a document at landing and at transform, and waits (15 minutes) until
#                                         both are done. Without an ID, the newest that passed transform
#   close-drill.sh close <period> <dir>   waits (45 minutes) for the period (its start, as 2026-12-27T00:15:00Z) to
#                                         close; its signed report into <dir>, its signature and digest checked, and
#                                         what it says of failures and purges; then acknowledges it if it has any
#   close-drill.sh last <file> <file>     sends the first document alone, purges it at landing, restarts landing, and
#                                         sends the second. The intake must be idle
#
# Each command runs in a pod of its own (lockbox.sh admin): beside a stage it could pass the container's memory.
# Prints IDs, counts, states and times. Sourced by scripts/sandbox.sh close-drill-check, with its own cld_send,
# cld_get and cld_key.
set -euo pipefail
# shellcheck source=deploy/aws/k8s/pipeline/lockbox.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lockbox.sh"

CLD_X="${LBX_P//-/_}"
CLD_CONTROL="control_$CLD_X"

# --- What differs between AWS and the sandbox ----------------------------------------------------------------------

cld_send() {  # <file>: into the pipeline's intake
  aws s3 cp --only-show-errors "$1" "s3://sdh-poc-intake-493469777520/$LBX_P/close-drill-$(date -u +%H%M%S)-$RANDOM.xml"
}
cld_get() { aws s3 cp --only-show-errors "$1" "$2"; }  # <s3 URL> <file>
cld_key() {  # the accounting key's public half, as PEM
  { echo '-----BEGIN PUBLIC KEY-----'
    aws kms get-public-key --key-id "alias/sdh-poc-$LBX_P-accounting" --query PublicKey --output text | fold -w 64
    echo '-----END PUBLIC KEY-----'; }
}

# --- Helpers -------------------------------------------------------------------------------------------------------

cld_wait() {  # <seconds> <command>...
  local end=$((SECONDS + $1)); shift
  until "$@"; do ((SECONDS < end)) || return 1; sleep 5; done
}
cld_item() { [[ "$1" =~ ^[0-9a-f-]{36}$ ]] || lbx_die "not an item's ID: $1"; }
cld_newest() {  # the newest item split has seen, by its ID
  lbx_db "SELECT item_id FROM split_$CLD_X.split_item ORDER BY item_id DESC LIMIT 1"
}
cld_newer() { [[ "$(cld_newest)" != "$1" ]]; }
cld_arrive() {  # <file>: sends it, waits until it has landed and reached split; prints its item's ID
  local before; before="$(cld_newest)"
  cld_send "$1" >/dev/null || return
  cld_wait 300 cld_newer "$before" || lbx_die "the document didn't land within 5 minutes" || return
  cld_newest
}
cld_landing_purges() {  # <item id>: landing's table of purges, which has the item
  local t
  for t in $(lbx_db "SELECT c.oid::regclass FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE c.relname = 'sdh_control_purges' AND c.relkind = 'r' AND n.nspname !~ '^(split|convert|transform)_'"); do
    [[ "$(lbx_db "SELECT count(*) FROM $t WHERE item_id = '$1'")" == 0 ]] || { echo "$t"; return; }
  done
}
cld_purged() {  # <table> <item id>
  [[ -n "$1" && "$(lbx_db "SELECT lower(state) FROM $1 WHERE item_id = '$2'")" == done ]]
}
cld_purge() {  # <stage> <item id>: asks, and waits until it is done
  local out table t0=$SECONDS; out="$(mktemp)"
  lbx_cmd_admin "$1" purge --item-id "$2" --ticket DRILL-PURGE > "$out" 2>&1 \
    || { tail -5 "$out" | cut -c1-240; rm -f "$out"; lbx_die "$1: the purge wasn't taken"; return 1; }
  rm -f "$out"
  if [[ "$1" == landing ]]; then table="$(cld_landing_purges "$2")"; else table="$1_$CLD_X.sdh_control_purges"; fi
  cld_wait 900 cld_purged "$table" "$2" || lbx_die "$1: the purge isn't done after 15 minutes" || return
  lbx_say "$1: $2 purged ($((SECONDS - t0)) s)"
}
cld_period() {  # <period> <columns>
  lbx_db "SELECT $2 FROM $CLD_CONTROL.sdh_accounting_period WHERE period = '$1' AND closed_at IS NOT NULL"
}
cld_closed() { [[ -n "$(cld_period "$1" 1)" ]]; }
cld_acknowledged() { [[ -n "$(cld_period "$1" acknowledged_at)" ]]; }

# --- The commands --------------------------------------------------------------------------------------------------

cld_cmd_purge() {
  local item="${1:-}"
  [[ -n "$item" ]] || item="$(lbx_db "SELECT item_id FROM transform_$CLD_X.stage_item
    WHERE completed_at IS NOT NULL AND passed > 0 AND failed = 0 ORDER BY item_id DESC LIMIT 1")"
  cld_item "$item" || return
  cld_purge landing "$item" && cld_purge transform "$item"
}

cld_cmd_close() {
  local period="${1:?close <period> <dir>}" dir="${2:?close <period> <dir>}" digest location standing open
  [[ "$period" =~ ^[0-9T:Z-]+$ ]] || lbx_die "not a period: $period" || return
  mkdir -p "$dir"
  cld_wait 2700 cld_closed "$period" || lbx_die "$period didn't close within 45 minutes" || return
  lbx_say "$period closed: $(cld_period "$period" "standing || ', ' || open_failures || ' open failures, unexplained '
    || unexplained || ', at ' || to_char(closed_at, 'HH24:MI:SS')")"
  lbx_db "SELECT '  ' || stage || ': ' || in_units || ' in, ' || passed || ' passed, ' || purged || ' purged, '
    || unbalanced || ' unbalanced' FROM $CLD_CONTROL.sdh_accounting_count WHERE period = '$period' ORDER BY stage"
  standing="$(cld_period "$period" standing)"; open="$(cld_period "$period" open_failures)"
  digest="$(cld_period "$period" digest)"; location="$(cld_period "$period" location)"
  location="${location%.jws}"; location="${location%.json}.jws"
  cld_get "$location" "$dir/report.jws" && cld_key > "$dir/accounting.pem" || return
  python3 -I - "$dir/report.jws" "$dir/accounting.pem" "$digest" <<'PY' || return
import base64, hashlib, json, re, sys
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import encode_dss_signature
raw = open(sys.argv[1], "rb").read()
part = lambda s: base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))
head, body, sign = raw.decode().strip().split(".")
r, s = (int.from_bytes(half, "big") for half in (part(sign)[:32], part(sign)[32:]))
key = serialization.load_pem_public_key(open(sys.argv[2], "rb").read())
key.verify(encode_dss_signature(r, s), f"{head}.{body}".encode(), ec.ECDSA(hashes.SHA256()))
print("  the report's signature is good")
if hashlib.sha256(raw).hexdigest() != sys.argv[3]:
    sys.exit("  the report isn't the one the table names")
print("  its digest is the table's")
for number in sorted(set(re.findall(r"\d+ purged by request", part(body).decode()))):
    print("  it says:", number)
PY
  [[ "$(cld_period "$period" unexplained)" == f ]] || lbx_die "$period has something unexplained" || return
  [[ "$open" != 0 ]] || { lbx_say "$period is $standing: nothing to acknowledge"; return; }
  lbx_cmd_admin landing accounting-acknowledge --schema "$CLD_CONTROL" --period "$period" --ticket DRILL-CLOSE \
    > "$dir/acknowledge.txt" 2>&1 || { tail -5 "$dir/acknowledge.txt" | cut -c1-240; return 1; }
  cld_wait 600 cld_acknowledged "$period" || lbx_die "$period isn't acknowledged after 10 minutes" || return
  lbx_say "$period acknowledged; the landing node signs that at its next look"
}

cld_cmd_last() {
  local first="${1:?last <file> <file>}" second="${2:?last <file> <file>}" item next where n t0
  item="$(cld_arrive "$first")" && cld_item "$item" || return
  lbx_say "sent $item, the last landed"
  cld_purge landing "$item" || return
  where="$(lbx_where landing)"; n="${where% *}"; t0=$SECONDS
  lbx_kc -n "$n" rollout restart deploy/landing >/dev/null
  if ! lbx_kc -n "$n" rollout status deploy/landing --timeout=420s >/dev/null; then
    lbx_kc -n "$n" logs deploy/landing --tail=20 | cut -c1-240
    lbx_die "landing didn't start again after its last item was purged"; return 1
  fi
  lbx_say "landing started again ($((SECONDS - t0)) s)"
  next="$(cld_arrive "$second")" && cld_item "$next" || return
  lbx_say "landed $next since"
  if [[ -n "$(lbx_kc -n "$n" logs -l app=landing --tail=-1 --prefix=false | grep -F landing.last_item_removed)" ]]; then
    lbx_say "landing audited landing.last_item_removed"
  else
    lbx_die "landing didn't audit landing.last_item_removed"; return 1
  fi
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  export AWS_PROFILE="${AWS_PROFILE:-claude-poc}" AWS_REGION=us-east-2 AWS_PAGER=""
  export KUBECONFIG="$LBX_STATE/kubeconfig"   # always the PoC's, never a sandbox's
  command="${1:-}"
  if [[ -z "$command" ]] || ! declare -F "cld_cmd_$command" >/dev/null; then
    sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 2
  fi
  shift
  "cld_cmd_$command" "$@"
fi
