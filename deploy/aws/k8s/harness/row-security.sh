#!/usr/bin/env bash
# The Iceberg catalog's row security, tried in SQL with each stage's own login (row-security.sql; DESIGN.md (jl);
# docs/AWS-SESSION-PLAN.md, P6). Run it with the harness pipeline up (poc.sh harness-up), whose database is laid out
# as customers' are, and its stages running; scripts/harness.sh aws starts it afresh and removes it.
#
#   row-security.sh check   for each of the four logins: it changes, adds and removes its own tables' rows, reads
#                           every other stage's, and can't change, add or remove those, nor write their tables.
#                           Rolled back: the stages keep running, and nothing is changed. A few seconds.
#
# Logins are over TLS with each stage's password, as the stages', from Postgres's own pod through its Service; the
# password is on the command's input. Sourced by scripts/sandbox.sh row-security-check, with its own rs_psql.
set -euo pipefail

RS_HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RS_STATE="${SDH_POC_STATE:-$HOME/.local/state/sdh-poc}"
RS_PIPELINE=harness

rs_password() { cat "$RS_STATE/secrets/db-$1-$RS_PIPELINE"; }   # <stage>
rs_exec() { kubectl -n sdh-infra exec -i postgres-0 -c postgres -- "$@"; }
RS_TLS="sslmode=require"

# rs_psql <stage>: row-security.sql, as that stage's login.
rs_psql() {
  # shellcheck disable=SC2016
  { rs_password "$1" | tr -d '\n'; echo; cat "$RS_HERE/row-security.sql"; } \
    | rs_exec sh -c 'IFS= read -r PGPASSWORD; export PGPASSWORD; exec psql -X -q -v pipeline="$2" -v stage="$1" \
        "host=postgres.sdh-infra.svc dbname=sdh_$2 user=$1_$2 $3"' _ "$1" "$RS_PIPELINE" "$RS_TLS" 2>&1
}

rs_cmd_check() {
  local stage out failed=0
  for stage in landing splitter convert fhir; do
    out="$(rs_psql "$stage")" || true
    if grep -q "NOTICE:  ok   $stage:" <<<"$out" && ! grep -qE "FAIL|ERROR|FATAL" <<<"$out"; then
      sed -n 's/.*NOTICE:  ok /  ok /p' <<<"$out"
    else
      failed=1
      sed -n 's/.*NOTICE:  FAIL /  FAIL /p; /ERROR\|FATAL\|error:/s/^/  FAIL '"$stage"': /p' <<<"$out"
      [[ -n "$out" ]] || echo "  FAIL $stage: no answer"
    fi
  done
  if ((failed)); then echo ">> row security check FAILED"; else echo ">> row security check PASSED"; fi
  return "$failed"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  export KUBECONFIG="$RS_STATE/kubeconfig"   # always the PoC's, never a sandbox's
  export AWS_PROFILE="${AWS_PROFILE:-claude-poc}" AWS_REGION=us-east-2
  [[ "${1:-}" == check ]] || { sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 2; }
  rs_cmd_check
fi
