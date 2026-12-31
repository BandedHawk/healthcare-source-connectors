# The sandbox's soak (docs/SOAK-TESTS.md §3), sourced by scripts/sandbox.sh soak: read whole before it starts, so that
# neither file's being edited meanwhile matters.
#
#   sandbox.sh soak [<hours>]     1 hour, or as many as given (72): sets the clocks below, then feeds, samples and
#                                 kills (scripts/soak.py), waits for what was fed to end, checks gold and the audit
#                                 journals, puts the clocks back, and judges the run
#   sandbox.sh soak undo          puts the clocks back after a run that was cut short
#   sandbox.sh soak verdict <dir> judges a run directory again
#
# From the environment: SDH_SOAK_RATE, documents a minute (6); SDH_SOAK_KILL_MIN, minutes between pod kills, 0 for none
# (360: each stage's pod about once a day); SDH_SOAK_SAMPLE_SEC (300); SDH_SOAK_OUT, the run directory
# ($STATE/soak-<time>); SDH_SOAK_RETENTION=yes, to keep split's and convert's records a day only, which DELETES the
# sandbox's older ones. The laptop is kept from sleeping while it runs.
#
# Not shortened: how long landed items are kept (never under 7 days), and a stage's registry rows, which must outlast
# the queue's own 7 days by a day; neither comes round in 72 hours. Gold is never aged here: the gold check at the end
# reads all of it.

SK_STAGES=(landing split convert transform)

# Each stage's clocks, as its environment takes them: KEY=value. The accounting periods begin 2 minutes off the
# quarter hour, so that none has the name of a day's period closed before the run.
sk_clocks() {  # <stage>
  local s="$1"
  printf '%s\n' SDH_ACCOUNTING_ZONE=+00:02 SDH_ACCOUNTING_LENGTH=15m SDH_ACCOUNTING_INTERVAL=1m \
    SDH_ACCOUNTING_GRACE=5m SDH_ACCOUNTING_STUCK=20m SDH_ACCOUNTING_DEADLINE=30m \
    SDH_MAINTENANCE_INTERVAL=5m SDH_MAINTENANCE_SNAPSHOTRETENTION=30m SDH_MAINTENANCE_MINSNAPSHOTS=5 \
    SDH_MAINTENANCE_ORPHANS_INTERVAL=1h
  case "$s" in
    split) echo SDH_LANDING_RECONCILE_INTERVAL=5m ;;
    convert|transform) echo SDH_RECONCILE_INTERVAL=5m ;;
  esac
  [[ "${SDH_SOAK_RETENTION:-}" == yes ]] || return 0
  case "$s" in
    split) echo SDH_MAINTENANCE_RETENTION_RECORDS=1d ;;
    convert) echo SDH_MAINTENANCE_RETENTION=1d ;;
  esac
}

sk_set() {  # on | off: every stage's clocks set, or put back, and the stages started again
  local s each pairs
  for s in "${SK_STAGES[@]}"; do
    pairs=()
    while read -r each; do
      if [[ "$1" == on ]]; then pairs+=("$each"); else pairs+=("${each%%=*}"); fi
    done < <(SDH_SOAK_RETENTION="$([[ "$1" == on ]] && echo "${SDH_SOAK_RETENTION:-}" || echo yes)" sk_clocks "$s")
    oc_set "$s" "${pairs[@]}"
    oc_up "$s" || return 1
  done
}

sk_plan() {  # <run dir> <hours>: plan.json
  local s
  for s in "${SK_STAGES[@]}"; do sk_clocks "$s" | sed "s/^/$s /"; done \
    | python3 -I -c '
import collections, json, sys, time
folder, hours, rate, kill, sample, profile, pipeline, run = sys.argv[1:]
clocks = collections.defaultdict(dict)
for line in sys.stdin:
    stage, pair = line.split(None, 1)
    key, value = pair.strip().split("=", 1)
    clocks[stage][key] = value
duties = {stage: {"maintenance": 300} for stage in clocks}
for stage in ("split", "convert", "transform"):
    duties[stage]["reconcile"] = 300
for stage in ("convert", "transform"):
    duties[stage]["claim_sweep"] = 60
plan = {"run": run, "profile": profile, "pipeline": pipeline, "started": time.time(), "hours": float(hours),
        "per_minute": int(rate), "kill_minutes": float(kill), "sample_seconds": int(sample), "clocks": clocks,
        "duties": duties, "accounting": {"length_seconds": 900, "deadline_seconds": 1800, "slack_seconds": 600,
                                         "offset_seconds": 120}}
json.dump(plan, open(folder + "/plan.json", "w"), indent=1)' \
      "$1" "$2" "${SDH_SOAK_RATE:-6}" "${SDH_SOAK_KILL_MIN:-360}" "${SDH_SOAK_SAMPLE_SEC:-300}" "$PROFILE" "$p" "$run"
}

sk_checked() {  # <check> <0 or 1> <why>: a line of checks.jsonl
  python3 -I -c 'import json, sys
print(json.dumps({"check": sys.argv[1], "ok": sys.argv[2] == "0", "why": sys.argv[3]}))' "$@" >> "$SK_OUT/checks.jsonl"
}

sk_checks() {  # what is checked once nothing is fed: gold, then each stage's audit journal and archive
  local failed=0
  say "The gold check"
  gold_check_lockbox "$p" > "$SK_OUT/gold.txt" 2>&1 || true
  if grep -q 'checks failed: 0' "$SK_OUT/gold.txt"; then sk_checked gold 0 passed
  else sk_checked gold 1 "$(grep -E 'FAIL|Exception|Error' "$SK_OUT/gold.txt" | head -n 1 | cut -c1-200)"; fi
  say "The audit journals"
  oc_hold transform
  wait_for 300 transform_held "$p" || true
  lbx_cmd_audit "${SK_STAGES[@]}" > "$SK_OUT/audit.txt" 2>&1 || failed=1
  oc_hold transform release
  sk_checked audit "$failed" "$(grep -cE 'agree \(' "$SK_OUT/audit.txt" || true) of ${#SK_STAGES[@]} stages' journals and archives agree"
}

soak() {
  local p="$GATEWAY_PIPELINE" n x run work status=0 hours="${1:-1}" driver
  n="$(ns "$p")"; x="$(prefix "$p")"; run="$(date -u +%Y%m%dT%H%M%SZ)"
  if [[ "$hours" == verdict ]]; then python3 -I "$ROOT/scripts/soak.py" verdict "${2:?a run directory}"; return; fi
  [[ "$hours" == undo || "$hours" =~ ^[0-9]+(\.[0-9]+)?$ ]] || { echo "usage: $0 soak [<hours> | undo]" >&2; exit 2; }
  work="$(mktemp -d)"
  lockbox_helpers
  export SDH_PIPELINE="$p" SDH_POC_STATE="$STATE" SDH_ONEOFF_MEMORY=768Mi
  # shellcheck source=deploy/aws/k8s/pipeline/lockbox.sh
  source "$ROOT/deploy/aws/k8s/pipeline/lockbox.sh"
  lbx_kc() { kc "$@"; }
  # shellcheck source=scripts/observability-check.sh
  source "$ROOT/scripts/observability-check.sh"
  if [[ "$hours" == undo ]]; then sk_set off; rm -rf "$work"; return "$status"; fi
  SK_OUT="${SDH_SOAK_OUT:-$STATE/soak-$run}"; mkdir -p "$SK_OUT"
  cp "$ROOT/scripts/soak.py" "$SK_OUT/soak.py"   # so that editing it meanwhile changes nothing
  say "Soak of pipeline $p for $hours hours, run $run, results in $SK_OUT"
  trap 'exit 1' TERM INT
  trap '[[ -z "${driver:-}" ]] || kill "$driver" 2>/dev/null; sk_set off; rm -rf "$work"; trap - EXIT' EXIT
  sk_set on || { lb_fail "the stages didn't start with the run's clocks"; exit 1; }
  sleep 120   # the stages' start-up over, so that the first sample is of stages at work
  sk_plan "$SK_OUT" "$hours"
  say "Feeding ${SDH_SOAK_RATE:-6} documents a minute from $(date -u +%FT%TZ)"
  SDH_SOAK_ROOT="$ROOT" systemd-inhibit --what=sleep:idle --who="SDH soak" --why="a soak is running" \
    python3 -I "$SK_OUT/soak.py" run "$SK_OUT" & driver=$!
  wait "$driver" || lb_fail "the driver ended early"
  driver=""
  say "Waiting for what was fed to end"
  SDH_SOAK_ROOT="$ROOT" python3 -I "$SK_OUT/soak.py" settle "$SK_OUT" || lb_fail "the settling"
  sk_checks
  trap - EXIT TERM INT
  say "Putting the clocks back"
  sk_set off || status=1
  rm -rf "$work"
  SDH_SOAK_ROOT="$ROOT" python3 -I "$SK_OUT/soak.py" verdict "$SK_OUT" || status=1
  say "The plots: $SK_OUT/report.html"
  return "$status"
}
