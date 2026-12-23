#!/usr/bin/env bash
# The reference alert rules (deploy/reference/prometheus-rules.yaml) in the PoC's Prometheus, and which alerts fire,
# during a session (docs/AWS-SESSION-PLAN.md, P4). There is no Alertmanager: an alert is asked for here, not sent.
#
#   alerts.sh load                     the rules into the ConfigMap Prometheus mounts, and a running one told to read
#                                      them again; poc.sh up does it
#   alerts.sh rules                    whether every rule of the file is loaded and evaluates
#   alerts.sh firing                   the alerts pending and firing now
#   alerts.sh wait <alert> [minutes]   waits (30) until one fires. SdhRestrictionResolvingTooLong is held for 15 minutes
#                                      first
#   alerts.sh fired [minutes]          every alert that fired in the last minutes (60), for how long
#
# Prints alerts' names, pipelines and stages only. Sourced by scripts/sandbox.sh session-alerts-check, with its own
# alr_get.
set -euo pipefail

ALR_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
ALR_RULES="$ALR_ROOT/deploy/reference/prometheus-rules.yaml"

alr_die() { printf 'alerts.sh: %s\n' "$*" >&2; return 1; }
alr_kc() { kubectl -n sdh-infra "$@"; }
alr_get() {  # <path and query>: from Prometheus's API
  alr_kc exec deploy/prometheus -- wget -qO- "http://localhost:9090/api/v1/$1"
}

alr_cmd_load() {
  local want pod tries=0
  alr_kc create configmap prometheus-rules --from-file="$ALR_RULES" --dry-run=client -o yaml \
    | alr_kc apply -f - >/dev/null
  pod="$(alr_kc get pods -l app=prometheus --field-selector=status.phase=Running -o name | head -1)"
  [[ -n "$pod" ]] || return 0   # it reads them when it starts
  # A mounted ConfigMap follows a change within a minute or two.
  want="$(sha256sum < "$ALR_RULES" | cut -d' ' -f1)"
  until [[ "$(alr_kc exec "$pod" -- sha256sum /etc/prometheus-rules/prometheus-rules.yaml 2>/dev/null \
      | cut -d' ' -f1)" == "$want" ]]; do
    ((++tries < 40)) || alr_die "Prometheus doesn't see the rules" || return
    sleep 5
  done
  alr_kc exec "$pod" -- kill -HUP 1
  echo ">> the alert rules are loaded"
}

alr_cmd_rules() {
  alr_get rules | python3 -I -c '
import json, re, sys
want = re.findall(r"^\s*- alert: (\S+)", open(sys.argv[1]).read(), re.M)
have = {r["name"]: r for g in json.load(sys.stdin)["data"]["groups"] for r in g["rules"] if r["type"] == "alerting"}
missing = [n for n in want if n not in have]
bad = [n for n in want if n in have and have[n]["health"] != "ok"]
print(f">> {len(want) - len(missing)} of {len(want)} alert rules loaded, {len(bad)} not evaluating")
for n in missing: print("  not loaded:", n)
for n in bad: print("  " + have[n]["health"] + ":", n, have[n].get("lastError", ""))
sys.exit(1 if missing or bad or not want else 0)' "$ALR_RULES"
}

alr_cmd_firing() {
  alr_get alerts | python3 -I -c '
import collections, json, sys
found = json.load(sys.stdin)["data"]["alerts"]
lines = collections.Counter((a["state"], l["alertname"], l.get("job") or l.get("service_namespace", ""),
                             l.get("sdh_outcome", "")) for a in found for l in [a["labels"]])
for line, count in sorted(lines.items()):
    print("  %-8s %-34s %s %s" % line + ("" if count == 1 else f"(x{count})"))
if not found: print("  none")'
}

alr_is_firing() {  # <alert>
  alr_get alerts | python3 -I -c '
import json, sys
sys.exit(0 if any(a["labels"]["alertname"] == sys.argv[1] and a["state"] == "firing"
                  for a in json.load(sys.stdin)["data"]["alerts"]) else 1)' "$1"
}
alr_cmd_wait() {
  local end t0=$SECONDS
  grep -q -- "- alert: ${1:?wait <alert> [minutes]}\$" "$ALR_RULES" || alr_die "no such alert: $1" || return
  end=$((SECONDS + ${2:-30} * 60))
  until alr_is_firing "$1"; do
    ((SECONDS < end)) || { alr_cmd_firing; alr_die "$1 didn't fire"; return 1; }
    sleep 10
  done
  echo ">> $1 fires, after $((SECONDS - t0)) s"
}

alr_cmd_fired() {
  local minutes="${1:-60}"
  [[ "$minutes" =~ ^[0-9]+$ ]] || alr_die "fired [minutes]" || return
  # ALERTS has a sample at each evaluation (a minute) while an alert is active.
  alr_get "query?query=count_over_time(ALERTS%7Balertstate%3D%22firing%22%7D%5B${minutes}m%5D)" | python3 -I -c '
import json, sys
found = json.load(sys.stdin)["data"]["result"]
longest = {}
for r in found:
    m = r["metric"]
    line = (m["alertname"], m.get("job") or m.get("service_namespace", ""), m.get("sdh_outcome", ""))
    longest[line] = max(longest.get(line, 0), int(r["value"][1]))
for line, minutes in sorted(longest.items()):
    print("  %-34s %s %s: about %d min" % (*line, minutes))
if not found: print("  none")'
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  export KUBECONFIG="${SDH_POC_STATE:-$HOME/.local/state/sdh-poc}/kubeconfig"   # always the PoC's, never a sandbox's
  export AWS_PROFILE="${AWS_PROFILE:-claude-poc}" AWS_REGION=us-east-2
  command="${1:-}"
  if [[ -z "$command" ]] || ! declare -F "alr_cmd_$command" >/dev/null; then
    sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 2
  fi
  shift
  "alr_cmd_$command" "$@"
fi
