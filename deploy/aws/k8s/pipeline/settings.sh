#!/usr/bin/env bash
# The PoC stages' settings: the switches that change them, and render_settings, which writes each stage's
# application.yml. Sourced by apply.sh, and by check-config.sh and PocSettingsTest (connector-stage), which need no
# cluster. A switch left unset leaves the setting as the stage's file has it. Set the same switches for every
# apply.sh (poc.sh up, resume and reset run it too): one that is left out goes back.

SETTINGS_HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# How messages are sealed (sdh.crypto.jose.provider: jdk, accp or conscrypt) and how long the audit journal waits
# to fill a batch (sdh.telemetry.journal.linger), for every stage (docs/PERFORMANCE.md §13).
export JOSE_PROVIDER="${SDH_JOSE_PROVIDER:-accp}" JOURNAL_LINGER="${SDH_JOURNAL_LINGER:-100ms}"
# The split reconciler's grace (how long a landed item may wait for its message) and how often it runs
# (sdh.landing.reconcile.*; the product's defaults). Shorter, a load test sees its passes under a backlog.
export SPLIT_RECONCILE_GRACE="${SDH_SPLIT_RECONCILE_GRACE:-10m}"
export SPLIT_RECONCILE_INTERVAL="${SDH_SPLIT_RECONCILE_INTERVAL:-15m}"
# What the split stage splits (sdh.split.format, and sdh.split.options / sdh.convert.options as JSON-style flow
# maps): C-CDA, the pipeline's own, unless a load test of another format asks (docs/PERFORMANCE.md §13.2). The
# transform stage's set reads C-CDA only, so it keeps another format's records as they came (TRANSFORM_UNSUPPORTED).
# The empty map is a variable: in "${X:-{}}" bash ends the default at the first }, so a set X gained a stray }.
no_options='{}'
export SPLIT_FORMAT="${SDH_SPLIT_FORMAT:-ccda}" SPLIT_OPTIONS="${SDH_SPLIT_OPTIONS:-$no_options}"
export CONVERT_OPTIONS="${SDH_CONVERT_OPTIONS:-$no_options}"
# The split pods' pool for their registry, leases and checkpoints (sdh.lease.jdbc.pool-size; 2, the product's
# default), each wait for one of its connections timed as split's pool_wait (docs/PERFORMANCE.md §13.3). PgBouncer
# gives a role 40 server connections (k8s/infra/state.yaml), so 6 pods of more than 6 can queue there instead.
export SPLIT_POOL_SIZE="${SDH_SPLIT_POOL_SIZE:-2}"
[[ "$SPLIT_POOL_SIZE" =~ ^[1-9][0-9]*$ ]] || { echo "apply.sh: SDH_SPLIT_POOL_SIZE is a count: $SPLIT_POOL_SIZE" >&2; exit 2; }
# How many items' registry statements of one kind a split pod gathers into one (sdh.split.registry-batch; 64, the
# product's default; 1 runs each alone, as before STAGES.md §18).
export SPLIT_REGISTRY_BATCH="${SDH_SPLIT_REGISTRY_BATCH:-64}"
[[ "$SPLIT_REGISTRY_BATCH" =~ ^[1-9][0-9]*$ ]] \
  || { echo "apply.sh: SDH_SPLIT_REGISTRY_BATCH is a count: $SPLIT_REGISTRY_BATCH" >&2; exit 2; }
# Registry retention (sdh.stage.retention.*, the convert and transform stages; docs/DEPLOYMENT.md "Registry
# retention"): unset, every row is kept, the product's default. SDH_STAGE_RETENTION_AFTER turns it on. The stage
# refuses an after shorter than its input queue's retention or its reconciler's lookback, each plus a day, so a
# test of it shortens both: SDH_STAGE_QUEUE_RETENTION, which also sets the stage inputs' Kafka retention.ms to it
# (unset: the broker's default, 7 days, and any such override removed), and SDH_RECONCILE_LOOKBACK (2d unset). A
# queue kept so briefly drops a backlog older than that; the reconcilers would rebuild its records.
RETENTION_AFTER="${SDH_STAGE_RETENTION_AFTER:-}" QUEUE_RETENTION="${SDH_STAGE_QUEUE_RETENTION:-}"
RECONCILE_LOOKBACK="${SDH_RECONCILE_LOOKBACK:-}" RETENTION_INTERVAL="${SDH_STAGE_RETENTION_INTERVAL:-1h}"
for d in "$QUEUE_RETENTION" "$RECONCILE_LOOKBACK" "$RETENTION_INTERVAL" "${RETENTION_AFTER:-1h}"; do
  [[ -z "$d" || "$d" =~ ^[1-9][0-9]*[smhd]$ ]] || { echo "apply.sh: a retention duration is <n><s|m|h|d>: $d" >&2; exit 2; }
done
# The privacy features (SOAK-TESTS.md §5): SDH_POC_PRIVACY=1 turns on the access log, the DS4P labels and the
# lockbox (privacy-<stage>.yml and deploy/sandbox/pipeline/labels-ccda.yml, as second YAML documents). Needs the
# persistent stack's access-subjects and restrictions KEKs (terraform/persistent, main.tf).
PRIVACY="${SDH_POC_PRIVACY:-0}"
# The second lockbox key, for the re-key (LOCKBOX.md §6.9): SDH_RESTRICTIONS_KEY=restrictions-2 seals the register
# under alias/sdh-poc-<pipeline>-restrictions-2, and the restriction duty moves what is there at its next run;
# unset, or restrictions, is the first key, and moves it back.
export RESTRICTIONS_KEY="${SDH_RESTRICTIONS_KEY:-restrictions}"
[[ "$RESTRICTIONS_KEY" =~ ^restrictions(-2)?$ ]] \
  || { echo "apply.sh: SDH_RESTRICTIONS_KEY is restrictions or restrictions-2: $RESTRICTIONS_KEY" >&2; exit 2; }
[[ "$RESTRICTIONS_KEY" == restrictions || "$PRIVACY" == 1 ]] \
  || { echo "apply.sh: SDH_RESTRICTIONS_KEY needs SDH_POC_PRIVACY=1: without it there is no register" >&2; exit 2; }
# The accounting periods (sdh.accounting.*, PIPELINE-ACCOUNTING.md §11.1), at all four stages, which must agree: a
# day, 24h, 1h and 15m as the files have them. A drill of the close wants an hour's period, a short deadline and
# grace, and counts more often. Change the length only with a reset: the counts kept by the day don't become hours.
ACCOUNTING_LENGTH="${SDH_ACCOUNTING_LENGTH:-}" ACCOUNTING_DEADLINE="${SDH_ACCOUNTING_DEADLINE:-}"
ACCOUNTING_GRACE="${SDH_ACCOUNTING_GRACE:-}" ACCOUNTING_INTERVAL="${SDH_ACCOUNTING_INTERVAL:-}"
# How often the transform stage's maintenance runs (sdh.maintenance.interval; 1h, the product's default), and with
# it the lockbox's passes and the re-key.
MAINTENANCE_INTERVAL="${SDH_TRANSFORM_MAINTENANCE_INTERVAL:-}"
for d in "$ACCOUNTING_LENGTH" "$ACCOUNTING_DEADLINE" "$ACCOUNTING_GRACE" "$ACCOUNTING_INTERVAL" "$MAINTENANCE_INTERVAL"; do
  [[ -z "$d" || "$d" =~ ^[1-9][0-9]*[smhd]$ ]] \
    || { echo "apply.sh: an accounting or maintenance duration is <n><s|m|h|d>: $d" >&2; exit 2; }
done
# What the stages would refuse at startup, one rollout later (AccountingSettings).
seconds() {  # <n><s|m|h|d>
  local n="${1%?}"
  case "$1" in *s) echo "$n" ;; *m) echo $((n * 60)) ;; *h) echo $((n * 3600)) ;; *d) echo $((n * 86400)) ;; esac
}
if [[ -n "$ACCOUNTING_LENGTH" ]]; then
  d="$(seconds "$ACCOUNTING_LENGTH")"
  ((d % 60 == 0 && 86400 % d == 0)) \
    || { echo "apply.sh: SDH_ACCOUNTING_LENGTH is a day, or minutes that divide one: $ACCOUNTING_LENGTH" >&2; exit 2; }
fi
if [[ -n "$ACCOUNTING_GRACE" ]] && (($(seconds "$ACCOUNTING_GRACE") > 21600)); then
  echo "apply.sh: SDH_ACCOUNTING_GRACE is at most 6h, the stages' stuck: $ACCOUNTING_GRACE" >&2; exit 2
fi

# render_settings <directory>: each stage's application.yml, as <directory>/<stage>-application.yml, for the pipeline
# whose names, buckets and key fingerprints apply.sh has exported.
render_settings() {
  local vars='$PIPELINE $ICEBERG_PREFIX $INBOX_SHA256 $CONVERT_INBOX_SHA256 $RECIPIENT_SHA256 $CONSUMER_SHA256'
  vars+=' $KAFKA_BROKERS $AWS_REGION $INTAKE_BUCKET $BRONZE_BUCKET $SILVER_BUCKET $GOLD_BUCKET $AUDIT_BUCKET'
  vars+=' $JOSE_PROVIDER $JOURNAL_LINGER $SPLIT_RECONCILE_GRACE $SPLIT_RECONCILE_INTERVAL'
  vars+=' $RESTRICTIONS_KEY $SPLIT_FORMAT $SPLIT_OPTIONS $CONVERT_OPTIONS $SPLIT_POOL_SIZE $SPLIT_REGISTRY_BATCH'
  local stage setting
  for stage in landing splitter convert transform; do
    envsubst "$vars" < "$SETTINGS_HERE/$stage-application.yml" > "$1/$stage-application.yml"
  done
  # Retention, when asked for, as a second YAML document, which Spring reads over the first.
  if [[ -n "$RETENTION_AFTER" ]]; then
    for stage in convert transform; do
      { echo "---"; echo "sdh:"
        echo "  stage:"
        printf '    retention: { after: %s, queue-retention: %s, interval: %s }\n' \
          "$RETENTION_AFTER" "${QUEUE_RETENTION:-7d}" "$RETENTION_INTERVAL"
        [[ -z "$RECONCILE_LOOKBACK" ]] || printf '  reconcile: { lookback: %s }\n' "$RECONCILE_LOOKBACK"
      } >> "$1/$stage-application.yml"
    done
  fi
  if [[ "$PRIVACY" == 1 ]]; then
    for stage in splitter convert transform; do
      { echo "---"; envsubst "$vars" < "$SETTINGS_HERE/privacy-$stage.yml"
        echo "---"; envsubst '$PIPELINE' < "$SETTINGS_HERE/../../../sandbox/pipeline/labels-ccda.yml"
      } >> "$1/$stage-application.yml"
    done
  fi
  if [[ -n "$ACCOUNTING_LENGTH$ACCOUNTING_DEADLINE$ACCOUNTING_GRACE$ACCOUNTING_INTERVAL" ]]; then
    for stage in landing splitter convert transform; do
      { echo "---"; echo "sdh:"; echo "  accounting:"
        for setting in "length $ACCOUNTING_LENGTH" "deadline $ACCOUNTING_DEADLINE" "grace $ACCOUNTING_GRACE" \
            "interval $ACCOUNTING_INTERVAL"; do
          [[ -z "${setting#* }" ]] || printf '    %s: %s\n' "${setting%% *}" "${setting#* }"
        done
      } >> "$1/$stage-application.yml"
    done
  fi
  if [[ -n "$MAINTENANCE_INTERVAL" ]]; then
    printf -- '---\nsdh:\n  maintenance: { interval: %s }\n' "$MAINTENANCE_INTERVAL" >> "$1/transform-application.yml"
  fi
}
