#!/usr/bin/env bash
# One pipeline's topics (DEPLOYMENT.md, "Scaling" and "Broker rights"; README.md here), for the broker team to make
# beside kafka-acls.sh, which names the same topics. Each stage's input, and the dead-letter topics of the two record
# stages that have one:
#
#   <pipeline>.landed       landing -> splitter
#   <pipeline>.split        splitter -> convert
#   <pipeline>.records      convert -> transform
#   <pipeline>.fhir         transform -> the gold readers
#   <pipeline>.convert.dlq  convert's dead letters
#   <pipeline>.fhir.dlq     transform's dead letters
#
#   PIPELINE=claims KAFKA_BOOTSTRAP=b-1.example:9096 KAFKA_ADMIN_CONFIG=admin.properties \
#     deploy/reference/kafka-topics.sh
#
# Every topic has replication factor 3 and min.insync.replicas 2, so a write the stages send with acks=all survives a
# broker's loss and none is taken while two are down; and no unclean leader election, so no acknowledged message is
# dropped for a lagging replica. Retention is QUEUE_RETENTION, 30d as decided (PERFORMANCE.md §12, point 6):
# longer than an outage lasts, and messages carry references only. Each stage's sdh.stage.retention.queue-retention
# must say the same (its default is 7d; the reference settings set 30d, DEPLOYMENT.md "Registry retention"), since
# a stage checks its registry retention against it. DLQ_RETENTION for the dead-letter topics, the same by default: a failure is kept
# in the stage's registry, not only on the topic.
#
# Partitions: each input topic needs at least its stage's most pods (k8s/keda.yaml maxReplicaCount) times
# sdh.stage.consumers, or a pod beyond that has nothing to read. PARTITIONS (12) leaves room to raise the maxima;
# DLQ_PARTITIONS (3). Partitions can only be added, and adding them moves keys to other partitions, so an item's
# messages could be read out of order: the script refuses to add any unless RAISE_PARTITIONS=1, which is for a
# pipeline paused and drained first (HIPAA-OPERATIONS.md §7.1).
#
# Run it again to check: a topic that exists keeps its partitions (or gets more, as above) and has its settings set
# again. It never deletes a topic. The broker must have auto.create.topics.enable=false.
set -euo pipefail

: "${PIPELINE:?set PIPELINE}" "${KAFKA_BOOTSTRAP:?set KAFKA_BOOTSTRAP}"
: "${KAFKA_ADMIN_CONFIG:?set KAFKA_ADMIN_CONFIG}"
PARTITIONS="${PARTITIONS:-12}"
DLQ_PARTITIONS="${DLQ_PARTITIONS:-3}"
QUEUE_RETENTION="${QUEUE_RETENTION:-30d}"
DLQ_RETENTION="${DLQ_RETENTION:-$QUEUE_RETENTION}"
REPLICATION=3
MIN_ISR=2
BIN="${KAFKA_HOME:-/opt/kafka}/bin"

die() { printf 'kafka-topics.sh: %s\n' "$*" >&2; exit 2; }

[[ "$PIPELINE" =~ ^[a-z][a-z0-9]{0,30}$ ]] || die "a pipeline's name is lower-case letters and digits"
[[ "$PARTITIONS" =~ ^[1-9][0-9]*$ && "$DLQ_PARTITIONS" =~ ^[1-9][0-9]*$ ]] || die "partitions are whole numbers"
[[ -r "$KAFKA_ADMIN_CONFIG" ]] || die "can't read $KAFKA_ADMIN_CONFIG"

# millis <30d|12h|90m>: a retention in milliseconds.
millis() {
  [[ "$1" =~ ^([1-9][0-9]*)([dhm])$ ]] || die "a retention is a number and d, h or m: $1"
  local n="${BASH_REMATCH[1]}"
  case "${BASH_REMATCH[2]}" in
    d) echo $((n * 86400000)) ;;
    h) echo $((n * 3600000)) ;;
    m) echo $((n * 60000)) ;;
  esac
}

kt() { "$BIN/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" --command-config "$KAFKA_ADMIN_CONFIG" "$@"; }
kc() { "$BIN/kafka-configs.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" --command-config "$KAFKA_ADMIN_CONFIG" "$@"; }

# topic <name> <partitions> <retention>: made if missing, its partitions checked, its settings set.
topic() {
  local name="$1" want="$2" retention_ms
  retention_ms="$(millis "$3")"
  local configs="retention.ms=$retention_ms,min.insync.replicas=$MIN_ISR,cleanup.policy=delete"
  configs+=",unclean.leader.election.enable=false"
  local have
  # --describe exits 1 for a topic not there yet; with pipefail that would end the script, silently.
  have="$({ kt --describe --topic "$name" 2>/dev/null || true; } | sed -n 's/.*PartitionCount: *\([0-9]*\).*/\1/p' | head -1)"
  if [[ -z "$have" ]]; then
    kt --create --topic "$name" --partitions "$want" --replication-factor "$REPLICATION" \
      --config "retention.ms=$retention_ms" --config "min.insync.replicas=$MIN_ISR" \
      --config cleanup.policy=delete --config unclean.leader.election.enable=false >/dev/null
    printf 'kafka-topics.sh: %s made, %s partitions\n' "$name" "$want"
    return
  fi
  if ((have < want)); then
    [[ "${RAISE_PARTITIONS:-0}" == 1 ]] \
      || die "$name has $have partitions, fewer than $want: pause and drain the pipeline, then RAISE_PARTITIONS=1"
    kt --alter --topic "$name" --partitions "$want" >/dev/null
    printf 'kafka-topics.sh: %s raised from %s to %s partitions\n' "$name" "$have" "$want"
  fi
  local rf
  rf="$(kt --describe --topic "$name" | awk '/Partition: /{ n = split($0, a, "Replicas: "); split(a[2], r, " ");
    c = split(r[1], x, ","); if (min == "" || c < min) min = c } END { print min }')"
  [[ "$rf" -ge "$REPLICATION" ]] || die "$name has a partition with $rf replicas, fewer than $REPLICATION"
  kc --alter --entity-type topics --entity-name "$name" --add-config "$configs" >/dev/null
  printf 'kafka-topics.sh: %s there, %s partitions, settings set\n' "$name" "$((have > want ? have : want))"
}

p="$PIPELINE"
for t in landed split records fhir; do
  topic "$p.$t" "$PARTITIONS" "$QUEUE_RETENTION"
done
for t in convert.dlq fhir.dlq; do
  topic "$p.$t" "$DLQ_PARTITIONS" "$DLQ_RETENTION"
done
