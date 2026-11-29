#!/usr/bin/env bash
# Each stage's rights on Kafka, for one pipeline (DEPLOYMENT.md, "Broker rights"; README.md here): read its input in
# its own consumer group, send onward, to its dead-letter topic, and to its own input (reprocess). Nothing else, and
# the admin CLIs nothing at all. The same rights, per stage and pipeline, are tried by connector-broker's
# KafkaSecurityIT, which also checks that a stage is refused another pipeline's topics and group.
#
#   PIPELINE=claims KAFKA_BOOTSTRAP=kafka:9093 KAFKA_ADMIN_CONFIG=admin.properties deploy/reference/kafka-acls.sh
#
# Gold readers (IDENTITY.md §1), the applications that read the pipeline's FHIR resources through
# connector-queue-reader, are named in GOLD_READERS, separated by spaces: GOLD_READERS="analytics member-portal".
# Each gets Read and Describe on <pipeline>.fhir and Read on its own consumer group, both named
# <reader>-<pipeline>, as a stage's are; the application must use that name as its broker user and group.id. A
# reader is the privacy official's to approve (HIPAA-OPERATIONS.md §2.5); name only the approved ones. Running the
# script again with fewer readers removes none: `kafka-acls.sh --remove` the ones taken off.
#
# KEDA (k8s/keda.yaml) reads the scaled stages' lag as keda-<pipeline>, which may only describe their inputs and
# consumer groups: it reads no message. KafkaSecurityIT doesn't try its rights; the AWS PoC uses the same ones.
#
# The broker needs the standard authorizer with allow.everyone.if.no.acl.found=false, and each stage's SCRAM user,
# made by the broker team with a password from the secret store, for example
#   kafka-configs.sh --bootstrap-server "$KAFKA_BOOTSTRAP" --command-config "$KAFKA_ADMIN_CONFIG" --alter \
#     --entity-type users --entity-name "splitter-$PIPELINE" --add-config "SCRAM-SHA-512=[password=...]"
# typed or piped from that store, never written in a file or shell history. Topics are made by the broker team too
# (auto.create.topics.enable=false).
set -euo pipefail

: "${PIPELINE:?set PIPELINE}" "${KAFKA_BOOTSTRAP:?set KAFKA_BOOTSTRAP}" "${KAFKA_ADMIN_CONFIG:?set KAFKA_ADMIN_CONFIG}"
ACLS="${KAFKA_HOME:-/opt/kafka}/bin/kafka-acls.sh"

acl() {
  "$ACLS" --bootstrap-server "$KAFKA_BOOTSTRAP" --command-config "$KAFKA_ADMIN_CONFIG" --add "$@"
}

# reads <user> <topic>: Read and Describe on the topic, Read on the user's own consumer group.
reads() {
  acl --allow-principal "User:$1" --operation Read --operation Describe --topic "$2"
  acl --allow-principal "User:$1" --operation Read --group "$1"
}

# sends <user> <topic>...: Write and Describe on each topic.
sends() {
  local user="$1"; shift
  for topic in "$@"; do
    acl --allow-principal "User:$user" --operation Write --operation Describe --topic "$topic"
  done
}

p="$PIPELINE"
readers=()
read -r -a readers <<<"${GOLD_READERS:-}"
for r in "${readers[@]}"; do
  [[ "$r" =~ ^[a-z][a-z0-9-]{0,62}$ ]] \
    || { echo "kafka-acls.sh: a gold reader's name is lower-case letters, digits and dashes: $r" >&2; exit 2; }
done
sends "landing-$p" "$p.landed"
reads "splitter-$p" "$p.landed"
sends "splitter-$p" "$p.split" "$p.landed"
reads "convert-$p" "$p.split"
sends "convert-$p" "$p.records" "$p.convert.dlq" "$p.split"
reads "transform-$p" "$p.records"
sends "transform-$p" "$p.fhir" "$p.fhir.dlq" "$p.records"
for r in "${readers[@]}"; do
  reads "$r-$p" "$p.fhir"
done
acl --allow-principal "User:keda-$p" --operation Describe --topic "$p.landed" --topic "$p.split" --topic "$p.records"
acl --allow-principal "User:keda-$p" --operation Describe \
  --group "splitter-$p" --group "convert-$p" --group "transform-$p"
