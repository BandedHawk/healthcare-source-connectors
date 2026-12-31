#!/usr/bin/env bash
# The demo sandbox (docs/SANDBOX.md): a three-node Kubernetes cluster in minikube (KVM2), laid out as a customer
# would run the pipeline, with every VM disk and all of its state on the sandbox disk (SDH_SANDBOX, see
# minikube-home.sh).
#
#   scripts/sandbox.sh up          create or start the cluster, and the services every pipeline uses
#   scripts/sandbox.sh images      build the landing node's and the three stages' customer images (in the sdh-it
#                                  VM, with the cluster stopped meanwhile) and push them to the cluster's registry
#   scripts/sandbox.sh images-before <commit> [<transformer commit>]
#                                  build the same images from earlier commits (the transformer's by default its last
#                                  before the connectors' commit), as the release before, for going-back
#   scripts/sandbox.sh going-back  deploy and check the current release, then the release before over the tables
#                                  the current one made, then the current one again (SDH_IMAGES=images-before.env
#                                  deploy deploys the release before alone)
#   scripts/sandbox.sh deploy      deploy each pipeline's landing node, split, convert and transform stages
#                                  (after up and images); restarts a stage whose image or settings changed
#   scripts/sandbox.sh push <pipeline> <file>...
#                                  push files to a pipeline's landing node, as its producer
#   scripts/sandbox.sh check       push the sample C-CDA documents and check they are landed, split, converted,
#                                  mapped to FHIR or kept as failures, and sent on
#   scripts/sandbox.sh scale-demo [count]
#                                  push count copies of the samples (300 by default), and follow KEDA scaling the
#                                  transform stage out to share them, and back
#   scripts/sandbox.sh status      pods, nodes, topics, scaling
#   scripts/sandbox.sh harness-up  stop the demo pipelines and deploy the control harness's own pipeline, harness
#                                  (namespace sdh-harness: landing node, split and convert stages, one pod each,
#                                  each with its control API), for scripts/harness.sh sandbox
#   scripts/sandbox.sh control-modes-check
#                                  on the harness pipeline (harness-up), add a second control API for its split
#                                  stage, taking client certificates, and try it beside the token one
#                                  (CONTROL-API-DEPLOYMENT.md §1); harness-down removes it with the pipeline
#   scripts/sandbox.sh revocation-check
#                                  on the harness pipeline (harness-up), the AWS session's revocation check
#                                  (deploy/aws/k8s/harness/revocation.sh): fetched lists and an OCSP responder
#   scripts/sandbox.sh row-security-check
#                                  the AWS session's check of the catalog's row security with each stage's login
#                                  (deploy/aws/k8s/harness/row-security.sh), on a database made for it
#   scripts/sandbox.sh harness-down
#                                  delete the harness pipeline and everything it stored, and start the demo
#                                  pipelines again
#   scripts/sandbox.sh gateway-up  hold the first pipeline's transform stage at none, and put its control API behind
#                                  Envoy Gateway (namespace envoy-gateway-system), as CONTROL-API-DEPLOYMENT.md §2.2
#                                  describes; gateway-check tries it through the gateway, debug-access-check tries
#                                  debug access (DEBUG-ACCESS.md §13.5, §13.7) through it; gateway-down removes it
#                                  all and lets the transform stage scale again
#   scripts/sandbox.sh access-log-check
#                                  with the gateway up, try the first pipeline's access log end to end (ACCESS-LOG.md
#                                  §10): a patient's log against each stage's audit-find, a span's log with four
#                                  eyes, and the review; push alice-newman-uscdi-v3.xml and let it reach gold first
#   scripts/sandbox.sh labels-check
#                                  the DS4P security labels end to end on the first pipeline (DS4P-TAGGING.md §8):
#                                  C-CDA pushed, or, with SDH_PIPELINES=csv-files (deployed alone: deploy holds the
#                                  other demo pipeline), CSV files dropped in its folder of the intake bucket; brings
#                                  the gateway up and down itself (scripts/labels-check.py)
#   scripts/sandbox.sh lockbox-gold-check
#                                  lockbox-check's gold check alone: gold read as its own reader reads it
#   scripts/sandbox.sh lockbox-keys-check
#                                  the lockbox's register at an item's purge, moved to a second KEK, and rebuilt
#                                  from the control log with the first KEK gone; lockbox-check runs it at its end
#   scripts/sandbox.sh close-drill-check
#                                  the AWS session's purge and close drill (deploy/aws/k8s/pipeline/close-drill.sh) on
#                                  the first pipeline: a period of 5 minutes closed with a failure and a purge in it,
#                                  and landing started after its last item was purged (about 15 minutes)
#   scripts/sandbox.sh lockbox-session-check
#                                  the AWS session's lockbox and restore tool (deploy/aws/k8s/pipeline/lockbox.sh),
#                                  tried whole on the first pipeline
#   scripts/sandbox.sh session-alerts-check
#                                  the AWS session's alert rules under its Prometheus's settings, and the lockbox's
#                                  three alerts caused and seen firing (25 minutes)
#   scripts/sandbox.sh observability-check [undo]
#                                  real faults on the first pipeline, and the reference alert rules and delivery run over
#                                  what it sends; each document's trace; telemetry over TLS under a private CA; and
#                                  patients' details looked for in all of it (OBSERVABILITY-REVIEW.md OB4; 2.5 hours).
#                                  SDH_ALERT_TOOLS: a folder with loki, prometheus and alertmanager
#   scripts/sandbox.sh soak [<hours>|undo|verdict <run directory>]
#                                  the soak test (SOAK-TESTS.md; an hour by default): a steady feed to the first
#                                  pipeline, a stage's pod killed now and then, the daily and weekly duties' clocks
#                                  shortened, and a sample of everything every 5 minutes; then the gold check, the
#                                  audit journals, the clocks put back, and a verdict with its plots
#                                  (scripts/soak.sh). undo puts the clocks back alone, after a run cut short
#   scripts/sandbox.sh csv-privacy-check
#                                  on a CSV pipeline: a restriction on a person in its rows, a row blocked at its
#                                  source, a changed header and rows with no patient number, held to gold and to the
#                                  operator views (CSV-PRIVACY.md §9; scripts/csv-privacy-check.py); on a C-CDA one:
#                                  a document whose patient has no identifier is stored, and its alert would fire
#   scripts/sandbox.sh lockbox-check
#                                  the lockbox end to end on the first pipeline, with its failures and recovery
#                                  (LOCKBOX.md §9, SOAK-TESTS.md §5): the consent feed, an operator's restriction,
#                                  the operator views, overrides, gold read with the register (the gold check's
#                                  lockbox mode), a transform pod killed, the register unreadable, and the register
#                                  put back to an earlier time and recovered; brings the gateway up and down itself
#   scripts/sandbox.sh node-loss-check [count]
#                                  push count (300) documents to the first pipeline and destroy the worker VM a
#                                  transform pod runs on part way, then start it again: every item ends once
#   scripts/sandbox.sh recent-check
#                                  every check of the features built since 2026-12-20, in order (SOAK-TESTS.md §5):
#                                  lockbox, labels, node loss, access log, accounting, then the harness's sandbox
#                                  level; one report in state/recent-check-<time>.txt
#   scripts/sandbox.sh key-overlap-check
#                                  replace the first pipeline's convert inbox key with an overlap, as KEYS.md §5
#                                  says, while split has records sealed to the old key waiting; then put it back
#   scripts/sandbox.sh split-kill-check
#                                  kill the first pipeline's split pods with no grace while an item of 1,000 documents
#                                  is part split, and check it ends with each record once
#   scripts/sandbox.sh accounting-check
#                                  with the gateway up, after `check` (gateway-up holds the transform stage): pipeline
#                                  accounting on the whole pipeline, transform and gold included, the buyer's loader's
#                                  receipts (point F) and a drill at gold (scripts/accounting-check.py)
#   scripts/sandbox.sh grafana     port-forward Grafana to http://localhost:3000 (until interrupted)
#   scripts/sandbox.sh stop        stop the cluster's VMs; `up` starts them again, with everything kept
#   scripts/sandbox.sh delete --yes
#                                  delete the cluster and its volumes (the state directory is kept)
#
# Environment (defaults): SDH_DEMO_PROFILE=sdh-demo SDH_DEMO_NODES=3 SDH_DEMO_CPUS=6 SDH_DEMO_CP_MEMORY=7680
#   SDH_DEMO_MEMORY=6912 (MiB, the control-plane node and each other node; docs/SANDBOX.md "Memory")
#   SDH_DEMO_DISK=120g SDH_PIPELINES=ccda-push (each pushed C-CDA, or a name starting csv-, CSV files from a folder
#   of the intake bucket, sdh-intake; one namespace sdh-<pipeline> each; one demo pipeline runs at a time)
#   SDH_TRANSFORMER=../healthcare-data-transformer (the transform stage's project, beside this one)
#
# Kept in $SDH_SANDBOX/sdh-demo/state (mode 700), made once and reused, since data encrypted or stored under them
# can't be read without them: the database and S3 credentials, Vault's unseal key and root token, the stages'
# Vault tokens, the stages' inbox key pairs and the FHIR stage's, gold's consumer key pair, the sandbox CA, and
# the WSTL set last built. Never delete it while the cluster's volumes hold data.
set -euo pipefail

# Everything from here to the last line is one group, which bash reads whole before it runs any of it. Without that it
# reads on as it goes, and an edit made during a run has it go on from the wrong place: on 2026-12-30 that was inside
# the delete command, and the cluster went with every volume in it.
{
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$ROOT/scripts/minikube-home.sh" || exit 1
[[ -n "${SDH_SANDBOX:-}" ]] || { echo "Set SDH_SANDBOX (see scripts/minikube-home.sh)" >&2; exit 1; }
command -v minikube >/dev/null || { echo "minikube is not installed" >&2; exit 1; }
for tool in openssl python3 envsubst; do
  command -v "$tool" >/dev/null || { echo "$tool is needed" >&2; exit 1; }
done

PROFILE="${SDH_DEMO_PROFILE:-sdh-demo}"
PIPELINES="${SDH_PIPELINES:-ccda-push}"
# The control harness's pipeline (harness-up): disposable, since its scenarios erase it.
HARNESS="harness"
# The pipeline of CSV files (SDH_PIPELINES=csv-files deploy; labels-check): fed from its folder in the shared intake
# bucket, split and converted as CSV with a header row, and mapped by the kit-made set csv-labels. A pipeline whose
# name starts csv- is one of these (pipeline_kind).
CSV_PIPELINE="csv-files"
INTAKE_BUCKET="sdh-intake"
DEPLOY="$ROOT/deploy/sandbox"
TRANSFORMER="${SDH_TRANSFORMER:-$ROOT/../healthcare-data-transformer}"
STATE="$SDH_SANDBOX/sdh-demo/state"
export KUBECONFIG="$SDH_KUBE_DIR/$PROFILE"
KAFKA_BROKERS="kafka-0.kafka.sdh-infra.svc:9092,kafka-1.kafka.sdh-infra.svc:9092,kafka-2.kafka.sdh-infra.svc:9092"
PRODUCER_SUBJECT="CN=producer-1,O=SDH Sandbox"
REGISTRY="localhost:5000"
# KEDA, which scales the stages (docs/STAGES.md §10). Its release publishes no checksum, so the
# manifest's was taken when it was pinned, and every download is checked against it.
KEDA_VERSION="2.21.0"
KEDA_SHA256="b43c89ffeef81722d7e2dd2c079d74789767a0f89cae1336cff784994814f6d7"
# Envoy Gateway, the control gateway's controller (gateway-up), pinned the same way.
EG_VERSION="1.10.0"
EG_SHA256="f87f4d59b983aa760da52a2a0002c612028106fe69beefdf3d30cfb03905944e"
# The pipeline whose transform stage's control API gateway-up puts behind the gateway: the first.
GATEWAY_PIPELINE="${PIPELINES%% *}"
# Partitions of each stage's input topic: the most pods KEDA could give a stage.
STAGE_PARTITIONS=6
# Memory (MiB; docs/SANDBOX.md "Memory"): each VM's size; what the kubelet keeps from pods on each node, measured
# 2026-11-07 (the VM's own use, about 1.5 GiB with its in-memory root filesystem, plus on the control-plane node
# Kubernetes' own pods, which reserve nothing); and the memory left free below which the kubelet evicts pods.
CP_MEMORY="${SDH_DEMO_CP_MEMORY:-7680}"
NODE_MEMORY="${SDH_DEMO_MEMORY:-6912}"
CP_RESERVED=2304
NODE_RESERVED=1664
EVICTION_MIB=256

say() { echo ">> $*"; }
kc() { minikube -p "$PROFILE" kubectl -- "$@"; }
infra() { kc -n sdh-infra "$@"; }

mkdir -p "$STATE"/{secrets,pki,keys}
chmod 700 "$STATE"

# secret <name>: a generated secret, made on first use and kept.
secret() {
  local file="$STATE/secrets/$1"
  [[ -s "$file" ]] || (umask 077; openssl rand -hex 24 > "$file")
  cat "$file"
}

# Pipeline names: ns <pipeline> is its namespace; prefix <pipeline> its Iceberg namespace and role prefix.
ns() { echo "sdh-$1"; }
prefix() { echo "${1//-/_}"; }
# all_pipelines: the demo pipelines, the harness's and the CSV pipeline, once each: the last two always, so that
# deploying them doesn't change SeaweedFS's identities and restart it.
all_pipelines() { printf '%s\n' $PIPELINES "$HARNESS" "$CSV_PIPELINE" | awk '!seen[$0]++'; }
# pipeline_kind <pipeline>: csv for a pipeline of CSV files fed from a bucket, else ccda (C-CDA pushed).
pipeline_kind() { if [[ "$1" == csv-* ]]; then echo csv; else echo ccda; fi; }
# pipeline_set <pipeline>: the WSTL set its transform stage maps with.
pipeline_set() {
  if [[ "$(pipeline_kind "$1")" == csv ]]; then echo "$STATE/wstl-csv-labels.tar.gz"
  else echo "$STATE/wstl-us-core.tar.gz"; fi
}
# pipeline_database <pipeline>: its database. The harness pipeline has one of its own, which its restore scenario
# backs up and restores whole (HIPAA.md §11.4, L3); the demo pipelines share sdh.
pipeline_database() { if [[ "$1" == "$HARNESS" ]]; then echo "sdh_$(prefix "$1")"; else echo sdh; fi; }
# pipeline_bucket <pipeline> <layer>: its bucket for a medallion layer. The harness pipeline has its own, which
# keep object versions, as a restore needs (the harness turns versioning on); the demo pipelines share theirs,
# without versions, so that what their maintenance deletes is gone.
pipeline_bucket() { if [[ "$1" == "$HARNESS" ]]; then echo "sdh-$1-$2"; else echo "sdh-$2"; fi; }

# --- Cluster ---------------------------------------------------------------------------------------------------

start_cluster() {
  local state
  state="$(minikube status -p "$PROFILE" --format '{{.Host}}' 2>/dev/null | head -n 1 || true)"
  [[ "$state" == "Running" ]] || boot_cluster
  # Each harmless to repeat, and needed after any start (minikube's or the script's).
  reserve_node_memory
  restore_registry
  keep_control_plane
  kc apply -f "$DEPLOY/cluster/local-path-storage.yaml" >/dev/null
  kc -n local-path-storage rollout status deploy/local-path-provisioner --timeout=300s >/dev/null
}

# boot_cluster: starts the cluster's VMs, sized and checked against the host's memory, or makes the cluster.
boot_cluster() {
  mkdir -p "$(dirname "$KUBECONFIG")"
  if minikube profile list -o json 2>/dev/null | python3 -c '
import json, sys
names = [p["Name"] for p in json.load(sys.stdin).get("valid", [])]
sys.exit(0 if sys.argv[1] in names else 1)' "$PROFILE"; then
    size_vms
    host_guard_cluster
    say "Starting minikube profile '$PROFILE'"
    minikube start -p "$PROFILE"
  else
    local n
    n=${SDH_DEMO_NODES:-3}
    host_guard_cluster "$n"
    say "Creating minikube profile '$PROFILE': $n nodes × ${SDH_DEMO_CPUS:-6} CPUs, ${CP_MEMORY} MiB for the" \
      "control-plane node and ${NODE_MEMORY} MiB for each other, ${SDH_DEMO_DISK:-120g} disk, Calico, under" \
      "$MINIKUBE_HOME"
    minikube start -p "$PROFILE" --driver=kvm2 --container-runtime=docker --kubernetes-version=v1.37.0 \
      --nodes="$n" --cpus="${SDH_DEMO_CPUS:-6}" --memory="${NODE_MEMORY}m" \
      --disk-size="${SDH_DEMO_DISK:-120g}" --cni=calico --addons=registry,metrics-server
    # Node-local volumes (local-path) instead of minikube's single-node hostpath provisioner.
    minikube -p "$PROFILE" addons disable storage-provisioner
    minikube -p "$PROFILE" addons disable default-storageclass
    # minikube gives every node the same memory: the control-plane node is given its own while stopped.
    if ((CP_MEMORY != NODE_MEMORY)); then
      minikube stop -p "$PROFILE" >/dev/null
      size_vms
      minikube start -p "$PROFILE"
    fi
  fi
}

# demo_vms: the cluster's VMs (libvirt domains), the control-plane node first.
demo_vms() {
  virsh -c qemu:///system list --all --name 2>/dev/null | grep -E "^$PROFILE(-m[0-9]+)?\$" | sort
}

# vm_target <domain>: the memory it should have, in MiB.
vm_target() {
  if [[ "$1" == "$PROFILE" ]]; then echo "$CP_MEMORY"; else echo "$NODE_MEMORY"; fi
}

# size_vms: gives each stopped VM its memory (docs/SANDBOX.md "Memory"). Everything on the VMs' disks is kept; a
# running VM is changed only once stopped.
size_vms() {
  local vm target
  for vm in $(demo_vms); do
    target=$(vm_target "$vm")
    [[ "$(sdh_vm_mib "$vm")" == "$target" ]] && continue
    if [[ "$(virsh -c qemu:///system domstate "$vm" 2>/dev/null)" != "shut off" ]]; then
      say "  $vm has $(sdh_vm_mib "$vm") MiB rather than $target; stop the cluster and run up to change it"
      continue
    fi
    say "  Giving $vm $target MiB (it had $(sdh_vm_mib "$vm"))"
    virsh -c qemu:///system setmaxmem "$vm" "${target}M" --config >/dev/null
    virsh -c qemu:///system setmem "$vm" "${target}M" --config >/dev/null
  done
}

# host_guard_cluster [nodes]: refuses to start the cluster's stopped VMs, or the given number of new ones, if the
# host couldn't spare their memory (minikube-home.sh).
host_guard_cluster() {
  local vms=() vm i
  if [[ -n "${1:-}" ]]; then
    vms+=("$CP_MEMORY:$PROFILE")
    for ((i = 2; i <= $1; i++)); do vms+=("$NODE_MEMORY:$PROFILE-m0$i"); done
  else
    for vm in $(demo_vms); do
      [[ "$(virsh -c qemu:///system domstate "$vm" 2>/dev/null)" == "running" ]] && continue
      vms+=("$(vm_target "$vm"):$vm")
    done
  fi
  ((${#vms[@]} == 0)) || sdh_host_guard "${vms[@]}" || exit 1
}

# reserve_node_memory: tells each node's kubelet what the VM itself uses, so pods are only given what is really
# there, and to evict pods before the node runs out (minikube sets neither). Without it, every node offered pods
# its whole memory, and under load the control-plane node ran out (docs/SANDBOX.md "Checked"). minikube writes
# the kubelet's configuration at every start, so this runs at every start.
reserve_node_memory() {
  local node reserved changed
  for node in $(kc get nodes -o name | cut -d/ -f2); do
    if [[ "$node" == "$PROFILE" ]]; then reserved=$CP_RESERVED; else reserved=$NODE_RESERVED; fi
    changed="$(minikube -p "$PROFILE" ssh --native-ssh=false -n "$node" -- \
      "sudo sh -s ${reserved}Mi ${EVICTION_MIB}Mi" < <(kubelet_memory_script) | tr -d '\r')"
    [[ "$changed" == *changed* ]] \
      && say "  $node: ${reserved} MiB kept from pods, which are evicted below ${EVICTION_MIB} MiB free"
  done
  wait_for 120 kc wait --for=condition=Ready nodes --all --timeout=10s || { kc get nodes; exit 1; }
}

# kubelet_memory_script: run on a node as root with <reserved> <eviction>: sets systemReserved memory and
# evictionHard memory.available in the kubelet's configuration, keeping minikube's other thresholds, and restarts
# the kubelet if that changed anything (its pods keep running). Prints "changed" or "same".
kubelet_memory_script() {
  cat <<'SCRIPT'
config=/var/lib/kubelet/config.yaml
awk -v r="$1" -v e="$2" '
  /^systemReserved:/ { skip = 1; next }
  /^evictionHard:/ {
    print "evictionHard:"; print "  memory.available: \"" e "\""; hard = 1; skip = 0
    rest = $0; sub(/^evictionHard:[ ]*/, "", rest)
    if (rest != "" && rest != "{}") print "  " rest
    next
  }
  skip && /^[ ]/ { next }
  hard && /^  memory\.available:/ { next }
  { skip = 0; if (!/^[ ]/) hard = 0; print }
  END { print "systemReserved:"; print "  memory: " r }
' "$config" > /tmp/kubelet-config.yaml || exit 1
grep -q '^evictionHard:' /tmp/kubelet-config.yaml \
  || printf 'evictionHard:\n  memory.available: "%s"\n' "$2" >> /tmp/kubelet-config.yaml
if cmp -s /tmp/kubelet-config.yaml "$config"; then
  echo same
else
  cp /tmp/kubelet-config.yaml "$config" && systemctl restart kubelet && echo changed
fi
SCRIPT
}

# restore_registry: the cluster's registry keeps images only in its container, so a restart empties it, and a pod
# then can't start on a node that hasn't the image yet. Pushed again from the first node's Docker, which keeps
# them on its disk; each must come back under the digest it is deployed by.
restore_registry() {
  local list
  for list in images.env images-before.env; do
    [[ -s "$STATE/$list" ]] && restore_registry_list "$STATE/$list"
  done
  return 0
}

restore_registry_list() {
  local line ref repo digest tag
  # Read on its own descriptor: minikube ssh reads stdin.
  while IFS= read -r line <&3; do
    ref="${line#*=}"; repo="${ref%@*}"; digest="${ref#*@}"
    minikube -p "$PROFILE" ssh -- "curl -sf -o /dev/null \
      -H 'Accept: application/vnd.docker.distribution.manifest.v2+json' \
      http://localhost:5000/v2/${repo#*/}/manifests/$digest" 2>/dev/null && continue
    tag="$(minikube -p "$PROFILE" ssh -- "docker images --digests --format '{{.Repository}}:{{.Tag}} {{.Digest}}' \
      | awk -v d=$digest -v r=$repo '\$2 == d && index(\$1, r \":\") == 1 && \$1 !~ /<none>/ {print \$1; exit}'" \
      | tr -d '\r')"
    if [[ -z "$tag" ]]; then
      say "  $repo@$digest is in neither the registry nor the first node's Docker: run images again"
      continue
    fi
    minikube -p "$PROFILE" ssh -- "docker push -q $tag >/dev/null" \
      && minikube -p "$PROFILE" ssh -- "curl -sf -o /dev/null \
        -H 'Accept: application/vnd.docker.distribution.manifest.v2+json' \
        http://localhost:5000/v2/${repo#*/}/manifests/$digest" \
      && say "  Pushed $tag to the registry again" \
      || say "  $tag pushed again under another digest than $digest: run images again"
  done 3< "$1"
}

# keep_control_plane: keeps the control-plane node for the services whose volumes are there (Kafka's first
# broker, Postgres, SeaweedFS, Vault, LGTM: they tolerate the taint) and Kubernetes' own pods, and moves
# anything else running there to another node. A pod that had found room there would otherwise hold memory a
# service needs when it restarts. Not on a single-node cluster.
keep_control_plane() {
  (($(kc get nodes --no-headers | wc -l) > 1)) || return 0
  kc taint nodes "$PROFILE" node-role.kubernetes.io/control-plane=:NoSchedule --overwrite >/dev/null
  local n p namespaces="sdh-producers"
  for p in $PIPELINES; do namespaces+=" $(ns "$p")"; done
  for n in $namespaces; do
    kc get ns "$n" >/dev/null 2>&1 || continue
    kc -n "$n" delete pods --field-selector "spec.nodeName=$PROFILE" --wait=false >/dev/null
  done
  infra delete pods -l app=otel-collector --field-selector "spec.nodeName=$PROFILE" --wait=false \
    >/dev/null 2>&1 || true
}

# --- Shared services -------------------------------------------------------------------------------------------

# s3_config: every stage's access key, and the buckets each may use (the medallion layers).
s3_config() {
  local identities=() p
  identities+=("$(s3_identity sandbox-admin "$(secret s3-sandbox-admin)" Admin Read Write List Tagging)")
  # The harness pipeline's too, always, so that starting and ending it doesn't restart SeaweedFS.
  local b s a
  for p in $(all_pipelines); do
    b="$(pipeline_bucket "$p" bronze)"; s="$(pipeline_bucket "$p" silver)"; a="$(pipeline_bucket "$p" audit)"
    # Each stage also writes its audit archive to the pipeline's audit bucket (DESIGN.md (jc)).
    # A CSV pipeline's landing node also reads, claims and deletes in the intake bucket (its folder there).
    local intake=()
    [[ "$(pipeline_kind "$p")" != csv ]] \
      || intake=("Read:$INTAKE_BUCKET" "Write:$INTAKE_BUCKET" "List:$INTAKE_BUCKET")
    identities+=("$(s3_identity "landing-$p" "$(secret "s3-landing-$p")" \
      "Read:$b" "Write:$b" "List:$b" "Tagging:$b" "Read:$a" "Write:$a" "List:$a" "${intake[@]}")")
    identities+=("$(s3_identity "splitter-$p" "$(secret "s3-splitter-$p")" "Read:$b" "List:$b" \
      "Read:$s" "Write:$s" "List:$s" "Tagging:$s" "Read:$a" "Write:$a" "List:$a")")
    identities+=("$(s3_identity "convert-$p" "$(secret "s3-convert-$p")" \
      "Read:$s" "Write:$s" "List:$s" "Tagging:$s" "Read:$a" "Write:$a" "List:$a")")
    # The transform stage also reads its consent feed, a folder of the intake bucket (LOCKBOX.md §6.2).
    identities+=("$(s3_identity "fhir-$p" "$(secret "s3-fhir-$p")" "Read:$s" "List:$s" \
      Read:sdh-gold Write:sdh-gold List:sdh-gold Tagging:sdh-gold "Read:$a" "Write:$a" "List:$a" \
      "Read:$INTAKE_BUCKET" "List:$INTAKE_BUCKET")")
    # Gold's reader reads gold only.
    identities+=("$(s3_identity "gold-reader-$p" "$(secret "s3-gold-reader-$p")" Read:sdh-gold List:sdh-gold)")
  done
  local IFS=,
  echo "{\"identities\":[${identities[*]}]}"
}

# s3_identity <name> <secret key> <action>...
s3_identity() {
  python3 -c '
import json, sys
name, key, actions = sys.argv[1], sys.argv[2], sys.argv[3:]
print(json.dumps({"name": name, "credentials": [{"accessKey": name, "secretKey": key}], "actions": actions}))
' "$@"
}

start_services() {
  say "Shared services (namespace sdh-infra)"
  kc apply -f "$DEPLOY/infra/namespace.yaml" >/dev/null
  infra create secret generic postgres --from-literal=password="$(secret postgres)" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  infra create secret generic grafana --from-literal=admin-password="$(secret grafana)" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  infra create secret generic seaweedfs --from-file=s3.json=<(s3_config) \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  local manifest
  for manifest in postgres kafka seaweedfs vault telemetry; do
    kc apply -f "$DEPLOY/infra/$manifest.yaml" >/dev/null
  done
  # SeaweedFS reads its identities only at start: restart it if they changed.
  local digest
  digest="$(s3_config | sha256sum | cut -c1-16)"
  if [[ "$(infra get statefulset seaweedfs -o jsonpath='{.spec.template.metadata.annotations.sdh/s3-config}')" \
      != "$digest" ]]; then
    infra patch statefulset seaweedfs --type merge \
      -p "{\"spec\":{\"template\":{\"metadata\":{\"annotations\":{\"sdh/s3-config\":\"$digest\"}}}}}" >/dev/null
  fi
  # The collector runs only beside a split pod (telemetry.yaml): on a new cluster it waits for deploy's.
  local workload workloads=(statefulset/postgres statefulset/kafka statefulset/seaweedfs statefulset/lgtm)
  [[ -z "$(kc get pods -A -l app=splitter -o name)" ]] || workloads+=(deploy/otel-collector)
  for workload in "${workloads[@]}"; do
    infra rollout status "$workload" --timeout=600s >/dev/null || { infra get pods; exit 1; }
  done
  # A changed Vault StatefulSet replaces its pod, which starts sealed: unsealed only once the new pod is there.
  wait_for 300 vault_current || { infra get pods; exit 1; }
  setup_vault
  setup_buckets
  setup_topics
  setup_database
  setup_keda
}

# vault_current: vault-0 runs from its StatefulSet's latest revision.
vault_current() {
  [[ "$(infra get pod vault-0 -o jsonpath='{.metadata.labels.controller-revision-hash}')" \
      == "$(infra get statefulset vault -o jsonpath='{.status.updateRevision}')" \
    && "$(infra get pod vault-0 -o jsonpath='{.status.phase}')" == Running ]]
}

# setup_keda: the KEDA operator, from its pinned release manifest, kept under $SDH_SANDBOX once downloaded.
setup_keda() {
  local cache="$SDH_SANDBOX/sdh-demo/downloads" manifest
  manifest="$cache/keda-$KEDA_VERSION.yaml"
  mkdir -p "$cache"
  if [[ ! -s "$manifest" ]]; then
    say "Downloading KEDA $KEDA_VERSION"
    curl -sSfL --max-time 120 -o "$manifest.part" \
      "https://github.com/kedacore/keda/releases/download/v$KEDA_VERSION/keda-$KEDA_VERSION.yaml"
    mv "$manifest.part" "$manifest"
  fi
  if [[ "$(sha256sum "$manifest" | cut -d' ' -f1)" != "$KEDA_SHA256" ]]; then
    rm -f "$manifest"
    echo "KEDA $KEDA_VERSION's manifest doesn't match its pinned checksum" >&2
    exit 1
  fi
  say "KEDA $KEDA_VERSION (namespace keda)"
  # Its three pods ask for 100 MiB and may grow to 1000 MiB each, which the nodes are not sized for: held to
  # 128 MiB each (they use under 50), and run on the control-plane node, so the other two keep room for the
  # stages to scale (docs/SANDBOX.md "Memory").
  local work
  work="$(mktemp -d)"
  cp "$manifest" "$work/keda.yaml"
  printf '%s\n' 'apiVersion: kustomize.config.k8s.io/v1beta1' 'kind: Kustomization' 'resources: [keda.yaml]' \
    'patches:' "  - { target: { kind: Deployment, namespace: keda }, patch: '[{\"op\": \"replace\"," \
    "      \"path\": \"/spec/template/spec/containers/0/resources\", \"value\": {\"requests\":" \
    "      {\"cpu\": \"100m\", \"memory\": \"128Mi\"}, \"limits\": {\"memory\": \"128Mi\"}}}," \
    "      {\"op\": \"add\", \"path\": \"/spec/template/spec/tolerations\", \"value\":" \
    "      [{\"key\": \"node-role.kubernetes.io/control-plane\", \"operator\": \"Exists\"," \
    "      \"effect\": \"NoSchedule\"}]}, {\"op\": \"add\", \"path\": \"/spec/template/spec/affinity\"," \
    "      \"value\": {\"nodeAffinity\": {\"requiredDuringSchedulingIgnoredDuringExecution\":" \
    "      {\"nodeSelectorTerms\": [{\"matchExpressions\": [{\"key\":" \
    "      \"node-role.kubernetes.io/control-plane\", \"operator\": \"Exists\"}]}]}}}}]' }" \
    > "$work/kustomization.yaml"
  # Server-side: its CRDs are too large for the annotation a client-side apply keeps.
  kc kustomize "$work" | kc apply --server-side --force-conflicts -f - >/dev/null
  rm -rf "$work"
  local workload
  for workload in keda-operator keda-metrics-apiserver keda-admission; do
    kc -n keda rollout status "deploy/$workload" --timeout=300s >/dev/null || { kc -n keda get pods; exit 1; }
  done
}

# vault_sh <script>: runs a shell script in the Vault pod, logged in as root. The token goes over stdin, so it
# isn't in any command line.
vault_sh() {
  printf '%s\n' "$(cat "$STATE/secrets/vault-root-token")" \
    | infra exec -i vault-0 -- sh -c 'read -r VAULT_TOKEN; export VAULT_TOKEN; '"$1"
}

setup_vault() {
  local status
  status="$(infra exec vault-0 -- vault status -format=json 2>/dev/null || true)"
  if [[ "$(json_field "$status" initialized)" != "True" ]]; then
    [[ ! -s "$STATE/vault-init.json" ]] || { echo "Vault isn't initialised, but $STATE/vault-init.json" \
      "exists: is this the same Vault? Not initialising it again." >&2; exit 1; }
    say "Initialising Vault (unseal key and root token kept in $STATE)"
    (umask 077; infra exec vault-0 -- vault operator init -key-shares=1 -key-threshold=1 -format=json \
      > "$STATE/vault-init.json")
    (umask 077; python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["root_token"])' \
      "$STATE/vault-init.json" > "$STATE/secrets/vault-root-token")
    status="$(infra exec vault-0 -- vault status -format=json 2>/dev/null || true)"
  fi
  if [[ "$(json_field "$status" sealed)" == "True" ]]; then
    say "Unsealing Vault"
    python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["unseal_keys_b64"][0])' \
      "$STATE/vault-init.json" | infra exec -i vault-0 -- sh -c 'read -r KEY; vault operator unseal "$KEY"' \
      >/dev/null
  fi
  infra wait --for=condition=Ready pod/vault-0 --timeout=120s >/dev/null
  vault_sh 'vault secrets list -format=json | grep -q "\"transit/\"" || vault secrets enable transit' >/dev/null
  local p
  # The harness pipeline's keys and tokens too, made once, so that harness-up has them (its scenarios rotate
  # its stages to the second KEKs).
  for p in $(all_pipelines); do
    # The KEKs and signing keys never leave Vault, and can't be deleted (deletion_allowed is false), but for the
    # harness pipeline's KEKs, which its erasure scenario destroys (it allows their deletion first): made again here.
    vault_sh "
      for k in $p-landed-items $p-records $p-fhir $p-access-subjects $p-restrictions $(harness_keks "$p"); do
        vault read transit/keys/\$k >/dev/null 2>&1 || vault write -f transit/keys/\$k type=aes256-gcm96
      done
      for k in $p-landing-signing $p-splitter-signing $p-convert-signing $p-transform-signing $p-accounting; do
        vault read transit/keys/\$k >/dev/null 2>&1 || vault write -f transit/keys/\$k type=ecdsa-p256
      done" >/dev/null
    # The harness pipeline's stages may use a second KEK each too, which its keys scenario rotates them to.
    local landed="$p-landed-items" records="$p-records"
    [[ "$p" != "$HARNESS" ]] || { landed+=" $p-landed-items-2"; records+=" $p-records-2"; }
    # The landing node alone signs with the pipeline's accounting key: it closes accounting periods
    # (PIPELINE-ACCOUNTING.md §12).
    vault_policy "landing-$p" "$(kek_paths $landed)
      path \"transit/sign/$p-landing-signing/*\" { capabilities = [\"update\"] }
      path \"transit/keys/$p-landing-signing\" { capabilities = [\"read\"] }
      path \"transit/sign/$p-accounting/*\" { capabilities = [\"update\"] }
      path \"transit/keys/$p-accounting\" { capabilities = [\"read\"] }"
    # The access log's subject register KEK, at split and transform (ACCESS-LOG.md §5).
    vault_policy "splitter-$p" "$(kek_paths $landed $records $p-access-subjects)
      path \"transit/sign/$p-splitter-signing/*\" { capabilities = [\"update\"] }
      path \"transit/keys/$p-splitter-signing\" { capabilities = [\"read\"] }"
    vault_policy "convert-$p" "$(kek_paths $records)
      path \"transit/sign/$p-convert-signing/*\" { capabilities = [\"update\"] }
      path \"transit/keys/$p-convert-signing\" { capabilities = [\"read\"] }"
    # The lockbox's KEK; lockbox-keys-check moves the first pipeline's register to a second one and back.
    local restrictions="$p-restrictions"
    [[ "$p" != "$GATEWAY_PIPELINE" ]] || restrictions="${LB_RESTRICTIONS_KEKS:-$restrictions}"
    # Encrypt as well as decrypt with the records KEK: a stage checks each KEK at startup with a round trip.
    vault_policy "fhir-$p" "
      path \"transit/encrypt/$p-records\" { capabilities = [\"update\"] }
      path \"transit/decrypt/$p-records\" { capabilities = [\"update\"] }
      path \"transit/encrypt/$p-fhir\" { capabilities = [\"update\"] }
      path \"transit/decrypt/$p-fhir\" { capabilities = [\"update\"] }
      path \"transit/encrypt/$p-access-subjects\" { capabilities = [\"update\"] }
      path \"transit/decrypt/$p-access-subjects\" { capabilities = [\"update\"] }
$(kek_paths $restrictions)
      path \"transit/keys/$p-convert-signing\" { capabilities = [\"read\"] }
      path \"transit/sign/$p-transform-signing/*\" { capabilities = [\"update\"] }
      path \"transit/keys/$p-transform-signing\" { capabilities = [\"read\"] }"
    # Gold's reader (the gold check's lockbox mode, lockbox-check): unwraps gold's records and nothing else.
    vault_policy "gold-reader-$p" "
      path \"transit/decrypt/$p-fhir\" { capabilities = [\"update\"] }"
    local role
    for role in landing splitter convert fhir gold-reader; do
      vault_token "$role-$p"
    done
    vault_public_key "$p-landing-signing" > "$STATE/keys/$p-landing-signing-public.pem"
    vault_public_key "$p-splitter-signing" > "$STATE/keys/$p-splitter-signing-public.pem"
    vault_public_key "$p-convert-signing" > "$STATE/keys/$p-convert-signing-public.pem"
    # What a closed period's signed report is checked with.
    vault_public_key "$p-accounting" > "$STATE/keys/$p-accounting-public.pem"
  done
}

# harness_keks <pipeline>: the harness pipeline's second KEKs, which its keys scenario rotates its stages to;
# none for any other pipeline.
harness_keks() {
  [[ "$1" != "$HARNESS" ]] || echo "$1-landed-items-2 $1-records-2"
}

# kek_paths <kek>...: a policy's lines letting a stage wrap and unwrap with each KEK.
kek_paths() {
  local k
  for k in "$@"; do
    printf '      path "transit/encrypt/%s" { capabilities = ["update"] }\n' "$k"
    printf '      path "transit/decrypt/%s" { capabilities = ["update"] }\n' "$k"
  done
}

# json_field <json> <field>: a top-level field, as Python prints it.
json_field() {
  python3 -c 'import json,sys
try: print(json.loads(sys.argv[1]).get(sys.argv[2]))
except ValueError: print("")' "$1" "$2"
}

# vault_policy <name> <policy>
vault_policy() {
  vault_sh "printf '%s' '$2' | vault policy write $1 -" >/dev/null
}

# vault_token <policy>: a periodic token for a stage, renewed if it is still valid, made again if not. Unused for
# 32 days, it expires; `up` renews it.
vault_token() {
  local file="$STATE/secrets/vault-token-$1"
  if [[ -s "$file" ]] && vault_sh "vault token renew $(cat "$file")" >/dev/null 2>&1; then
    return
  fi
  vault_sh "vault token create -orphan -no-default-policy -policy=$1 -period=768h -display-name=$1 \
    -field=token" | (umask 077; cat > "$file")
}

# vault_public_key <key>: a Transit signing key's public half, as PEM.
vault_public_key() {
  vault_sh "vault read -format=json transit/keys/$1" | python3 -c '
import json, sys
data = json.load(sys.stdin)["data"]
print(data["keys"][str(data["latest_version"])]["public_key"].strip())'
}

setup_buckets() {
  local bucket
  for bucket in sdh-bronze sdh-silver sdh-gold sdh-audit "$INTAKE_BUCKET" "$(pipeline_bucket "$HARNESS" bronze)" \
      "$(pipeline_bucket "$HARNESS" silver)" "$(pipeline_bucket "$HARNESS" audit)"; do
    make_bucket "$bucket"
  done
}

# make_bucket <bucket>: made, or there already.
make_bucket() {
  local out deadline=$((SECONDS + 300))
  # Until it is made, or is there already: the S3 gateway takes a while to find its master after a restart.
  until out="$(infra exec statefulset/seaweedfs -- sh -c \
      "echo 's3.bucket.create -name $1' | weed shell -master=localhost:9333" 2>&1)" \
      && ! grep -q error <<<"$out" || grep -q "already exists" <<<"$out"; do
    ((SECONDS < deadline)) || { echo "Could not create bucket $1: $out" >&2; exit 1; }
    sleep 5
  done
}

setup_topics() {
  local p topic
  for p in $PIPELINES; do
    # The stages' inputs have a partition for each pod KEDA may run: messages are keyed by item or record, so
    # each item's and each record's messages stay in order on their partition, and nothing needs more. The rest,
    # gold's output and the dead-letter topics, have one.
    for topic in "$p.landed" "$p.split" "$p.records" "$p.fhir" "$p.convert.dlq" "$p.fhir.dlq"; do
      local partitions=1
      [[ "$topic" == "$p.landed" || "$topic" == "$p.split" || "$topic" == "$p.records" ]] \
        && partitions="$STAGE_PARTITIONS"
      infra exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create \
        --if-not-exists --topic "$topic" --partitions "$partitions" --replication-factor 3 \
        --config min.insync.replicas=2 >/dev/null
      # A topic made with fewer, before the stages scaled. Partitions are only ever added; a key's messages
      # already queued stay on their old partition, so do this with the topic drained.
      local have
      have="$(infra exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
        --describe --topic "$topic" | sed -n 's/.*PartitionCount: *\([0-9]*\).*/\1/p' | head -n 1)"
      if [[ -n "$have" && "$have" -lt "$partitions" ]]; then
        say "  $topic: $have partitions to $partitions"
        infra exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --alter \
          --topic "$topic" --partitions "$partitions" >/dev/null
      fi
    done
  done
}

# setup_database: a login role per stage, all acting as sdh_catalog, which owns the catalog's and leases' tables
# and the stages' registries (a schema per stage and pipeline, which the stage makes).
setup_database() {
  local p role sql
  sql="SELECT 'CREATE ROLE sdh_catalog NOLOGIN' WHERE NOT EXISTS
         (SELECT FROM pg_roles WHERE rolname = 'sdh_catalog')\\gexec
       GRANT ALL ON SCHEMA public TO sdh_catalog;
       GRANT CREATE ON DATABASE sdh TO sdh_catalog;"
  for p in $(all_pipelines); do
    for role in landing splitter convert fhir; do
      local name="${role}_$(prefix "$p")"
      sql+="
       SELECT 'CREATE ROLE $name LOGIN IN ROLE sdh_catalog' WHERE NOT EXISTS
         (SELECT FROM pg_roles WHERE rolname = '$name')\\gexec
       ALTER ROLE $name PASSWORD '$(secret "db-$role-$p")';
       ALTER ROLE $name SET role = 'sdh_catalog';"
    done
    # Gold's reader (lockbox-check's gold check), a login of its own, as a buyer's reader is: the catalog's tables
    # to read, and the lockbox's reader role, which lockbox-check lets read the register's schema
    # (deploy/reference/postgres-layout.sql makes the same role).
    local reader="gold_reader_$(prefix "$p")" restrictions="restrictions_reader_$(prefix "$p")"
    sql+="
       SELECT 'CREATE ROLE $reader LOGIN' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '$reader')\\gexec
       ALTER ROLE $reader PASSWORD '$(secret "db-gold-reader-$p")';
       SELECT 'CREATE ROLE $restrictions NOLOGIN' WHERE NOT EXISTS
         (SELECT FROM pg_roles WHERE rolname = '$restrictions')\\gexec
       COMMENT ON ROLE $restrictions IS 'sdh:restrictions-reader';
       GRANT $restrictions TO $reader;"
  done
  printf '%s\n' "$sql" | infra exec -i postgres-0 -- env PGPASSWORD="" \
    psql -q -v ON_ERROR_STOP=1 -U postgres -d sdh >/dev/null
}

# --- Keys and certificates -------------------------------------------------------------------------------------

# ec_key <file stem> <passphrase>: an EC P-256 key pair, made once: <stem>.pem (encrypted PKCS#8) and
# <stem>-public.pem.
ec_key() {
  [[ -s "$1.pem" ]] && return
  (umask 077
   openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 2>/dev/null \
     | openssl pkcs8 -topk8 -v2 aes-256-cbc -v2prf hmacWithSHA256 -passout "pass:$2" -out "$1.pem")
  openssl pkey -in "$1.pem" -passin "pass:$2" -pubout -out "$1-public.pem"
}

fingerprint() { openssl pkey -pubin -in "$1" -outform DER | sha256sum | cut -d' ' -f1; }

# pki: the sandbox CA, the producer's client certificate, and each landing node's server certificate.
pki() {
  local dir="$STATE/pki"
  if [[ ! -s "$dir/ca.crt" ]]; then
    (umask 077; openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 3650 \
      -subj "/O=SDH Sandbox/CN=SDH Sandbox CA" -addext "keyUsage=critical,keyCertSign,cRLSign" \
      -keyout "$dir/ca.key" -out "$dir/ca.crt" 2>/dev/null)
  fi
  # A CA made before 2026-12-23 has no key usage, which Python 3.13 and later refuse: its certificate is made again
  # from the same key and name, so every certificate it signed stays good.
  if ! openssl x509 -in "$dir/ca.crt" -noout -ext keyUsage 2>/dev/null | grep -q "Certificate Sign"; then
    openssl req -x509 -key "$dir/ca.key" -days 3650 -subj "/O=SDH Sandbox/CN=SDH Sandbox CA" \
      -addext "keyUsage=critical,keyCertSign,cRLSign" -out "$dir/ca.crt.new"
    cp --update=none "$dir/ca.crt" "$dir/ca-no-key-usage.crt"
    mv "$dir/ca.crt.new" "$dir/ca.crt"
  fi
  issue "$dir/producer" "/O=SDH Sandbox/CN=producer-1" "extendedKeyUsage=clientAuth"
  local p n
  for p in $(all_pipelines); do
    n="$(ns "$p")"
    issue "$dir/landing-$p" "/O=SDH Sandbox/CN=landing.$n.svc" \
      "extendedKeyUsage=serverAuth
subjectAltName=DNS:landing.$n.svc,DNS:landing.$n.svc.cluster.local,DNS:landing.$n"
  done
  # The harness's control APIs, one certificate for the three: by their Services' names, and by localhost, as
  # the harness reaches them through port-forwards.
  n="$(ns "$HARNESS")"
  issue "$dir/control-$HARNESS" "/O=SDH Sandbox/CN=sdh-control.$n.svc" \
    "extendedKeyUsage=serverAuth
subjectAltName=DNS:sdh-control-landing.$n.svc,DNS:sdh-control-split.$n.svc,DNS:sdh-control-convert.$n.svc,\
DNS:localhost,IP:127.0.0.1"
}

# issue <stem> <subject> <extensions>: a certificate from the sandbox CA, made once.
issue() {
  [[ -s "$1.crt" ]] && return
  (umask 077; openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "$2" -keyout "$1.key.tmp" \
    -out "$1.csr" 2>/dev/null
   openssl pkcs8 -topk8 -nocrypt -in "$1.key.tmp" -out "$1.key"
   rm -f "$1.key.tmp")
  openssl x509 -req -in "$1.csr" -CA "$STATE/pki/ca.crt" -CAkey "$STATE/pki/ca.key" -CAcreateserial \
    -days 825 -extfile <(printf '%s\n' "$3") -out "$1.crt" 2>/dev/null
  rm -f "$1.csr"
}

# --- Images ----------------------------------------------------------------------------------------------------

build_images() {
  build_image_set "$ROOT" "$TRANSFORMER" "" images.env
}

# build_image_set <connectors> <transformer> <tag> <list> [Maven option...]: builds the four customer images from
# the two projects' folders, tagged <tag> (by default each project's version), pushes them to the cluster's
# registry and writes their digests to $STATE/<list>, which deploy reads (SDH_IMAGES). The current sources' set
# (images.env) also gives the WSTL set; another set (images-before.env) is deployed with that same WSTL set.
build_image_set() {
  local src="$1" tsrc="$2" tag="$3" list="$4"
  shift 4
  local mvn=("$@")
  local version
  version="$(cd "$src" && ./mvnw -q "${mvn[@]}" -N help:evaluate -Dexpression=project.version -DforceStdout)"
  # The sdh-it VM and the cluster don't both fit in the host's memory (docs/SANDBOX.md "Memory"): the images are
  # built with the cluster stopped, saved to the sandbox disk, and loaded once sdh-it is stopped again.
  local state archive="$SDH_SANDBOX/sdh-demo/images.tar"
  state="$(minikube status -p "$PROFILE" --format '{{.Host}}' 2>/dev/null | head -n 1 || true)"
  if [[ "$state" == "Running" ]]; then
    say "Stopping the cluster while sdh-it builds (everything on it is kept)"
    minikube stop -p "$PROFILE" >/dev/null
  fi
  [[ -f "$tsrc/transform-stage/pom.xml" ]] || { echo "No transform stage at $tsrc: set" \
    "SDH_TRANSFORMER to the healthcare-data-transformer folder" >&2; exit 1; }
  local transform_version
  transform_version="$(cd "$tsrc" && ./mvnw -q "${mvn[@]}" -N help:evaluate -Dexpression=project.version \
    -DforceStdout)"
  local stage_tag="${tag:-$version}" transform_tag="${tag:-$transform_version}"
  say "Building the customer images ($stage_tag, the transform stage $transform_tag) in the sdh-it VM"
  # Installed, not only packaged: the transformer is built on this repository's libraries and build kit from the
  # local Maven repository, so it is built on them as they are here. Its set is mapping's, from the same
  # repository (mapping installed); its build copies it to target/test-sets.
  (cd "$src" && ./mvnw -q "${mvn[@]}" install -DskipTests)
  (cd "$tsrc" && ./mvnw -q "${mvn[@]}" package -DskipTests)
  if [[ "$list" == "images.env" ]]; then
    cp "$tsrc/transform-stage/target/test-sets/us-core.tar.gz" "$STATE/wstl-us-core.tar.gz.tmp"
    mv "$STATE/wstl-us-core.tar.gz.tmp" "$STATE/wstl-us-core.tar.gz"
    wstl_digest "$STATE/wstl-us-core.tar.gz" >/dev/null
    csv_set
  fi
  # module=image: the split stage kept its module's name, file-connector. Each is built from its module's folder,
  # in its project, with this script's Docker files and pinned bases.
  local apps=(landing-connector=landing-connector file-connector=split-stage convert-stage=convert-stage) app
  for app in "${apps[@]}"; do
    SDH_IT_STOP=0 SDH_SKIP_MAVEN=1 SDH_IMAGE="sdh/${app#*=}:$stage_tag" "$ROOT/scripts/build-image.sh" \
      "$src/${app%%=*}" customer
  done
  SDH_IT_STOP=0 SDH_SKIP_MAVEN=1 SDH_IMAGE="sdh/transform-stage:$transform_tag" \
    "$ROOT/scripts/build-image.sh" "$tsrc/transform-stage" customer
  (source "$ROOT/scripts/minikube-env.sh" >/dev/null
   docker save "sdh/landing-connector:$stage_tag" "sdh/split-stage:$stage_tag" "sdh/convert-stage:$stage_tag" \
     "sdh/transform-stage:$transform_tag") > "$archive.part"
  mv "$archive.part" "$archive"
  say "Stopping the sdh-it VM"
  MINIKUBE_HOME="$MINIKUBE_HOME" minikube stop -p "${SDH_IT_PROFILE:-sdh-it}" >/dev/null
  start_cluster
  say "Copying them to the cluster's registry ($REGISTRY on every node)"
  # Loaded into the first node's Docker and pushed from there: the registry addon answers on localhost:5000 on
  # every node, and the VMs' networks can't reach each other.
  minikube -p "$PROFILE" ssh --native-ssh=false -- docker load < "$archive" >/dev/null
  rm -f "$archive"
  : > "$STATE/$list.tmp"
  for app in "${apps[@]}" transform-stage="transform-stage:$transform_tag"; do
    app="${app#*=}"
    [[ "$app" == *:* ]] || app="$app:$stage_tag"
    minikube -p "$PROFILE" ssh -- "docker tag sdh/$app $REGISTRY/sdh/$app \
      && docker push -q $REGISTRY/sdh/$app >/dev/null"
    # Deployed by digest, so a rebuild under the same SNAPSHOT version is a new image to Kubernetes. The image's
    # own digest in this repository: another tag of it (images-before.env) has its own.
    local digest
    digest="$(minikube -p "$PROFILE" ssh -- docker inspect --format "'{{index .RepoDigests 0}}'" \
      "$REGISTRY/sdh/$app" | tr -d '\r')"
    app="${app%%:*}"
    echo "${app//-/_}=$digest" >> "$STATE/$list.tmp"
    say "  $digest"
  done
  mv "$STATE/$list.tmp" "$STATE/$list"
}

# build_before_images <connectors revision> [<transformer revision>]: the release before (docs/SANDBOX.md, "Going
# back"), built from the two repositories' commits as `git archive` gives them, so neither working folder is
# touched, into $SDH_SANDBOX/sdh-demo/before. The transformer's commit is by default its last before the
# connectors' one. Its own local Maven repository, falling back to ~/.m2 for what it hasn't, so the older
# SNAPSHOT libraries never replace the current ones there. Online, as `images` is: only an online build makes the
# SBOM the customer images carry.
build_before_images() {
  local rev="$1" trev="${2:-}" sha tsha
  sha="$(git -C "$ROOT" rev-parse --verify --quiet "$rev^{commit}")" || { echo "No commit $rev in $ROOT" >&2
    exit 2; }
  if [[ -z "$trev" ]]; then
    tsha="$(git -C "$TRANSFORMER" rev-list -1 --before="$(git -C "$ROOT" show -s --format=%cI "$sha")" HEAD)"
  else
    tsha="$(git -C "$TRANSFORMER" rev-parse --verify --quiet "$trev^{commit}")" || { echo "No commit $trev in" \
      "$TRANSFORMER" >&2; exit 2; }
  fi
  local dir="$SDH_SANDBOX/sdh-demo/before"
  say "The release before: connectors ${sha:0:7}, transformer ${tsha:0:7} (in $dir)"
  rm -rf "$dir/connectors" "$dir/transformer"
  mkdir -p "$dir/connectors" "$dir/transformer" "$dir/m2"
  git -C "$ROOT" archive "$sha" | tar -x -C "$dir/connectors"
  git -C "$TRANSFORMER" archive "$tsha" | tar -x -C "$dir/transformer"
  build_image_set "$dir/connectors" "$dir/transformer" "before-${sha:0:7}" images-before.env \
    "-Dmaven.repo.local=$dir/m2" "-Dmaven.repo.local.tail=$HOME/.m2/repository"
  echo "connectors=$sha transformer=$tsha" > "$STATE/images-before.rev"
}

# going_back: the current release deployed and checked, then the release before (images-before) deployed over the
# tables the current one made and checked, then the current one again and checked (docs/SANDBOX.md, "Going back";
# UPGRADES.md §4). Each stage's audit of letting a release in is shown after each deploy.
going_back() {
  [[ -s "$STATE/images-before.env" ]] || { echo "No release before yet: run scripts/sandbox.sh images-before" \
    "<commit>" >&2; exit 1; }
  say "The current release"
  deploy_pipelines
  check
  releases_let_in
  say "Going back to the release before ($(cat "$STATE/images-before.rev"))"
  (SDH_IMAGES=images-before.env; deploy_pipelines)
  check
  releases_let_in
  say "Forward to the current release again"
  deploy_pipelines
  check
  releases_let_in
}

# releases_let_in: each stage pod's last log of the release it let in (and how) or held.
releases_let_in() {
  local p ns pod
  for p in $PIPELINES; do
    for ns in "$(ns "$p")" sdh-fhir; do
      for pod in $(kc -n "$ns" get pods -o name 2>/dev/null | grep -E "split|convert|transform-$p" || true); do
        echo "  $ns/${pod#pod/}: $(kc -n "$ns" logs "$pod" 2>/dev/null \
          | grep -oE 'stage\.version_(let_in|blocked)[^"]*' | tail -n 1 || true)"
      done
    done
  done
}

# --- Pipelines -------------------------------------------------------------------------------------------------

deploy_pipelines() {
  need_images
  deploy_producer
  kc apply -f "$DEPLOY/fhir/namespace.yaml" >/dev/null
  hold_others
  local p
  for p in $PIPELINES; do
    deploy_pipeline "$p"
  done
  kc -n sdh-producers rollout status deploy/producer --timeout=300s >/dev/null
  infra rollout status deploy/otel-collector --timeout=300s >/dev/null
}

# wstl_digest <set.tar.gz>: the set's digest, as the transform stage computes it (its set-digest command, from the
# transformer's jar), kept beside the set as <set>.digest until the set changes. The set's ConfigMap is named by
# its first 12 hex digits, immutable, and the stage pinned to it (sdh.transform.wstl-digest), so a new set is a new
# ConfigMap and a change of the Deployment, never an edit under running pods.
wstl_digest() {
  local set="$1" jar
  if [[ ! -s "$set.digest" || "$set.digest" -ot "$set" ]]; then
    jar="$(transformer_jar)"
    java -jar "$jar" set-digest "$set" 2>/dev/null | awk '{print $1}' > "$set.digest.tmp" || true
    grep -qE '^[0-9a-f]{64}$' "$set.digest.tmp" \
      || { rm -f "$set.digest.tmp"; echo "set-digest could not read the WSTL set $set" >&2; exit 1; }
    mv "$set.digest.tmp" "$set.digest"
  fi
  cat "$set.digest"
}

# csv_set: the CSV pipeline's set, csv-labels, made with the WSTL set kit as a delivery team would (WSTL-SET-KIT.md):
# `wstl-set new` from the CSV template, the row's label columns added (scripts/csv-labels-set.py), and `wstl-set
# check`, which packs it, without the HL7 validator (offline). Into $STATE/wstl-csv-labels.tar.gz.
csv_set() {
  local work jar
  jar="$(transformer_jar)"
  work="$(mktemp -d)"
  (cd "$work" && java -jar "$jar" wstl-set new csv-labels --input csv-row/2 --makes fhir-r4/csv-labels >/dev/null)
  python3 -I "$ROOT/scripts/csv-labels-set.py" "$work/csv-labels"
  (cd "$work/csv-labels" && java -jar "$jar" wstl-set add-case sources/labelled.csv >/dev/null)
  if ! (cd "$work/csv-labels" && java -jar "$jar" wstl-set check --no-validation > "$work/check.txt" 2>&1); then
    cat "$work/check.txt" >&2; rm -rf "$work"; echo "The set csv-labels didn't pass the kit's check" >&2; exit 1
  fi
  # The header the set was made for, which the split stage takes files with and no other (CSV-PRIVACY.md P1).
  sed -n 's/^Split setting: csv\.columns=//p' "$work/check.txt" > "$STATE/wstl-csv-labels.columns"
  [[ -s "$STATE/wstl-csv-labels.columns" ]] || { echo "The kit's check gave no csv.columns" >&2; exit 1; }
  cp "$work/csv-labels/out/set.tar.gz" "$STATE/wstl-csv-labels.tar.gz.tmp"
  mv "$STATE/wstl-csv-labels.tar.gz.tmp" "$STATE/wstl-csv-labels.tar.gz"
  rm -rf "$work"
  wstl_digest "$STATE/wstl-csv-labels.tar.gz" >/dev/null
}

# transformer_jar: the transformer's jar, for its set-digest command.
transformer_jar() {
  local jar
  jar="$(ls "$TRANSFORMER"/transform-stage/target/transform-stage-*.jar 2>/dev/null \
    | grep -v -e '-sources' -e '-javadoc' | head -n 1 || true)"
  [[ -n "$jar" ]] || { echo "No transformer jar in $TRANSFORMER/transform-stage/target:" \
    "run scripts/sandbox.sh images" >&2; exit 1; }
  echo "$jar"
}

# wstl_signed <set.tar.gz>: the set signed, as a reviewer signs one (the transform stage's README, "Or sign it"):
# the sandbox's one set signer, $STATE/keys/wstl-signing.pem (made once, EC P-256), signs the line set-digest
# prints, into <set>.sig (DER), kept while it still verifies: ECDSA signs differently each time, and the set's
# ConfigMap, which holds it, is immutable. The stages check it (sdh.transform.wstl-signers), and
# debug-access-check signs a set not yet deployed with the same key for coverage (DEBUG-ACCESS.md §13.18).
wstl_signed() {
  local set="$1" key="$STATE/keys/wstl-signing.pem"
  if [[ ! -s "$key" ]]; then
    (umask 077; openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$key" 2>/dev/null)
    openssl pkey -in "$key" -pubout -out "$STATE/keys/wstl-signing-public.pem"
  fi
  local statement
  statement="$(java -jar "$(transformer_jar)" set-digest "$set" 2>/dev/null)"
  [[ -n "$statement" ]] || { echo "set-digest could not read the WSTL set $set" >&2; exit 1; }
  if [[ ! -s "$set.sig" ]] || ! printf '%s\n' "$statement" | openssl dgst -sha256 \
      -verify "$STATE/keys/wstl-signing-public.pem" -signature "$set.sig" >/dev/null 2>&1; then
    printf '%s\n' "$statement" | openssl dgst -sha256 -sign "$key" -out "$set.sig.tmp" \
      || { rm -f "$set.sig.tmp"; echo "Could not sign the WSTL set $set" >&2; exit 1; }
    mv "$set.sig.tmp" "$set.sig"
  fi
}

# signed_set: a filter turning on the README's commented signed-set lines in a transform Deployment.
signed_set() {
  sed -e 's/^\( *\)# \(- { name: SDH_TRANSFORM_WSTLSIGN\)/\1\2/' \
    -e 's/^\( *\)# \(- { name: wstl-signers, \)/\1\2/'
}

# need_images: the images' digests, from the last `images` (or, with SDH_IMAGES=images-before.env, the last
# `images-before`), and the WSTL set.
need_images() {
  local list="${SDH_IMAGES:-images.env}"
  [[ "$list" == "images.env" || "$list" == "images-before.env" ]] || { echo "SDH_IMAGES is images.env or" \
    "images-before.env" >&2; exit 1; }
  [[ -s "$STATE/$list" ]] || { echo "No images yet: run scripts/sandbox.sh images" >&2; exit 1; }
  # shellcheck source=/dev/null
  source "$STATE/$list"
  [[ -n "${split_stage:-}" && -n "${convert_stage:-}" && -n "${transform_stage:-}" ]] || { echo "No split," \
    "convert and transform stage images (made before the stages): run scripts/sandbox.sh images" >&2; exit 1; }
  [[ -s "$STATE/wstl-us-core.tar.gz" ]] || { echo "No WSTL set: run scripts/sandbox.sh images" >&2; exit 1; }
  local p
  for p in $PIPELINES; do
    [[ -s "$(pipeline_set "$p")" ]] || { echo "No WSTL set for $p: run scripts/sandbox.sh images" >&2; exit 1; }
  done
}

# deploy_producer: the certificates, and the producer that pushes to the landing nodes.
deploy_producer() {
  pki
  kc apply -f "$DEPLOY/producers/producer.yaml" >/dev/null
  kc -n sdh-producers create secret generic producer --from-file=ca.crt="$STATE/pki/ca.crt" \
    --from-file=tls.crt="$STATE/pki/producer.crt" --from-file=tls.key="$STATE/pki/producer.key" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
}

# reference_policies <pipeline>: the pipeline's namespace held to the reference network policies
# (deploy/reference/network-policies.yaml, docs/security/NETWORK.md §4) in place of the sandbox's own, with the
# sandbox's services in place of the cloud's: SeaweedFS (8333) and Vault (8200) beside Postgres, Kafka on 9092 and
# the collector in sdh-infra; no private endpoints or source to reach (a documentation range, 192.0.2.0/24); the
# landing node app: landing, pushed to from sdh-producers; the control APIs let in from sdh-ingress.
reference_policies() {
  local n
  n="$(ns "$1")"
  sed -e 's/"landing-${INTAKE}"/landing/' \
      -e 's/{ port: 9094 }, { port: 4318 }/{ port: 9092 }, { port: 8333 }, { port: 8200 }, { port: 4318 }/' \
      "$ROOT/deploy/reference/network-policies.yaml" \
    | PIPELINE="$1" PLATFORM_NAMESPACE=sdh-infra ENDPOINT_CIDR=192.0.2.0/24 SOURCE_CIDR=192.0.2.0/24 \
      PUSH_INGRESS_NAMESPACE=sdh-producers INGRESS_NAMESPACE=sdh-ingress \
      envsubst '$PIPELINE $PLATFORM_NAMESPACE $ENDPOINT_CIDR $SOURCE_CIDR $PUSH_INGRESS_NAMESPACE $INGRESS_NAMESPACE' \
    | kc apply -f - >/dev/null
  kc -n "$n" delete networkpolicy to-services producers-to-landing --ignore-not-found >/dev/null
}

# deploy_pipeline <pipeline>
deploy_pipeline() {
  local p="$1" n work wstl_sha kind set
  kind="$(pipeline_kind "$p")"
  set="$(pipeline_set "$p")"
  wstl_sha="$(wstl_digest "$set")"
  n="$(ns "$p")"
  work="$(mktemp -d)"
  # shellcheck disable=SC2064
  trap "rm -rf '$work'" RETURN
  say "Pipeline $p (namespace $n)"
  export PIPELINE="$p" K8S_NS="$n" ICEBERG_PREFIX="$(prefix "$p")" PRODUCER_SUBJECT KAFKA_BROKERS \
    SPLIT_FORMAT="ccda" SPLIT_OPTIONS="{}" CONVERT_OPTIONS="{}" LANDING_SOURCE INTAKE_BUCKET \
    SDH_DATABASE BRONZE_BUCKET SILVER_BUCKET AUDIT_BUCKET ACCESS_LOG_JURISDICTIONS RESTRICTIONS_SCHEMA
  # A CSV pipeline: CSV with a header row at split and convert, from a folder in the intake bucket. Else C-CDA,
  # pushed.
  if [[ "$kind" == csv ]]; then
    [[ -s "$STATE/wstl-csv-labels.columns" ]] || { echo "No csv.columns: run scripts/sandbox.sh images" >&2; exit 1; }
    SPLIT_FORMAT="csv"; CONVERT_OPTIONS='{"[csv.header]": "true"}'
    SPLIT_OPTIONS="$(python3 -I -c 'import json, sys
print(json.dumps({"[csv.header]": "true", "[csv.columns]": sys.argv[1]}))' "$(cat "$STATE/wstl-csv-labels.columns")")"
    LANDING_SOURCE="$(envsubst '$PIPELINE $INTAKE_BUCKET' < "$DEPLOY/pipeline/landing-source-bucket.yml")"
  else
    LANDING_SOURCE="$(envsubst '$PRODUCER_SUBJECT' < "$DEPLOY/pipeline/landing-source-push.yml")"
  fi
  SDH_DATABASE="$(pipeline_database "$p")"
  # The access log on the demo pipelines, Ontario's; none on the harness pipeline, which has no transform stage.
  ACCESS_LOG_JURISDICTIONS="ontario-phipa"
  [[ "$p" != "$HARNESS" ]] || ACCESS_LOG_JURISDICTIONS=""
  # The lockbox's register, which split's and convert's operator views ask (LB4): the transform stage's schema.
  RESTRICTIONS_SCHEMA="transform_$(prefix "$p")"
  [[ "$p" != "$HARNESS" ]] || RESTRICTIONS_SCHEMA=""
  BRONZE_BUCKET="$(pipeline_bucket "$p" bronze)"; SILVER_BUCKET="$(pipeline_bucket "$p" silver)"
  AUDIT_BUCKET="$(pipeline_bucket "$p" audit)"
  envsubst '$PIPELINE $K8S_NS' < "$DEPLOY/pipeline/namespace.yaml" | kc apply -f - >/dev/null
  [[ "$p" != "$HARNESS" ]] || reference_policies "$p"
  release_held "$p"

  # Each stage's inbox key pair, which the stage before it seals its messages to, and the FHIR stage's, which the
  # convert stage seals records to.
  ec_key "$STATE/keys/$p-inbox" "$(secret "inbox-passphrase-$p")"
  ec_key "$STATE/keys/$p-convert-inbox" "$(secret "convert-inbox-passphrase-$p")"
  ec_key "$STATE/keys/$p-fhir-recipient" "$(secret "fhir-recipient-passphrase-$p")"
  # Gold's readers' key pair (STAGES.md §17.10.10, point 4): the transform stage seals to its public half. No
  # reader is deployed; one added later is given the private half, which stays here.
  ec_key "$STATE/keys/$p-consumer" "$(secret "consumer-passphrase-$p")"
  # The custodian's consent feed's signing key (LOCKBOX.md §6.2): lockbox-check signs the feed's files with it;
  # the transform stage trusts its public half.
  ec_key "$STATE/keys/$p-consent-signer" "$(secret "consent-signer-passphrase-$p")"
  # The producer's key pair, whose public half the transform stage pins (sdh.results.recipient, results off) to
  # seal the producer's failure report to (STAGES.md §15.9, 4e); debug-access-check opens the report with the
  # private half, as the producer would. Unencrypted, as the harness's issuer key is: it stands for a key the
  # producer holds, never the pipeline.
  if [[ ! -s "$STATE/keys/$p-producer.pem" ]]; then
    (umask 077; openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$STATE/keys/$p-producer.pem")
    openssl pkey -in "$STATE/keys/$p-producer.pem" -pubout -out "$STATE/keys/$p-producer-public.pem"
  fi
  export INBOX_SHA256 CONVERT_INBOX_SHA256 RECIPIENT_SHA256 CONSUMER_SHA256 PRODUCER_SHA256
  PRODUCER_SHA256="$(fingerprint "$STATE/keys/$p-producer-public.pem")"
  INBOX_SHA256="$(fingerprint "$STATE/keys/$p-inbox-public.pem")"
  CONVERT_INBOX_SHA256="$(fingerprint "$STATE/keys/$p-convert-inbox-public.pem")"
  RECIPIENT_SHA256="$(fingerprint "$STATE/keys/$p-fhir-recipient-public.pem")"
  CONSUMER_SHA256="$(fingerprint "$STATE/keys/$p-consumer-public.pem")"
  local vars='$PIPELINE $ICEBERG_PREFIX $PRODUCER_SUBJECT $INBOX_SHA256 $CONVERT_INBOX_SHA256 $RECIPIENT_SHA256'
  vars+=' $CONSUMER_SHA256 $PRODUCER_SHA256 $KAFKA_BROKERS $SPLIT_FORMAT $SDH_DATABASE $BRONZE_BUCKET $SILVER_BUCKET'
  vars+=' $AUDIT_BUCKET $CONTROL_SCHEMA $ACCESS_LOG_JURISDICTIONS $SPLIT_OPTIONS $CONVERT_OPTIONS $LANDING_SOURCE'
  vars+=' $INTAKE_BUCKET $RESTRICTIONS_SCHEMA'
  # The shared control schema, as the control APIs are given it: each stage's duties count its point of every
  # period there (PIPELINE-ACCOUNTING.md §10.7).
  export CONTROL_SCHEMA
  CONTROL_SCHEMA="control_$(prefix "$p")"
  local stage
  for stage in landing splitter convert; do
    envsubst "$vars" < "$DEPLOY/pipeline/$stage-application.yml" > "$work/$stage-application.yml"
  done
  envsubst "$vars" < "$DEPLOY/fhir/transform-application.yml" > "$work/transform-application.yml"
  # The pipeline's security labels (DS4P-TAGGING.md §5.1), the same at split, convert and transform, as a second
  # YAML document of each one's settings. The harness pipeline has none.
  if [[ -s "$DEPLOY/pipeline/labels-$kind.yml" && "$p" != "$HARNESS" ]]; then
    for stage in splitter convert transform; do
      { echo "---"; envsubst '$PIPELINE' < "$DEPLOY/pipeline/labels-$kind.yml"; } >> "$work/$stage-application.yml"
    done
  fi
  # The harness pipeline (harness-up) has no transform stage, so no registry for the convert stage to mark items
  # in; and each stage carries out maintenance (re-keys, purges, retention) every 20 seconds, as the harness's
  # first level does, its landing node with its tables in a schema of its own, which harness-down drops; and
  # the split stage stores each record as it is split; and the split and convert stages' reconcilers send again,
  # within minutes, what a restored registry lacks (the defaults wait 10 minutes and look every 15), as the
  # harness's first level has them.
  local landing_extra=() splitter_extra=() convert_extra=()
  if [[ "$p" == "$HARNESS" ]]; then
    sed -i '/next-registry-schema:/d' "$work/convert-application.yml"
    landing_extra=(--from-literal=SDH_MAINTENANCE_INTERVAL=20s
      --from-literal=SDH_LEASE_JDBC_TABLE="landing_$(prefix "$p").sdh_lease")
    splitter_extra=(--from-literal=SDH_MAINTENANCE_INTERVAL=20s --from-literal=SDH_STORAGE_COMMIT_MAX_RECORDS=1
      --from-literal=SDH_LANDING_RECONCILE_GRACE=30s --from-literal=SDH_LANDING_RECONCILE_INTERVAL=1m)
    convert_extra=(--from-literal=SDH_MAINTENANCE_INTERVAL=20s --from-literal=SDH_RECONCILE_GRACE=30s
      --from-literal=SDH_RECONCILE_INTERVAL=1m --from-literal=SDH_RECONCILE_BACKLOGQUIET=0s)
    # Accounting on one-minute periods counted every 15 seconds, so that the landing node closes a period within
    # the accounting scenario; this pipeline has no transform stage (PIPELINE-ACCOUNTING.md §12).
    local accounting_extra=(--from-literal=SDH_ACCOUNTING_LENGTH=1m --from-literal=SDH_ACCOUNTING_INTERVAL=15s
      --from-literal=SDH_ACCOUNTING_DEADLINE=10m --from-literal=SDH_ACCOUNTING_GRACE=2m
      --from-literal=SDH_ACCOUNTING_STUCK=5m --from-literal=SDH_ACCOUNTING_STAGES_0_=landing
      --from-literal=SDH_ACCOUNTING_STAGES_1_=split --from-literal=SDH_ACCOUNTING_STAGES_2_=convert)
    landing_extra+=("${accounting_extra[@]}")
    splitter_extra+=("${accounting_extra[@]}")
    convert_extra+=("${accounting_extra[@]}")
  fi

  apply_secret "$n" landing-keys --from-file=tls.crt="$STATE/pki/landing-$p.crt" \
    --from-file=tls.key="$STATE/pki/landing-$p.key" --from-file=producers-ca.pem="$STATE/pki/ca.crt" \
    --from-file=splitter-inbox.pem="$STATE/keys/$p-inbox-public.pem" \
    --from-file=vault-token="$STATE/secrets/vault-token-landing-$p"
  apply_secret "$n" landing-env --from-literal=S3_SECRET_ACCESS_KEY="$(secret "s3-landing-$p")" \
    --from-literal=SDH_LEASE_JDBC_PASSWORD="$(secret "db-landing-$p")" "${landing_extra[@]}"
  kc -n "$n" create configmap landing-config --from-file=application.yml="$work/landing-application.yml" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  apply_secret "$n" splitter-keys --from-file=inbox.pem="$STATE/keys/$p-inbox.pem" \
    --from-file=inbox-public.pem="$STATE/keys/$p-inbox-public.pem" \
    --from-file=recipient.pem="$STATE/keys/$p-convert-inbox-public.pem" \
    --from-file=landing-signer.pem="$STATE/keys/$p-landing-signing-public.pem" \
    --from-file=vault-token="$STATE/secrets/vault-token-splitter-$p"
  apply_secret "$n" splitter-env --from-literal=S3_SECRET_ACCESS_KEY="$(secret "s3-splitter-$p")" \
    --from-literal=SDH_LEASE_JDBC_PASSWORD="$(secret "db-splitter-$p")" \
    --from-literal=SDH_CRYPTO_KEYS_INBOX_PASSPHRASE="$(secret "inbox-passphrase-$p")" "${splitter_extra[@]}"
  kc -n "$n" create configmap splitter-config --from-file=application.yml="$work/splitter-application.yml" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  apply_secret "$n" convert-keys --from-file=inbox.pem="$STATE/keys/$p-convert-inbox.pem" \
    --from-file=inbox-public.pem="$STATE/keys/$p-convert-inbox-public.pem" \
    --from-file=recipient.pem="$STATE/keys/$p-fhir-recipient-public.pem" \
    --from-file=split-signer.pem="$STATE/keys/$p-splitter-signing-public.pem" \
    --from-file=vault-token="$STATE/secrets/vault-token-convert-$p"
  apply_secret "$n" convert-env --from-literal=S3_SECRET_ACCESS_KEY="$(secret "s3-convert-$p")" \
    --from-literal=SDH_LEASE_JDBC_PASSWORD="$(secret "db-convert-$p")" \
    --from-literal=SDH_CRYPTO_KEYS_INBOX_PASSPHRASE="$(secret "convert-inbox-passphrase-$p")" \
    "${convert_extra[@]}"
  kc -n "$n" create configmap convert-config --from-file=application.yml="$work/convert-application.yml" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  [[ "$p" == "$HARNESS" ]] || transform_settings "$p" "$work/transform-application.yml" "$set"

  # Each stage from the Deployment in its README, renamed for the pipeline's namespace, by digest.
  mkdir -p "$work/landing" "$work/splitter" "$work/convert" "$work/transform"
  readme_yaml "$ROOT/landing-connector/src/dist/README.md" \
    | sed -e "s#<registry>/landing-connector:<version>#$landing_connector#" -e 's/landing-claims/landing/g' \
          -e "s/<pipeline>/$p/g" \
    > "$work/landing/landing.yaml"
  readme_yaml "$ROOT/file-connector/src/dist/README.md" \
    | sed -e "s#<registry>/split-stage:<version>#$split_stage#" -e "s/<pipeline>/$p/g" \
          -e 's/file-connector-\(env\|keys\|config\)/splitter-\1/g' \
          -e 's/name: file-connector }/name: splitter }/' -e 's/app: file-connector }/app: splitter }/g' \
    > "$work/splitter/splitter.yaml"
  readme_yaml "$ROOT/convert-stage/src/dist/README.md" \
    | sed -e "s#<registry>/convert-stage:<version>#$convert_stage#" -e "s/<pipeline>/$p/g" \
          -e 's/convert-stage-\(env\|keys\|config\)/convert-\1/g' \
          -e 's/name: convert-stage }/name: convert }/' -e 's/app: convert-stage }/app: convert }/g' \
    > "$work/convert/convert.yaml"
  readme_yaml "$TRANSFORMER/transform-stage/src/dist/README.md" \
    | sed -e "s#<registry>/transform-stage:<version>#$transform_stage#" -e "s/<pipeline>/$p/g" \
          -e "s/transform-stage-\(env\|keys\|config\|wstl\)/transform-$p-\1/g" \
          -e "s/<set id>/${wstl_sha:0:12}/g" -e "s/<set digest>/$wstl_sha/g" \
          -e "s/name: transform-stage }/name: transform-$p }/" -e "s/app: transform-stage }/app: transform-$p }/g" \
    | signed_set > "$work/transform/transform.yaml"
  grep -q "name: SDH_TRANSFORM_WSTLSIGNERS" "$work/transform/transform.yaml" \
    || { echo "The transform stage README's Deployment has no signed-set lines to turn on" >&2; exit 1; }
  cp "$DEPLOY/pipeline/landing-patch.yaml" "$DEPLOY/pipeline/landing-service.yaml" "$work/landing/"
  # A bucket intake listens on no port (the landing README, "Ports"): no push port, and no probe on it; the process
  # is the health signal.
  if [[ "$kind" == csv ]]; then
    sed -i -e '/containerPort: 8443/d' -e '/The Service sends pushes to the active node only/d' \
      -e '/readinessProbe: { tcpSocket: { port: 8443 }/d' "$work/landing/landing-patch.yaml"
  fi
  cp "$DEPLOY/pipeline/splitter-patch.yaml" "$work/splitter/"
  cp "$DEPLOY/pipeline/convert-patch.yaml" "$work/convert/"
  envsubst '$PIPELINE' < "$DEPLOY/fhir/transform-patch.yaml" > "$work/transform/transform-patch.yaml"
  # Each with a digest of its settings on its pods, so a deploy that changes only the settings restarts them:
  # a pod reads its settings once, at startup.
  CONFIG_SHA="$(settings_digest "$work/landing-application.yml")" \
    stage_kustomization landing "landing.yaml, landing-service.yaml" landing-patch.yaml \
    > "$work/landing/kustomization.yaml"
  # The harness's stages aren't scaled: one pod each, so a scenario knows which pod it stops.
  local scaling=scaled
  [[ "$p" != "$HARNESS" ]] || scaling=one
  CONFIG_SHA="$(settings_digest "$work/splitter-application.yml")" \
    stage_kustomization splitter "splitter.yaml" splitter-patch.yaml "$scaling" \
    > "$work/splitter/kustomization.yaml"
  CONFIG_SHA="$(settings_digest "$work/convert-application.yml")" \
    stage_kustomization convert "convert.yaml" convert-patch.yaml "$scaling" > "$work/convert/kustomization.yaml"
  CONFIG_SHA="$(settings_digest "$work/transform-application.yml" "$set" \
               "$STATE/keys/wstl-signing-public.pem")" \
    K8S_NS=sdh-fhir stage_kustomization "transform-$p" "transform.yaml" transform-patch.yaml scaled \
    > "$work/transform/kustomization.yaml"

  # The landing node first: it makes the landing tables, which the split stage may only read. The split stage
  # before the convert stage: it makes split_records; the convert stage before the transform stage: it makes
  # records.
  kc apply -k "$work/landing" >/dev/null
  if ! wait_for 300 landing_active "$n"; then
    kc -n "$n" get pods -o wide; kc -n "$n" logs deploy/landing --tail=40; exit 1
  fi
  kc apply -k "$work/splitter" >/dev/null
  if ! kc -n "$n" rollout status deploy/splitter --timeout=300s >/dev/null \
      || ! wait_for 300 logged "$n" deploy/splitter "Started FileConnectorApplication"; then
    kc -n "$n" get pods -o wide; kc -n "$n" logs deploy/splitter --tail=60; exit 1
  fi
  kc apply -k "$work/convert" >/dev/null
  if ! kc -n "$n" rollout status deploy/convert --timeout=300s >/dev/null \
      || ! wait_for 300 logged "$n" deploy/convert "Started ConvertStageApplication"; then
    kc -n "$n" get pods -o wide; kc -n "$n" logs deploy/convert --tail=60; exit 1
  fi
  if [[ "$p" == "$HARNESS" ]]; then
    deploy_controls "$p" "$work"
    say "  landing node, split and convert stages (one pod each), and their control APIs, running"
    return
  fi
  kc apply -k "$work/transform" >/dev/null
  if ! kc -n sdh-fhir rollout status "deploy/transform-$p" --timeout=300s >/dev/null \
      || ! wait_for 300 logged sdh-fhir "deploy/transform-$p" "Started TransformStageApplication"; then
    kc -n sdh-fhir get pods -o wide; kc -n sdh-fhir logs "deploy/transform-$p" --tail=60; exit 1
  fi
  # The set's ConfigMap from before sets had their own (edited in place): nothing refers to it now.
  kc -n sdh-fhir delete configmap "transform-$p-wstl" --ignore-not-found >/dev/null
  envsubst '$PIPELINE $K8S_NS $KAFKA_BROKERS' < "$DEPLOY/pipeline/scaling.yaml" | kc apply -f - >/dev/null
  envsubst '$PIPELINE $KAFKA_BROKERS' < "$DEPLOY/fhir/scaling.yaml" | kc apply -f - >/dev/null
  local scaled
  for scaled in "$n splitter" "$n convert" "sdh-fhir transform-$p"; do
    if ! kc -n "${scaled% *}" wait --for=condition=Ready "scaledobject/${scaled#* }" --timeout=120s >/dev/null; then
      kc -n "${scaled% *}" describe "scaledobject/${scaled#* }" | tail -20; exit 1
    fi
  done
  say "  landing (one pod), split and convert stages (one pod each) and transform stage running; KEDA scales the" \
    "transform stage to 2 pods"
}

# apply_secret <namespace> <name> <kubectl create secret args>...
apply_secret() {
  local n="$1" name="$2"; shift 2
  kc -n "$n" create secret generic "$name" "$@" --dry-run=client -o yaml | kc apply -f - >/dev/null
}

# transform_settings <pipeline> <application.yml> [<set.tar.gz>]: the transform stage's secrets and ConfigMaps in
# sdh-fhir, as its README names them, transform-<pipeline>-*, with the WSTL set (by default the US Core set). They
# replace the handover the namespace was given before the stage was built (fhir-<pipeline>), which nothing reads.
transform_settings() {
  local p="$1" t="transform-$1" set="${3:-$STATE/wstl-us-core.tar.gz}"
  apply_secret sdh-fhir "$t-keys" --from-file=inbox.pem="$STATE/keys/$p-fhir-recipient.pem" \
    --from-file=inbox-public.pem="$STATE/keys/$p-fhir-recipient-public.pem" \
    --from-file=recipient.pem="$STATE/keys/$p-consumer-public.pem" \
    --from-file=producer.pem="$STATE/keys/$p-producer-public.pem" \
    --from-file=convert-signer.pem="$STATE/keys/$p-convert-signing-public.pem" \
    --from-file=consent-signers.pem="$STATE/keys/$p-consent-signer-public.pem" \
    --from-file=vault-token="$STATE/secrets/vault-token-fhir-$p"
  apply_secret sdh-fhir "$t-env" --from-literal=S3_SECRET_ACCESS_KEY="$(secret "s3-fhir-$p")" \
    --from-literal=SDH_LEASE_JDBC_PASSWORD="$(secret "db-fhir-$p")" \
    --from-literal=SDH_CRYPTO_KEYS_INBOX_PASSPHRASE="$(secret "fhir-recipient-passphrase-$p")"
  kc -n sdh-fhir create configmap "$t-config" --from-file=application.yml="$2" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  # The set as binary data (a ConfigMap holds no folders, so the .tar.gz as mapping packs it), immutable and
  # named for the set: the Deployment refers to it and pins its digest (wstl_digest).
  # With its signature, set.sig. One made already with a signature is left as it is (immutable, and the set the
  # same, named by its digest); one made before the sandbox signed its sets is made again.
  local sha held
  sha="$(wstl_digest "$set")"
  wstl_signed "$set"
  held="$(kc -n sdh-fhir get configmap "$t-wstl-${sha:0:12}" -o jsonpath='{.binaryData.set\.sig}' 2>/dev/null \
    || echo none)"
  if [[ -z "$held" ]]; then
    kc -n sdh-fhir delete configmap "$t-wstl-${sha:0:12}" >/dev/null
  fi
  if [[ "$held" == none || -z "$held" ]]; then
    kc -n sdh-fhir create configmap "$t-wstl-${sha:0:12}" --from-file=set.tar.gz="$set" \
      --from-file=set.sig="$set.sig" \
      --dry-run=client -o yaml | sed '1a immutable: true' | kc apply -f - >/dev/null
  fi
  kc -n sdh-fhir create configmap "$t-wstl-signers" --from-file=signers.pem="$STATE/keys/wstl-signing-public.pem" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  kc -n sdh-fhir delete secret,configmap "fhir-$p" --ignore-not-found >/dev/null
}

# readme_yaml <readme>: its YAML block, the Deployment customers are given.
readme_yaml() {
  awk '/^```yaml$/ {on=1; next} /^```$/ {on=0} on' "$1"
}

# settings_digest <file>...: a short digest of a stage's settings files, for its pods' annotation.
settings_digest() {
  cat "$@" | sha256sum | cut -c1-16
}

# stage_kustomization <stage> <resources> <patch> [scaled|one]: with "scaled", the Deployment's replicas are left
# to KEDA, so a deploy doesn't reset what it has scaled to; with "one", it has one pod. With $CONFIG_SHA, it is
# put on the pods (and the Deployment) as sdh.sandbox/settings, so a change to it restarts them.
stage_kustomization() {
  local patches="{ path: $3 }" annotations=""
  [[ -z "${CONFIG_SHA:-}" ]] || annotations="commonAnnotations: { sdh.sandbox/settings: \"$CONFIG_SHA\" }"
  if [[ "${4:-}" == "scaled" ]]; then
    local remove='[{"op": "remove", "path": "/spec/replicas"}]'
    patches+=", { target: { kind: Deployment, name: $1 }, patch: '$remove' }"
  elif [[ "${4:-}" == "one" ]]; then
    local one='[{"op": "add", "path": "/spec/replicas", "value": 1}]'
    patches+=", { target: { kind: Deployment, name: $1 }, patch: '$one' }"
  fi
  cat <<EOF
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: $K8S_NS
resources: [$2]
patches: [$patches]
$annotations
EOF
}

# wait_for <seconds> <command>...: until the command succeeds.
# unforward <port>...: stops the port-forwards on those local ports. Kill on the PID of `kc ... port-forward &`
# stops minikube's wrapper only; its kubectl child goes on forwarding, answering a probe of the port while refusing
# every call once its pod is gone.
unforward() { local each; for each; do pkill -f "port-forward .* $each:" 2>/dev/null || true; done; }
# killtree <pid>: a backgrounded `kc ... port-forward`, its kubectl child first.
killtree() { pkill -P "$1" 2>/dev/null; kill "$1" 2>/dev/null; }

wait_for() {
  local deadline=$((SECONDS + $1)); shift
  until "$@" >/dev/null 2>&1; do
    ((SECONDS < deadline)) || return 1
    sleep 3
  done
}

# logged <namespace> <pod or deploy/x> <pattern>
logged() {
  local logs
  logs="$(kc -n "$1" logs "$2" 2>/dev/null)"
  grep -qE "$3" <<<"$logs"
}

# landing_active <namespace>: the one landing pod holds the lease (is ready).
landing_active() {
  local ready
  ready="$(kc -n "$1" get pods -l app=landing \
    -o jsonpath='{range .items[*]}{.status.containerStatuses[0].ready}{"\n"}{end}')"
  [[ "$ready" == "true" ]]
}

# --- The control harness's pipeline ----------------------------------------------------------------------------

# readme_control_yaml <readme>: its control API block, the control Deployment, Service and policy customers are
# given (each stage README's "Control API").
readme_control_yaml() {
  awk '/^```yaml control$/ {on=1; next} /^```$/ {on=0} on' "$1"
}

# deploy_controls <pipeline> <work dir>: each stage's control API, from its README, by digest, with one replica,
# the harness's issuer and its key set, and the control settings.
deploy_controls() {
  local p="$1" work="$2" n stage
  n="$(ns "$p")"
  export K8S_NS="$n"
  envsubst '$K8S_NS' < "$DEPLOY/harness/issuer.yaml" | kc apply -f - >/dev/null
  kc -n "$n" create configmap jwks --from-file=jwks.json="$STATE/keys/$p-issuer-jwks.json" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  CONTROL_SCHEMA="control_$(prefix "$p")" envsubst '$K8S_NS $CONTROL_SCHEMA' \
    < "$DEPLOY/harness/control-application.yml" > "$work/control-application.yml"
  for stage in landing split convert; do
    kc -n "$n" create configmap "sdh-control-$stage" --from-file=application.yml="$work/control-application.yml" \
      --dry-run=client -o yaml | kc apply -f - >/dev/null
    kc -n "$n" create secret tls "sdh-control-$stage-tls" --cert="$STATE/pki/control-$p.crt" \
      --key="$STATE/pki/control-$p.key" --dry-run=client -o yaml | kc apply -f - >/dev/null
  done
  # One replica each, not the README's two, and 768 MiB, not the README's 1,536 (room for a restore repair of a
  # production table; the harness's are small): docs/SANDBOX.md "Memory". No ingress here: the harness reaches
  # them through port-forwards, which no network policy applies to.
  local common=(-e 's/replicas: 2 /replicas: 1 /' -e 's/memory: 1536Mi/memory: 768Mi/g'
    -e 's/<ingress-namespace>/sdh-ingress/' -e "s/<pipeline>/$p/g")
  {
    readme_control_yaml "$ROOT/landing-connector/src/dist/README.md" \
      | sed "${common[@]}" -e "s#<registry>/landing-connector:<version>#$landing_connector#" \
            -e 's/landing-claims-\(env\|keys\|config\)/landing-\1/g'
    echo "---"
    readme_control_yaml "$ROOT/file-connector/src/dist/README.md" \
      | sed "${common[@]}" -e "s#<registry>/split-stage:<version>#$split_stage#" \
            -e 's/file-connector-\(env\|keys\|config\)/splitter-\1/g'
    echo "---"
    readme_control_yaml "$ROOT/convert-stage/src/dist/README.md" \
      | sed "${common[@]}" -e "s#<registry>/convert-stage:<version>#$convert_stage#" \
            -e 's/convert-stage-\(env\|keys\|config\)/convert-\1/g'
  } > "$work/controls.yaml"
  kc -n "$n" apply -f "$work/controls.yaml" >/dev/null
  kc -n "$n" rollout status deploy/jwks --timeout=120s >/dev/null || { kc -n "$n" get pods -o wide; exit 1; }
  for stage in landing split convert; do
    if ! kc -n "$n" rollout status "deploy/sdh-control-$stage" --timeout=300s >/dev/null; then
      kc -n "$n" get pods -o wide; kc -n "$n" logs "deploy/sdh-control-$stage" --tail=60; exit 1
    fi
  done
}

# modes_forwards_stop: ends control-modes-check's port-forwards, an earlier run's too.
modes_forwards_stop() {
  pkill -f "kubectl.* port-forward svc/sdh-control-split-mtls 18451:8443" 2>/dev/null || true
  pkill -f "kubectl.* port-forward svc/sdh-control-split 18452:8443" 2>/dev/null || true
}

# control_modes_check: the harness pipeline's split stage given a second control Deployment, sdh-control-split-mtls,
# from the same README, image, Secret and keys, in mtls mode (deploy/sandbox/harness/control-mtls-application.yml),
# with a CA for its clients alone and a revocation list, made afresh each run (scripts/control-modes-check.py); then
# both tried side by side through port-forwards. One more 768 MiB pod: room for it beside the harness's three
# (docs/SANDBOX.md "Memory").
control_modes_check() {
  local p="$HARNESS" n work clients mtls="sdh-control-split-mtls" status=0
  n="$(ns "$p")"
  kc get ns "$n" >/dev/null 2>&1 || { echo "No harness pipeline: run scripts/sandbox.sh harness-up" >&2; exit 1; }
  need_images
  work="$(mktemp -d)"
  # shellcheck disable=SC2064
  trap "rm -rf '$work'" RETURN
  clients="$STATE/pki/control-clients"
  say "A second control API for the split stage, taking client certificates ($mtls)"
  python3 -I "$ROOT/scripts/control-modes-check.py" pki --dir "$clients" >/dev/null
  kc -n "$n" create secret generic "$mtls-clients" --from-file=ca.crt="$clients/ca.crt" \
    --from-file=ca.crl="$clients/ca.crl" --dry-run=client -o yaml | kc apply -f - >/dev/null
  kc -n "$n" create secret tls "$mtls-tls" --cert="$STATE/pki/control-$p.crt" --key="$STATE/pki/control-$p.key" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  CONTROL_SCHEMA="control_$(prefix "$p")" envsubst '$CONTROL_SCHEMA' \
    < "$DEPLOY/harness/control-mtls-application.yml" > "$work/mtls-application.yml"
  kc -n "$n" create configmap "$mtls" --from-file=application.yml="$work/mtls-application.yml" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  # The clients' CA and revocation list, mounted beside the pod's own TLS files.
  local mount="            - { name: clients, mountPath: /run/control-clients, readOnly: true }"
  local volume="        - { name: clients, secret: { secretName: $mtls-clients, defaultMode: 0440 } }"
  readme_control_yaml "$ROOT/file-connector/src/dist/README.md" \
    | sed -e 's/replicas: 2 /replicas: 1 /' -e 's/<ingress-namespace>/sdh-ingress/' -e "s/<pipeline>/$p/g" \
          -e "s#<registry>/split-stage:<version>#$split_stage#" \
          -e 's/file-connector-\(env\|keys\|config\)/splitter-\1/g' \
          -e "s/sdh-control-split/$mtls/g" \
          -e "/name: tls, mountPath: \/run\/control,/a\\$mount" \
          -e "/secretName: $mtls-tls,/a\\$volume" \
          -e 's/resources: { limits: { memory: [0-9]*[MG]i } }/resources: { limits: { memory: 768Mi } }/' \
    > "$work/mtls.yaml"
  # 768 MiB, as gateway-up's second control API: the README's 1,536 (room for a restore repair, which this check
  # never runs) doesn't fit beside the harness pipeline's pods on the split side's worker (docs/SANDBOX.md "Memory").
  grep -q "name: clients, secret" "$work/mtls.yaml" || { echo "The clients' CA wasn't mounted" >&2; exit 1; }
  grep -q "limits: { memory: 768Mi }" "$work/mtls.yaml" \
    || { echo "The split stage README's control Deployment isn't as control-modes-check expects" >&2; exit 1; }
  # A new CA each run: a Deployment from an earlier run is deleted, not restarted, since the sandbox has no room for
  # a second of its pods beside the first while it rolls.
  kc -n "$n" delete "deploy/$mtls" --ignore-not-found --wait=true --timeout=120s >/dev/null
  kc -n "$n" wait --for=delete pod -l "app=$mtls" --timeout=120s >/dev/null 2>&1 || true
  kc -n "$n" apply -f "$work/mtls.yaml" >/dev/null
  if ! kc -n "$n" rollout status "deploy/$mtls" --timeout=300s >/dev/null; then
    # Why it isn't running: a pod left Pending has no logs, only the scheduler's events.
    kc -n "$n" get pods -o wide; kc -n "$n" describe pod -l "app=$mtls" | sed -n '/^Events:/,$p'
    kc -n "$n" logs "deploy/$mtls" --tail=60; kc describe nodes | grep -A8 "^Allocated resources:"; exit 1
  fi
  # A forward is a kubectl under minikube's wrapper, which killing the wrapper leaves running, on its port: ended by
  # its command line, before and after.
  modes_forwards_stop
  kc -n "$n" port-forward "svc/$mtls" 18451:8443 >/dev/null 2>&1 &
  kc -n "$n" port-forward svc/sdh-control-split 18452:8443 >/dev/null 2>&1 &
  local port tries
  for port in 18451 18452; do
    tries=0
    until (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; do
      (( ++tries < 60 )) || { echo "The forward on port $port didn't open" >&2; modes_forwards_stop; return 1; }
      sleep 0.5
    done
  done
  python3 -I "$ROOT/scripts/control-modes-check.py" check --mtls https://localhost:18451 \
    --jwt https://localhost:18452 --server-ca "$STATE/pki/ca.crt" --clients "$clients" \
    --other-cert "$STATE/pki/producer.crt" --other-key "$STATE/pki/producer.key" \
    --key "$STATE/keys/$p-issuer.pem" --kid "$p-issuer" || status=$?
  modes_forwards_stop
  # Neither pod logs a token or a certificate's key.
  if kc -n "$n" logs "deploy/$mtls" --tail=-1 2>/dev/null \
      | grep -qE 'Bearer|eyJ[A-Za-z0-9_-]{10,}\.|PRIVATE KEY'; then
    echo "  FAIL the mtls pod's log holds a token or a key"; status=1
  else
    echo "  ok   the mtls pod's log holds no token or key"
  fi
  return "$status"
}

# revocation_check: the AWS session's revocation check, deploy/aws/k8s/harness/revocation.sh, tried on the sandbox's
# harness pipeline (harness-up): a list server and OCSP responder in the cluster, asked by the landing node. The two
# alerts' expressions are asked of the sandbox's Prometheus, which holds no rules; that SdhCrlFetchFailing must hold
# for 15 minutes is promtool's to test (session-alerts-check runs the rules themselves).
revocation_check() {
  local status=0
  kc get ns "$(ns "$HARNESS")" >/dev/null 2>&1 \
    || { echo "No harness pipeline: run scripts/sandbox.sh harness-up" >&2; exit 1; }
  export SDH_POC_STATE="$STATE"
  # shellcheck source=deploy/aws/k8s/harness/revocation.sh
  source "$ROOT/deploy/aws/k8s/harness/revocation.sh"
  REV_DIR="$STATE/pki/revocation" REV_CLIENT="/O=SDH Sandbox/CN=producer-1" REV_SERVER_CA="$STATE/pki/ca.crt"
  REV_PRODUCERS_CA="$STATE/pki/ca.crt" REV_BUSYBOX=docker.io/library/busybox:1.37.0
  rev_kc() { kc -n "$REV_NS" "$@"; }
  rv_fires() {  # <alert>: its rule's expression gives a series for the harness pipeline
    local expression
    expression="$(python3 -I - "$ROOT" "$1" <<'PY'
import importlib.util, pathlib, sys
root = pathlib.Path(sys.argv[1])
spec = importlib.util.spec_from_file_location("rules", root / "scripts/alert-rules-check.py")
rules = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rules)
print(dict(rules.rule_expressions((root / "deploy/reference/prometheus-rules.yaml").read_text()))[sys.argv[2]])
PY
)"
    infra exec statefulset/lgtm -- curl -sSg --data-urlencode "query=$expression" http://127.0.0.1:9090/api/v1/query \
      | grep -q '"service_namespace":"harness"'
  }
  rev_alert() { wait_for "$(($2 * 60))" rv_fires "$1"; }
  rev_cmd_check alerts || status=1
  return "$status"
}

# row_security_check: the AWS session's row security check, deploy/aws/k8s/harness/row-security.sh, on a database made
# for it from deploy/reference/postgres.sql, as the PoC's harness database and customers' are: the sandbox's own,
# the harness pipeline's included, share one catalog role, which row security doesn't hold. The stages' rows are put
# in as they would make them. Then row security is broken two ways, and the check must say so each time. The
# database and its roles, all named rowcheck, are removed at the end.
row_security_check() {
  local status=0 role
  # shellcheck source=deploy/aws/k8s/harness/row-security.sh
  source "$ROOT/deploy/aws/k8s/harness/row-security.sh"
  RS_PIPELINE=rowcheck RS_TLS="sslmode=disable"   # the sandbox's Postgres has no certificate
  rs_password() { secret "db-$1-rowcheck"; }
  rs_exec() { infra exec -i postgres-0 -- "$@"; }
  rs_sql() { rs_exec env PGOPTIONS="-c client_min_messages=warning" \
    psql -X -q -v ON_ERROR_STOP=1 -v pipeline=rowcheck -U postgres -d "$1" >/dev/null; }
  rs_drop() {
    rs_sql postgres <<'SQL'
SET client_min_messages TO warning;
DROP DATABASE IF EXISTS sdh_rowcheck WITH (FORCE);
DROP ROLE IF EXISTS landing_rowcheck, splitter_rowcheck, convert_rowcheck, fhir_rowcheck, catalog_rowcheck,
  access_log_rowcheck, restrictions_reader_rowcheck;
SQL
  }
  rs_broken() {  # <what> <sql>: the check must fail with it
    local out
    rs_sql sdh_rowcheck <<<"$2"
    if out="$(rs_cmd_check)"; then echo "  FAIL not noticed: $1"; status=1; return; fi
    if grep -qE "ERROR|FATAL|no answer" <<<"$out"; then echo "$out"; status=1; return; fi
    echo "  ok   noticed: $1"
  }
  say "A database from deploy/reference/postgres.sql, for the check"
  rs_drop
  awk -v layout="$ROOT/deploy/reference/postgres-layout.sql" \
      '$0 == "\\ir postgres-layout.sql" { while ((getline line < layout) > 0) print line; next } { print }' \
      "$ROOT/deploy/reference/postgres.sql" | rs_sql postgres
  for role in landing splitter convert fhir; do
    echo "ALTER ROLE ${role}_rowcheck PASSWORD '$(rs_password "$role")';"
  done | rs_sql postgres
  rs_sql sdh_rowcheck <<'SQL'
INSERT INTO public.iceberg_tables (catalog_name, table_namespace, table_name, metadata_location, iceberg_type) VALUES
  ('sdh', 'rowcheck_landing', 'landed_items', 'seed', 'TABLE'),
  ('sdh', 'rowcheck_landing', 'landing_ledger', 'seed', 'TABLE'),
  ('sdh', 'rowcheck', 'split_records', 'seed', 'TABLE'), ('sdh', 'rowcheck', 'records', 'seed', 'TABLE');
CREATE TABLE convert_rowcheck.stage_item (id int);
ALTER TABLE convert_rowcheck.stage_item OWNER TO convert_rowcheck;
SQL
  say "Row security as shipped"
  rs_cmd_check || status=1
  if [[ "$(rs_exec psql -X -At -U postgres -d sdh_rowcheck \
      -c "SELECT count(*) FROM iceberg_tables WHERE metadata_location = 'seed'")" == 4 ]]; then
    echo "  ok   the catalog's rows are as they were"
  else
    echo "  FAIL the check left the catalog changed"; status=1
  fi
  say "Row security broken"
  rs_broken "split allowed convert's table" "ALTER POLICY sdh_split ON public.iceberg_tables
    USING (table_namespace = 'rowcheck') WITH CHECK (table_namespace = 'rowcheck');"
  rs_broken "row security off" "ALTER TABLE public.iceberg_tables DISABLE ROW LEVEL SECURITY;"
  rs_drop
  return "$status"
}

# harness_issuer: the harness's token-signing key (EC P-256, PKCS#8, kept in the state directory, made once) and
# its key set, which the control APIs are given. The harness reads the key from the state directory.
harness_issuer() {
  local key="$STATE/keys/$HARNESS-issuer.pem" jwks="$STATE/keys/$HARNESS-issuer-jwks.json"
  if [[ ! -s "$key" ]]; then
    (umask 077; openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 2>/dev/null \
      | openssl pkcs8 -topk8 -nocrypt -out "$key")
  fi
  openssl pkey -in "$key" -pubout -outform DER | python3 -c '
import base64, json, sys
point = sys.stdin.buffer.read()[-65:]
assert point[0] == 4
b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=").decode()
print(json.dumps({"keys": [{"kty": "EC", "crv": "P-256", "use": "sig", "alg": "ES256", "kid": sys.argv[1],
                            "x": b64(point[1:33]), "y": b64(point[33:])}]}))' "$HARNESS-issuer" > "$jwks"
}

# --- The control gateway -------------------------------------------------------------------------------------
# One pipeline's transform stage's control API behind Envoy Gateway (docs/SANDBOX.md, "The control gateway";
# CONTROL-API-DEPLOYMENT.md §2.2), while the pipeline's transform workers are held at none, whose memory it takes.

# gateway_manifest: Envoy Gateway's install.yaml (the Gateway API's CRDs, and its controller), downloaded once and
# checked against the digest taken when it was pinned; its path.
gateway_manifest() {
  local cache="$SDH_SANDBOX/sdh-demo/downloads/envoy-gateway-v$EG_VERSION"
  mkdir -p "$cache"
  if [[ ! -s "$cache/install.yaml" ]]; then
    say "Downloading Envoy Gateway $EG_VERSION" >&2
    curl -sSfL --max-time 120 -o "$cache/install.yaml.part" \
      "https://github.com/envoyproxy/gateway/releases/download/v$EG_VERSION/install.yaml"
    mv "$cache/install.yaml.part" "$cache/install.yaml"
  fi
  if [[ "$(sha256sum "$cache/install.yaml" | cut -d' ' -f1)" != "$EG_SHA256" ]]; then
    rm -f "$cache/install.yaml"
    echo "Envoy Gateway $EG_VERSION's manifest doesn't match its pinned checksum" >&2
    exit 1
  fi
  echo "$cache/install.yaml"
}

# transform_held <pipeline>: none of its transform workers left.
transform_held() { [[ -z "$(kc -n sdh-fhir get pods -l "app=transform-$1" -o name)" ]]; }

gateway_up() {
  local p="$GATEWAY_PIPELINE" manifest work wstl_sha control="sdh-control-transform-$GATEWAY_PIPELINE"
  local mtls="sdh-control-transform-$GATEWAY_PIPELINE-mtls" clients="$STATE/pki/control-clients"
  start_cluster
  start_services
  need_images
  kc -n sdh-fhir get "deploy/transform-$p" >/dev/null 2>&1 \
    || { echo "Pipeline $p has no transform stage: run scripts/sandbox.sh deploy first" >&2; exit 1; }
  say "Holding pipeline $p's transform stage at none while the gateway runs"
  kc -n sdh-fhir annotate "scaledobject/transform-$p" autoscaling.keda.sh/paused-replicas=0 --overwrite >/dev/null
  wait_for 300 transform_held "$p" || { echo "Pipeline $p's transform pods didn't stop" >&2; exit 1; }

  manifest="$(gateway_manifest)"
  say "Envoy Gateway $EG_VERSION (namespace envoy-gateway-system)"
  kc apply --server-side --force-conflicts -f "$manifest" >/dev/null
  # Held to its memory, as every sandbox pod is: it asks for 256 MiB and may grow to 1 GiB.
  kc -n envoy-gateway-system set resources deploy/envoy-gateway --requests=cpu=100m,memory=384Mi \
    --limits=memory=384Mi >/dev/null
  kc -n envoy-gateway-system rollout status deploy/envoy-gateway --timeout=300s >/dev/null \
    || { kc -n envoy-gateway-system get pods -o wide; exit 1; }

  # The gateway's certificate, for the name callers use (here, through a port-forward), and the control pod's,
  # for its Service's name, which the gateway verifies.
  issue "$STATE/pki/control-gateway" "/O=SDH Sandbox/CN=localhost" "extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost,IP:127.0.0.1"
  issue "$STATE/pki/$control" "/O=SDH Sandbox/CN=$control.sdh-fhir.svc" "extendedKeyUsage=serverAuth
subjectAltName=DNS:$control.sdh-fhir.svc"
  issue "$STATE/pki/$mtls" "/O=SDH Sandbox/CN=$mtls.sdh-fhir.svc" "extendedKeyUsage=serverAuth
subjectAltName=DNS:$mtls.sdh-fhir.svc"
  kc -n envoy-gateway-system create secret tls sdh-control-gateway-tls --cert="$STATE/pki/control-gateway.crt" \
    --key="$STATE/pki/control-gateway.key" --dry-run=client -o yaml | kc apply -f - >/dev/null
  kc apply -f "$DEPLOY/gateway/gateway.yaml" >/dev/null

  work="$(mktemp -d)"
  # The control harness's test issuer, whose tokens the control API takes (gateway-check signs them).
  harness_issuer
  K8S_NS=sdh-fhir envsubst '$K8S_NS' < "$DEPLOY/harness/issuer.yaml" | kc apply -f - >/dev/null
  kc -n sdh-fhir create configmap jwks --from-file=jwks.json="$STATE/keys/$HARNESS-issuer-jwks.json" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  K8S_NS=sdh-fhir CONTROL_SCHEMA="control_$(prefix "$p")" envsubst '$K8S_NS $CONTROL_SCHEMA' \
    < "$DEPLOY/harness/control-application.yml" > "$work/application.yml"
  # Behind the gateway, its Location and resultAt carry the route's prefix.
  printf '    public-base-path: /pipelines/%s/stages/transform\n' "$p" >> "$work/application.yml"
  kc -n sdh-fhir create configmap "$control" --from-file=application.yml="$work/application.yml" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  kc -n sdh-fhir create secret tls "$control-tls" --cert="$STATE/pki/$control.crt" \
    --key="$STATE/pki/$control.key" --dry-run=client -o yaml | kc apply -f - >/dev/null
  kc -n sdh-fhir create configmap sdh-control-ca --from-file=ca.crt="$STATE/pki/ca.crt" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null

  # The README's Deployment, Service and network policy, as the workers' are made from it, for the pipeline: one
  # replica, requests for the namespace's quota, and the gateway's namespace let in. The README's 1,536 MiB, room
  # for a replay (DEBUG-ACCESS.md §13.10); the mtls one below 768, as the harness's control APIs: so each fits in a
  # transform pod's room on its own worker, the gateway's pods beside the mtls one (docs/SANDBOX.md "Memory").
  wstl_sha="$(wstl_digest "$(pipeline_set "$p")")"
  # The control API mounts the workers' set, by the name the set's digest gives it (deploy makes it).
  kc -n sdh-fhir get configmap "transform-$p-wstl-${wstl_sha:0:12}" >/dev/null 2>&1 \
    || { echo "Pipeline $p's transform stage doesn't have the WSTL set last built: run scripts/sandbox.sh deploy" \
           >&2; exit 1; }
  readme_control_yaml "$TRANSFORMER/transform-stage/src/dist/README.md" \
    | sed -e 's/replicas: 2 /replicas: 1 /' -e 's/<ingress-namespace>/envoy-gateway-system/' \
          -e "s#<registry>/transform-stage:<version>#$transform_stage#" \
          -e "s/transform-stage-\(env\|keys\|config\|wstl\)/transform-$p-\1/g" \
          -e "s/<set id>/${wstl_sha:0:12}/g" -e "s/<set digest>/$wstl_sha/g" \
          -e "s/sdh-control-transform/$control/g" \
          -e 's/resources: { limits: { memory: [0-9]*[MG]i } }/resources: { requests: { cpu: 100m, memory: 1536Mi }, limits: { memory: 1536Mi } }/' \
    | signed_set > "$work/control.yaml"
  grep -q "name: SDH_TRANSFORM_WSTLSIGNERS" "$work/control.yaml" \
    || { echo "The transform stage README's control Deployment has no signed-set lines to turn on" >&2; exit 1; }
  grep -qE 'requests: \{ cpu: 100m, memory: 1536Mi \}' "$work/control.yaml" \
    || { echo "The transform stage README's control Deployment isn't as gateway-up expects" >&2; exit 1; }
  kc -n sdh-fhir apply -f "$work/control.yaml" >/dev/null
  PIPELINE="$p" envsubst '$PIPELINE' < "$DEPLOY/gateway/control-transform.yaml" | kc apply -f - >/dev/null

  # A second control API for the stage, for automation, in mtls mode, as control-modes-check makes for the harness's
  # split stage: the same README, image, Secret and keys, a CA for its clients alone and a revocation list (made
  # afresh), and the gateway passing TLS through to it by its name (CONTROL-API-DEPLOYMENT.md §2.3).
  python3 -I "$ROOT/scripts/control-modes-check.py" pki --dir "$clients" >/dev/null
  kc -n sdh-fhir create secret generic "$mtls-clients" --from-file=ca.crt="$clients/ca.crt" \
    --from-file=ca.crl="$clients/ca.crl" --dry-run=client -o yaml | kc apply -f - >/dev/null
  kc -n sdh-fhir create secret tls "$mtls-tls" --cert="$STATE/pki/$mtls.crt" --key="$STATE/pki/$mtls.key" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  CONTROL_SCHEMA="control_$(prefix "$p")" envsubst '$CONTROL_SCHEMA' \
    < "$DEPLOY/harness/control-mtls-application.yml" > "$work/mtls-application.yml"
  kc -n sdh-fhir create configmap "$mtls" --from-file=application.yml="$work/mtls-application.yml" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  local mount="            - { name: clients, mountPath: /run/control-clients, readOnly: true }"
  local volume="        - { name: clients, secret: { secretName: $mtls-clients, defaultMode: 0440 } }"
  sed -e "s/$control/$mtls/g" -e "/name: tls, mountPath: \/run\/control,/a\\$mount" \
      -e "/secretName: $mtls-tls,/a\\$volume" -e 's/memory: 1536Mi/memory: 768Mi/g' "$work/control.yaml" \
      > "$work/mtls.yaml"
  grep -q "name: clients, secret" "$work/mtls.yaml" || { echo "The clients' CA wasn't mounted" >&2; exit 1; }
  # A new CA each run: a Deployment from an earlier run is deleted, not restarted (no room for a second pod).
  kc -n sdh-fhir delete "deploy/$mtls" --ignore-not-found --wait=true --timeout=120s >/dev/null
  kc -n sdh-fhir wait --for=delete pod -l "app=$mtls" --timeout=120s >/dev/null 2>&1 || true
  kc -n sdh-fhir apply -f "$work/mtls.yaml" >/dev/null
  PIPELINE="$p" envsubst '$PIPELINE' < "$DEPLOY/gateway/control-transform-mtls.yaml" | kc apply -f - >/dev/null
  PIPELINE="$p" envsubst '$PIPELINE' < "$DEPLOY/gateway/push.yaml" | kc apply -f - >/dev/null
  rm -rf "$work"
  kc -n sdh-fhir rollout status deploy/jwks --timeout=120s >/dev/null || { kc -n sdh-fhir get pods -o wide; exit 1; }
  if ! kc -n sdh-fhir rollout status "deploy/$control" --timeout=300s >/dev/null; then
    kc -n sdh-fhir get pods -o wide; kc -n sdh-fhir logs "deploy/$control" --tail=60; exit 1
  fi
  if ! kc -n sdh-fhir rollout status "deploy/$mtls" --timeout=300s >/dev/null; then
    kc -n sdh-fhir get pods -o wide; kc -n sdh-fhir logs "deploy/$mtls" --tail=60; exit 1
  fi
  wait_for 300 gateway_ready || { kc -n envoy-gateway-system get pods -o wide; exit 1; }
  say "The transform stage's control API is at https://localhost:<port>/pipelines/$p/stages/transform/ through" \
    "the gateway, and its mtls one at $mtls.sdh-fhir.svc:9443: scripts/sandbox.sh gateway-check tries them"
}

# gateway_ready: the gateway's Envoy pod is ready, and its routes are accepted.
gateway_ready() {
  kc -n envoy-gateway-system wait pod -l gateway.envoyproxy.io/owning-gateway-name=sdh-control \
    --for=condition=Ready --timeout=5s && \
  [[ "$(kc -n sdh-fhir get httproute "sdh-control-transform-$GATEWAY_PIPELINE" \
       -o jsonpath='{.status.parents[0].conditions[?(@.type=="Accepted")].status}')" == True ]] && \
  [[ "$(kc -n "$(ns "$GATEWAY_PIPELINE")" get tlsroute landing-push \
       -o jsonpath='{.status.parents[0].conditions[?(@.type=="Accepted")].status}')" == True ]] && \
  [[ "$(kc -n sdh-fhir get tlsroute "sdh-control-transform-$GATEWAY_PIPELINE-mtls" \
       -o jsonpath='{.status.parents[0].conditions[?(@.type=="Accepted")].status}')" == True ]]
}

# lineage_controls_up: for debug-access-check's lineage (DA6), a control API for the gateway pipeline's split and
# convert stages, from their READMEs, as harness-up makes the harness's: one replica of 768 MiB each, the harness's
# issuer and its key set, reached through port-forwards. They take the room of the stages' workers, which KEDA holds
# at none meanwhile (docs/SANDBOX.md "Memory"); the items they read are already through.
lineage_controls_up() {
  local p="$GATEWAY_PIPELINE" n work stage
  n="$(ns "$p")"
  need_images
  say "Holding pipeline $p's split and convert stages at none while their control APIs run"
  kc -n "$n" annotate scaledobject/splitter autoscaling.keda.sh/paused-replicas=0 --overwrite >/dev/null
  kc -n "$n" annotate scaledobject/convert autoscaling.keda.sh/paused-replicas=0 --overwrite >/dev/null
  wait_for 300 lineage_workers_held "$n" || { echo "Pipeline $p's split and convert pods didn't stop" >&2; return 1; }
  issue "$STATE/pki/control-$p" "/O=SDH Sandbox/CN=sdh-control.$n.svc" "extendedKeyUsage=serverAuth
subjectAltName=DNS:sdh-control-split.$n.svc,DNS:sdh-control-convert.$n.svc,DNS:localhost,IP:127.0.0.1"
  work="$(mktemp -d)"
  K8S_NS="$n" envsubst '$K8S_NS' < "$DEPLOY/harness/issuer.yaml" | kc apply -f - >/dev/null
  kc -n "$n" create configmap jwks --from-file=jwks.json="$STATE/keys/$HARNESS-issuer-jwks.json" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  K8S_NS="$n" CONTROL_SCHEMA="control_$(prefix "$p")" envsubst '$K8S_NS $CONTROL_SCHEMA' \
    < "$DEPLOY/harness/control-application.yml" > "$work/control-application.yml"
  for stage in split convert; do
    kc -n "$n" create configmap "sdh-control-$stage" --from-file=application.yml="$work/control-application.yml" \
      --dry-run=client -o yaml | kc apply -f - >/dev/null
    kc -n "$n" create secret tls "sdh-control-$stage-tls" --cert="$STATE/pki/control-$p.crt" \
      --key="$STATE/pki/control-$p.key" --dry-run=client -o yaml | kc apply -f - >/dev/null
  done
  local common=(-e 's/replicas: 2 /replicas: 1 /' -e 's/memory: 1536Mi/memory: 768Mi/g'
    -e 's/<ingress-namespace>/sdh-ingress/' -e "s/<pipeline>/$p/g")
  {
    readme_control_yaml "$ROOT/file-connector/src/dist/README.md" \
      | sed "${common[@]}" -e "s#<registry>/split-stage:<version>#$split_stage#" \
            -e 's/file-connector-\(env\|keys\|config\)/splitter-\1/g'
    echo "---"
    readme_control_yaml "$ROOT/convert-stage/src/dist/README.md" \
      | sed "${common[@]}" -e "s#<registry>/convert-stage:<version>#$convert_stage#" \
            -e 's/convert-stage-\(env\|keys\|config\)/convert-\1/g'
  } > "$work/controls.yaml"
  kc -n "$n" apply -f "$work/controls.yaml" >/dev/null
  rm -rf "$work"
  kc -n "$n" rollout status deploy/jwks --timeout=120s >/dev/null || { kc -n "$n" get pods -o wide; return 1; }
  for stage in split convert; do
    if ! kc -n "$n" rollout status "deploy/sdh-control-$stage" --timeout=300s >/dev/null; then
      kc -n "$n" get pods -o wide; kc -n "$n" logs "deploy/sdh-control-$stage" --tail=60; return 1
    fi
  done
}

# lineage_workers_held <namespace>: none of its split or convert workers left.
lineage_workers_held() { [[ -z "$(kc -n "$1" get pods -l 'app in (splitter,convert)' -o name)" ]]; }

# lineage_controls_down: removes what lineage_controls_up made, and lets KEDA scale the stages again.
lineage_controls_down() {
  local p="$GATEWAY_PIPELINE" n stage
  n="$(ns "$p")"
  pkill -f "kubectl.* port-forward svc/sdh-control-split 18453:8443" 2>/dev/null || true
  pkill -f "kubectl.* port-forward svc/sdh-control-convert 18454:8443" 2>/dev/null || true
  for stage in split convert; do
    kc -n "$n" delete --ignore-not-found deploy/"sdh-control-$stage" svc/"sdh-control-$stage" \
      networkpolicy/"sdh-control-$stage" configmap/"sdh-control-$stage" secret/"sdh-control-$stage-tls" >/dev/null
  done
  K8S_NS="$n" envsubst '$K8S_NS' < "$DEPLOY/harness/issuer.yaml" | kc delete --ignore-not-found -f - >/dev/null
  kc -n "$n" delete --ignore-not-found configmap/jwks >/dev/null
  # Split first. It may come back on the other worker, leaving behind the collector and the producer, which keep convert
  # off their node: they follow it, and then convert has one.
  kc -n "$n" annotate scaledobject/splitter autoscaling.keda.sh/paused-replicas- >/dev/null 2>&1 || true
  wait_for 180 split_followed "$n" || echo "  the collector and the producer aren't on split's node" >&2
  kc -n "$n" annotate scaledobject/convert autoscaling.keda.sh/paused-replicas- >/dev/null 2>&1 || true
  say "Pipeline $p's split and convert control APIs removed; the stages scale again"
}

# split_followed <namespace>: split's pod has a node, and the collector and the producer are on it. A pod of theirs on
# another node is deleted, for its Deployment to make it again there.
split_followed() {
  local node each ns app other followed=0
  node="$(kc -n "$1" get pods -l app=splitter -o jsonpath='{.items[0].spec.nodeName}' 2>/dev/null)" || return 1
  [[ -n "$node" ]] || return 1
  for each in "sdh-infra otel-collector" "sdh-producers producer"; do
    ns="${each% *}"; app="${each#* }"
    other="$(kc -n "$ns" get pods -l "app=$app" --field-selector "spec.nodeName!=$node" -o name)"
    if [[ -n "$other" ]]; then
      kc -n "$ns" delete pods -l "app=$app" --field-selector "spec.nodeName!=$node" --wait=false >/dev/null
      followed=1
    fi
  done
  return "$followed"
}

# debug_access_check: tries debug access, DA1 to DA7 (docs/DEBUG-ACCESS.md §13), on the transform stage's control
# API through the gateway (scripts/debug-access-check.py), from a port-forward to the gateway's Service, and lineage
# on the pipeline's split and convert stages too, through control APIs made for the check (lineage_controls_up).
# Needs failures and more than 11 stored items in the last two days: scale-demo before gateway-up gives both.
# Pushes one item of two documents too, myra-jones-v7 (which fails) then alice-newman (which maps), for the replays
# of more than one record, a fix that changes the outcome and the time limit (DEBUG-ACCESS.md §13.14); a copy of
# myra-jones-v7 labelled restricted (confidentiality R), and an item of 1,000 small documents, for lineage's
# untried cases (§13.16); and the producer's failure report, opened with the producer's key (STAGES.md §15.9, 4e),
# the failure declined for it and reopened after. Then sets a privacy official's sign-off at the transform stage's control API and tries
# tier 0x with it, and unsets it.
debug_access_check() {
  local svc port=18443 forward status=0 n tries p two multi restricted big marker i
  local control="sdh-control-transform-$GATEWAY_PIPELINE" sign_off="SANDBOX-0X-1" failed
  svc="$(kc -n envoy-gateway-system get svc -l gateway.envoyproxy.io/owning-gateway-name=sdh-control \
    -o jsonpath='{.items[0].metadata.name}')"
  [[ -n "$svc" ]] || { echo "No gateway: run scripts/sandbox.sh gateway-up" >&2; exit 1; }
  n="$(ns "$GATEWAY_PIPELINE")"
  # Pushed before the split and convert stages are held for their control APIs, and converted before they are:
  # the replays read its records as convert stored them (the transform stage is held by gateway-up).
  two="$(mktemp)"
  { echo '<documents>'
    for p in myra-jones-v7 alice-newman-uscdi-v3; do
      sed -E 's/<\?xml[^>]*\?>//g' "$ROOT/connector-core/src/test/resources/ccda/$p.xml"
    done
    echo '</documents>'; } > "$two"
  multi="$(push "$GATEWAY_PIPELINE" "$two" | grep -o '"itemId":"[0-9a-f-]*"' | cut -d'"' -f4)"
  rm -f "$two"
  [[ -n "$multi" ]] || { echo "The two-document item wasn't landed" >&2; return 1; }
  # Each run's own marker, so neither item is taken for a resubmission of an earlier run's.
  marker="debug-access-check $(date -u +%Y%m%dT%H%M%SZ)"
  sed -E -e '0,/<confidentialityCode code="N"/s//<confidentialityCode code="R"/' \
    -e "s#</ClinicalDocument>#<!-- $marker --></ClinicalDocument>#" \
    "$ROOT/connector-core/src/test/resources/ccda/myra-jones-v7.xml" > "$two"
  restricted="$(push "$GATEWAY_PIPELINE" "$two" | grep -o '"itemId":"[0-9a-f-]*"' | cut -d'"' -f4)"
  { echo "<documents><!-- $marker -->"
    for (( i = 0; i < 1000; i++ )); do
      echo "<ClinicalDocument xmlns=\"urn:hl7-org:v3\"><id root=\"2.16.840.1.113883.19.5\" extension=\"$i\"/></ClinicalDocument>"
    done
    echo '</documents>'; } > "$two"
  big="$(push "$GATEWAY_PIPELINE" "$two" | grep -o '"itemId":"[0-9a-f-]*"' | cut -d'"' -f4)"
  rm -f "$two"
  [[ -n "$restricted" && -n "$big" ]] || { echo "The restricted item or the item of 1,000 wasn't landed" >&2; return 1; }
  # The failure the checks start from: the newest open one at transform of an item with at most two, so not one
  # of an earlier run's 1,000 small documents, which fill the newest 50 the API lists.
  failed="$(infra exec postgres-0 -- psql -U postgres -d sdh -At -c "SELECT item_id || '/' || min(seq) FROM
      transform_$(prefix "$GATEWAY_PIPELINE").stage_failure WHERE stage = 'transform'
      AND state IN ('FAILED', 'REVISION_PENDING') GROUP BY item_id HAVING count(*) <= 2
      ORDER BY max(failed_at) DESC LIMIT 1")"
  [[ -n "$failed" ]] || { echo "No open failure at transform of a small item to start from" >&2; return 1; }
  say "Pushed an item of two documents ($multi), a restricted one ($restricted) and one of 1,000 small documents"
  say "($big); waiting for convert to store them"
  tries=0
  until [[ "$(infra exec postgres-0 -- psql -U postgres -d sdh -At -c "SELECT count(*) FROM
      convert_$(prefix "$GATEWAY_PIPELINE").stage_item WHERE item_id IN ('$multi', '$restricted', '$big')
      AND completed_at IS NOT NULL")" == 3 ]]
  do
    (( ++tries < 120 )) || { echo "Convert didn't store the three items in 10 minutes" >&2; return 1; }
    sleep 5
  done
  # On return, and on an exit (set -e ends the script at a failed command, which a RETURN trap doesn't see).
  trap 'lineage_controls_down; trap - RETURN EXIT' RETURN EXIT
  lineage_controls_up || return 1
  kc -n envoy-gateway-system port-forward "svc/$svc" "$port:443" >/dev/null 2>&1 &
  forward=$!
  kc -n "$n" port-forward svc/sdh-control-split 18453:8443 >/dev/null 2>&1 &
  kc -n "$n" port-forward svc/sdh-control-convert 18454:8443 >/dev/null 2>&1 &
  for p in "$port" 18453 18454; do
    tries=0
    until (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; do
      (( ++tries < 60 )) || { echo "The forward on port $p didn't open" >&2; killtree "$forward"; return 1; }
      sleep 0.5
    done
  done
  python3 -I "$ROOT/scripts/debug-access-check.py" --url "https://localhost:$port" \
    --prefix "/pipelines/$GATEWAY_PIPELINE/stages/transform" --ca "$STATE/pki/ca.crt" \
    --key "$STATE/keys/$HARNESS-issuer.pem" --kid "$HARNESS-issuer" \
    --split-url https://localhost:18453 --convert-url https://localhost:18454 \
    --set "$STATE/wstl-us-core.tar.gz" --multi-item "$multi" --restricted-item "$restricted" --big-item "$big" \
    --set-signer "$STATE/keys/wstl-signing.pem" --transformer-jar "$(transformer_jar)" --failed "$failed" \
    --producer-key "$STATE/keys/$GATEWAY_PIPELINE-producer.pem" || status=$?
  # Tier 0x with a sign-off set: the transform stage's control API restarted with it, tried, and unset again.
  say "Setting a privacy official's sign-off ($sign_off) at the transform stage's control API"
  control_env "$control" "SDH_CONTROL_DEBUG_EXPORTSIGNOFF=$sign_off" || status=1
  python3 -I "$ROOT/scripts/debug-access-check.py" --url "https://localhost:$port" \
    --prefix "/pipelines/$GATEWAY_PIPELINE/stages/transform" --ca "$STATE/pki/ca.crt" \
    --key "$STATE/keys/$HARNESS-issuer.pem" --kid "$HARNESS-issuer" \
    --set "$STATE/wstl-us-core.tar.gz" --export-sign-off "$sign_off" --failed "$failed" || status=$?
  control_env "$control" SDH_CONTROL_DEBUG_EXPORTSIGNOFF- || status=1
  killtree "$forward" || true
  return "$status"
}

# access_log_check: tries the access log end to end (ACCESS-LOG.md §10, AL3 to AL6) on the first pipeline, which
# keeps it (ontario-phipa), through the gateway to its transform stage's control API, with its split and convert
# stages' control APIs made for the check (lineage_controls_up), for audit-find at each
# (scripts/access-log-check.py): a sample patient's log against each stage's audit-find, a view of a view, a span's
# log approved by a second person and fetched once, and the review. Needs the sample patient's item at gold before
# the transform stage is held: push alice-newman-uscdi-v3.xml, wait for gold (status), then gateway-up.
access_log_check() {
  local svc port=18443 forward status=0 n tries p
  svc="$(kc -n envoy-gateway-system get svc -l gateway.envoyproxy.io/owning-gateway-name=sdh-control \
    -o jsonpath='{.items[0].metadata.name}')"
  [[ -n "$svc" ]] || { echo "No gateway: run scripts/sandbox.sh gateway-up" >&2; exit 1; }
  n="$(ns "$GATEWAY_PIPELINE")"
  # On return, and on an exit (set -e ends the script at a failed command, which a RETURN trap doesn't see).
  trap 'lineage_controls_down; trap - RETURN EXIT' RETURN EXIT
  lineage_controls_up || return 1
  kc -n envoy-gateway-system port-forward "svc/$svc" "$port:443" >/dev/null 2>&1 &
  forward=$!
  kc -n "$n" port-forward svc/sdh-control-split 18453:8443 >/dev/null 2>&1 &
  kc -n "$n" port-forward svc/sdh-control-convert 18454:8443 >/dev/null 2>&1 &
  for p in "$port" 18453 18454; do
    tries=0
    until (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; do
      (( ++tries < 60 )) || { echo "The forward on port $p didn't open" >&2; killtree "$forward"; return 1; }
      sleep 0.5
    done
  done
  python3 -I "$ROOT/scripts/access-log-check.py" --url "https://localhost:$port" \
    --prefix "/pipelines/$GATEWAY_PIPELINE/stages/transform" --ca "$STATE/pki/ca.crt" \
    --key "$STATE/keys/$HARNESS-issuer.pem" --kid "$HARNESS-issuer" \
    --split-url https://localhost:18453 --convert-url https://localhost:18454 || status=$?
  killtree "$forward" || true
  return "$status"
}

# labels_check: the DS4P security labels end to end on the first pipeline (DS4P-TAGGING.md §8, DS6), with its
# transform stage running (before gateway-up, which the check brings up and takes down itself). Its settings are
# deploy/sandbox/pipeline/labels-<kind>.yml. From the stages' logs: labels.configured at split, convert and
# transform. Then by kind:
#   ccda: pushes the DS4P test document, whose custodian is the Part 2 facility, and an ordinary one; split warns
#         labels.prefix_not_applied, a push being never matched by the intake's prefix facility.
#   csv:  drops a CSV file in each of two folders of the pipeline's folder in the intake bucket, part2-clinic/ (a
#         Part 2 facility told by that prefix) and general/: each with a row labelled by its own column, one not,
#         and one of the wrong length, which convert fails. Then starts convert with the facility removed: it
#         audits labels.changed, and warns labels.mismatch on the next file's records, sent by split under the old
#         labels; and puts it back.
# Then, through the control APIs (gateway-up, and split's and convert's: lineage_controls_up), scripts/labels-check.py
# reads the rows' and gold's labels at tier 1 under a debug case, and, for csv, asks convert for each failed row's
# tier 0 shape. Item IDs, counts and codes only. Under the sandbox's compliance profile, none, a lowering of a part2
# facility is let through and audited (labels.changed, at warn); its refusal under a profile, and the waiver, are
# the unit tests' (LabelLedgerTest).
labels_check() {
  local p="$GATEWAY_PIPELINE" n x kind run work status=0 items stage
  n="$(ns "$p")"; x="$(prefix "$p")"; kind="$(pipeline_kind "$p")"
  run="$(date -u +%Y%m%d%H%M%S)"
  work="$(mktemp -d)"
  lc_db() { infra exec postgres-0 -- psql -U postgres -d sdh -At -F'|' -c "$1"; }
  lc_fail() { echo "  FAIL $*"; status=1; }
  lc_ok() { echo "  ok   $*"; }
  kc -n sdh-fhir get "deploy/transform-$p" >/dev/null 2>&1 \
    || { echo "Pipeline $p has no transform stage: run scripts/sandbox.sh deploy first" >&2; exit 1; }
  ! kc -n sdh-fhir get "deploy/sdh-control-transform-$p" >/dev/null 2>&1 \
    || { echo "The gateway is up, holding $p's transform stage: run scripts/sandbox.sh gateway-down first" >&2
         exit 1; }
  say "Security labels on pipeline $p ($kind), run $run"
  # SDH_LABELS_AGAIN=1: the control-API half only, on the last run's items ($STATE/labels-check-<pipeline>.json).
  if [[ -n "${SDH_LABELS_AGAIN:-}" ]]; then
    items="$(cat "$STATE/labels-check-$p.json")" || exit 1
    rm -rf "$work"
  else
  for stage in "$n splitter" "$n convert" "sdh-fhir transform-$p"; do
    if [[ "$(audited ${stage% *} "${stage#* }" "labels\.configured")" -ge 1 ]]
    then lc_ok "${stage#* } audited labels.configured at its start"
    else lc_fail "${stage#* } logged no labels.configured"
    fi
  done

  # At least the given number of the item's records ended at transform (each failure there counted).
  lc_ended() {
    [[ "$(lc_db "SELECT count(*) FROM transform_$x.stage_item WHERE item_id = '$1' AND done >= $2")" == 1 ]]
  }
  if [[ "$kind" == ccda ]]; then
    local ds4p="$TRANSFORMER/transform-stage/target/test-documents/documents/ds4p-privacy-segmented.xml"
    local plain="$ROOT/connector-core/src/test/resources/ccda/alice-newman-uscdi-v3.xml" id_ds4p id_plain
    [[ -s "$ds4p" ]] || { echo "No $ds4p: build the transformer (scripts/sandbox.sh images)" >&2; exit 1; }
    # Each made new by a comment after its root element, which split leaves out.
    { cat "$ds4p"; echo "<!-- labels-check $run -->"; } > "$work/ds4p.xml"
    { cat "$plain"; echo "<!-- labels-check $run -->"; } > "$work/plain.xml"
    id_ds4p="$(push "$p" "$work/ds4p.xml" | grep -o '"itemId":"[0-9a-f-]*"' | cut -d'"' -f4)"
    id_plain="$(push "$p" "$work/plain.xml" | grep -o '"itemId":"[0-9a-f-]*"' | cut -d'"' -f4)"
    [[ -n "$id_ds4p" && -n "$id_plain" ]] || { lc_fail "the documents weren't landed"; rm -rf "$work"; return 1; }
    lc_ok "pushed the DS4P document (${id_ds4p:0:8}) and an ordinary one (${id_plain:0:8})"
    for id in "$id_ds4p" "$id_plain"; do
      wait_for 600 lc_ended "$id" 1 || lc_fail "${id:0:8} didn't reach gold in 10 minutes"
    done
    if [[ "$(audited "$n" splitter "labels\.prefix_not_applied")" -ge 1 ]]
    then lc_ok "split warned labels.prefix_not_applied: a push isn't matched by the intake's prefix facility"
    else lc_fail "split logged no labels.prefix_not_applied"
    fi
    items="{\"ds4p\": \"$id_ds4p\", \"plain\": \"$id_plain\"}"
  else
    local header="mrn,family,given,birth_date,sex,test_code,test_name,value,unit,collected,confidentiality"
    header+=",sensitivity,policy,handling"
    local row=",Testperson,Sam,03/04/1980,F,GLU,Glucose,94,mg/dL,02/11/2026 08:15"
    printf '%s\n' "$header" "SYNG${run}A$row,,,," "SYNG${run}B$row,R,,," "SYNG${run}C,Testperson,GLU" \
      > "$work/general.csv"
    printf '%s\n' "$header" "SYNP${run}D$row,N,,," "SYNP${run}E$row,,,," "SYNP${run}F,Testperson,GLU" \
      > "$work/part2.csv"
    printf '%s\n' "$header" "SYNG${run}M$row,,,," > "$work/after.csv"
    infra port-forward svc/seaweedfs 18333:8333 >/dev/null 2>&1 &
    local forward=$! tries=0
    until (exec 3<>"/dev/tcp/127.0.0.1/18333") 2>/dev/null; do
      (( ++tries < 60 )) || { echo "The forward to SeaweedFS didn't open" >&2; unforward 18333; exit 1; }
      sleep 0.5
    done
    lc_items() { lc_db "SELECT item_id FROM split_$x.split_item" | LC_ALL=C sort; }
    # lc_drop <key> <file>: the object put in the pipeline's folder, as the extract's sender would (the sandbox's
    # admin key); prints the item split took up for it.
    lc_drop() {
      local before id tries=0
      before="$(lc_items)"
      curl -sS --fail --aws-sigv4 "aws:amz:us-east-1:s3" --user "sandbox-admin:$(secret s3-sandbox-admin)" \
        -T "$2" "http://127.0.0.1:18333/$INTAKE_BUCKET/$p/$1" >/dev/null || return 1
      until id="$(LC_ALL=C comm -13 <(echo "$before") <(lc_items) | head -n 1)"; [[ -n "$id" ]]; do
        (( ++tries < 100 )) || return 1
        sleep 3
      done
      echo "$id"
    }
    local id_general id_part2 id_after
    id_general="$(lc_drop "general/labs-$run.csv" "$work/general.csv")" || lc_fail "general/labs not taken up"
    id_part2="$(lc_drop "part2-clinic/labs-$run.csv" "$work/part2.csv")" || lc_fail "part2-clinic/labs not taken up"
    lc_ok "dropped two files: ${id_general:0:8} (general/) and ${id_part2:0:8} (part2-clinic/)"
    for id in "$id_general" "$id_part2"; do
      wait_for 600 lc_ended "$id" 2 || lc_fail "${id:0:8}'s two good rows didn't reach gold in 10 minutes"
    done

    say "Convert started with the Part 2 facility removed, then put back"
    local original changed_before mismatch_before
    original="$(kc -n "$n" get configmap convert-config -o jsonpath='{.data.application\.yml}')"
    printf '%s\n' "$original" > "$work/convert-original.yml"
    sed '/^        facilities:$/,/^            reason: /d' "$work/convert-original.yml" > "$work/convert-lowered.yml"
    ! cmp -s "$work/convert-original.yml" "$work/convert-lowered.yml" \
      || { lc_fail "no facility to remove in convert's settings"; }
    lc_convert() {
      kc -n "$n" create configmap convert-config --from-file=application.yml="$1" --dry-run=client -o yaml \
        | kc apply -f - >/dev/null
      kc -n "$n" rollout restart deploy/convert >/dev/null
      kc -n "$n" rollout status deploy/convert --timeout=300s >/dev/null || return 1
      wait_for 300 logged "$n" deploy/convert "Started ConvertStageApplication"
    }
    lc_convert "$work/convert-lowered.yml" || lc_fail "convert didn't start with the facility removed"
    if [[ "$(audited "$n" convert "labels\.changed")" -ge 1 ]]
    then lc_ok "convert audited labels.changed: the part2 facility removed (let through under profile none)"
    else lc_fail "convert logged no labels.changed"
    fi
    id_after="$(lc_drop "general/after-$run.csv" "$work/after.csv")" || lc_fail "general/after not taken up"
    lc_mismatch() { [[ "$(audited "$n" convert "labels\.mismatch")" -ge 1 ]]; }
    if wait_for 300 lc_mismatch
    then lc_ok "convert warned labels.mismatch on ${id_after:0:8}: split's labels differ from its own"
    else lc_fail "convert logged no labels.mismatch"
    fi
    lc_convert "$work/convert-original.yml" || lc_fail "convert didn't start with its settings put back"
    if [[ "$(audited "$n" convert "labels\.changed")" -ge 1 ]]
    then lc_ok "convert audited labels.changed again with the facility put back"
    else lc_fail "convert logged no labels.changed when put back"
    fi
    killtree "$forward" || true
    items="{\"general\": \"$id_general\", \"part2\": \"$id_part2\"}"
  fi
  rm -rf "$work"
  printf '%s\n' "$items" > "$STATE/labels-check-$p.json"
  fi

  # The control APIs: the gateway (holding the transform stage), and split's and convert's (holding theirs).
  local svc port=18443
  trap 'lineage_controls_down; gateway_down; trap - RETURN EXIT' RETURN EXIT
  gateway_up
  svc="$(kc -n envoy-gateway-system get svc -l gateway.envoyproxy.io/owning-gateway-name=sdh-control \
    -o jsonpath='{.items[0].metadata.name}')"
  lineage_controls_up || return 1
  kc -n envoy-gateway-system port-forward "svc/$svc" "$port:443" >/dev/null 2>&1 &
  local forward=$!
  kc -n "$n" port-forward svc/sdh-control-split 18453:8443 >/dev/null 2>&1 &
  kc -n "$n" port-forward svc/sdh-control-convert 18454:8443 >/dev/null 2>&1 &
  local each tries
  for each in "$port" 18453 18454; do
    tries=0
    until (exec 3<>"/dev/tcp/127.0.0.1/$each") 2>/dev/null; do
      (( ++tries < 60 )) || { echo "The forward on port $each didn't open" >&2; unforward "$port" 18453 18454
                              return 1; }
      sleep 0.5
    done
  done
  python3 -I "$ROOT/scripts/labels-check.py" --url "https://localhost:$port" \
    --prefix "/pipelines/$p/stages/transform" --ca "$STATE/pki/ca.crt" \
    --key "$STATE/keys/$HARNESS-issuer.pem" --kid "$HARNESS-issuer" \
    --split-url https://localhost:18453 --convert-url https://localhost:18454 --kind "$kind" --items "$items" \
    || status=1
  unforward "$port" 18453 18454
  if ((status)); then say "labels-check FAILED"; else say "labels-check PASSED"; fi
  return "$status"
}

# lockbox_helpers: what lockbox-check and lockbox-keys-check share. They read their caller's p, n, x, run and work,
# and lb_fail sets its status.
lockbox_helpers() {
  lb_db() { infra exec postgres-0 -- psql -U postgres -d sdh -At -F'|' -c "$1"; }
  lb_fail() { echo "  FAIL $*"; status=1; }
  lb_ok() { echo "  ok   $*"; }
  lb_name() { echo "urn:sdh:lockbox-check|$run-$1"; }
  lb_status() {  # <person>: their restriction's latest status
    lb_db "SELECT status FROM transform_$x.sdh_restriction WHERE restriction_id = '$(lb_name "$1")'
           ORDER BY version DESC LIMIT 1"
  }
  lb_is() { [[ "$(lb_status "$1")" == "$2" ]]; }
  lb_ended() {
    [[ "$(lb_db "SELECT count(*) FROM transform_$x.stage_item WHERE item_id = '$1' AND done >= 1")" == 1 ]]
  }
  lb_feed_state() {
    lb_db "SELECT count(*) FROM transform_$x.sdh_consent_feed WHERE name LIKE '%$run%' AND state = '$1'"
  }
  lb_feed_count() { [[ "$(lb_feed_state "$1")" -ge "$2" ]]; }
  # The feed: SeaweedFS through a port-forward, written with the sandbox's admin key, as the custodian's consent
  # system would.
  lb_store_up() {
    local tries=0
    infra port-forward svc/seaweedfs 18333:8333 >/dev/null 2>&1 &
    until (exec 3<>"/dev/tcp/127.0.0.1/18333") 2>/dev/null; do
      (( ++tries < 60 )) || { lb_fail "the forward to SeaweedFS didn't open"; unforward 18333; return 1; }
      sleep 0.5
    done
  }
  lb_put() {  # <file> <name>
    curl -sS --fail --aws-sigv4 "aws:amz:us-east-1:s3" --user "sandbox-admin:$(secret s3-sandbox-admin)" \
      -T "$1" "http://127.0.0.1:18333/$INTAKE_BUCKET/consents/$p/$2" >/dev/null
  }
  lb_sign() {  # <file> <key> <passphrase>: <file>.sig, DER, as openssl dgst -sign makes it
    openssl dgst -sha256 -sign "$2" -passin "pass:$3" -out "$1.sig" "$1"
  }
  lb_forwards() {  # the gateway (18443) and split's and convert's control APIs (18453, 18454), once their pods are up
    local svc each t
    unforward 18443 18453 18454
    kc -n envoy-gateway-system wait pod -l gateway.envoyproxy.io/owning-gateway-name=sdh-control \
      --for=condition=Ready --timeout=300s >/dev/null || return 1
    kc -n sdh-fhir rollout status "deploy/sdh-control-transform-$p" --timeout=300s >/dev/null || return 1
    kc -n "$n" rollout status deploy/sdh-control-split --timeout=300s >/dev/null || return 1
    kc -n "$n" rollout status deploy/sdh-control-convert --timeout=300s >/dev/null || return 1
    svc="$(kc -n envoy-gateway-system get svc -l gateway.envoyproxy.io/owning-gateway-name=sdh-control \
      -o jsonpath='{.items[0].metadata.name}')"
    kc -n envoy-gateway-system port-forward "svc/$svc" 18443:443 >/dev/null 2>&1 &
    kc -n "$n" port-forward svc/sdh-control-split 18453:8443 >/dev/null 2>&1 &
    kc -n "$n" port-forward svc/sdh-control-convert 18454:8443 >/dev/null 2>&1 &
    for each in 18443 18453 18454; do
      t=0
      until (exec 3<>"/dev/tcp/127.0.0.1/$each") 2>/dev/null; do
        (( ++t < 60 )) || { echo "The forward on port $each didn't open" >&2; unforward 18443 18453 18454
                            return 1; }
        sleep 0.5
      done
    done
  }
  lb_controls() {  # <lockbox-check.py command> <arguments>...: with the gateway and split's and convert's APIs up
    local rc=0
    lineage_controls_up || return 1
    lb_forwards || { lineage_controls_down; return 1; }
    python3 -I "$ROOT/scripts/lockbox-check.py" "$1" --url "https://localhost:18443" \
      --prefix "/pipelines/$p/stages/transform" --ca "$STATE/pki/ca.crt" \
      --key "$STATE/keys/$HARNESS-issuer.pem" --kid "$HARNESS-issuer" \
      --split-url https://localhost:18453 --convert-url https://localhost:18454 "${@:2}" || rc=1
    unforward 18443 18453 18454
    lineage_controls_down
    return "$rc"
  }
  lb_convert_ready() {
    [[ "$(kc -n "$n" get deploy convert -o jsonpath='{.status.readyReplicas}')" -ge 1 ]]
  }
}

# lockbox_check: the lockbox end to end on the first pipeline (LOCKBOX.md §9, LB8; SOAK-TESTS.md §5), with its
# failures and its recovery. Five people, one synthetic document each, from google-synthea-sample1.xml with an
# identifier of the run's own: A restricted by an operator, B by the signed consent feed before B's document comes
# (matched at transform, a transform pod killed meanwhile), C by the feed and then withdrawn, D by nothing, E by the
# feed after the register's restore point. In order:
#   1. (gateway down) A's, C's and D's documents to gold; the feed's file for B and C, and two it must refuse
#      (unsigned, signed by a key it doesn't trust); B's document, a transform pod killed with no grace as it goes;
#      B's and C's restrictions through both passes to active.
#   2. (gateway up) scripts/lockbox-check.py operator: the register and the operator views through the control APIs.
#   3. (gateway down) A's restriction through its second pass; the gold check's lockbox mode (deploy/sandbox/fhir/
#      gold-check.yaml) as gold's reader: no record the register holds read whole; then again with the reader's
#      register role taken away: nothing read (fails closed); the alert rules' tests (promtool) and expressions.
#   4. The register's tables backed up (T); the feed's file restricting E and withdrawing B taken and kept in the
#      control log; the workers held (gateway up) and the tables put back to T; scripts/lockbox-check.py restore:
#      restore-check finds the changes, restore-repair puts them back.
# Prints item IDs (shortened), counts and states: never a record's value, an identifier or a Consent.
lockbox_check() {
  local p="$GATEWAY_PIPELINE" n x run work status=0
  n="$(ns "$p")"; x="$(prefix "$p")"
  run="$(date -u +%Y%m%d%H%M%S)"
  [[ "$(pipeline_kind "$p")" == ccda ]] || { echo "lockbox-check pushes C-CDA: deploy a C-CDA pipeline" >&2; exit 1; }
  kc -n sdh-fhir get "deploy/transform-$p" >/dev/null 2>&1 \
    || { echo "Pipeline $p has no transform stage: run scripts/sandbox.sh deploy first" >&2; exit 1; }
  ! kc -n sdh-fhir get "deploy/sdh-control-transform-$p" >/dev/null 2>&1 \
    || { echo "The gateway is up, holding $p's transform stage: run scripts/sandbox.sh gateway-down first" >&2
         exit 1; }
  work="$(mktemp -d)"
  lockbox_helpers
  say "The lockbox on pipeline $p, run $run"
  [[ "$(lb_db "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'transform_$x'
               AND table_name = 'sdh_restriction'")" == 1 ]] \
    || { echo "Pipeline $p's transform stage keeps no register: run scripts/sandbox.sh deploy" >&2; rm -rf "$work"
         exit 1; }

  say "1. Documents, the consent feed, and a transform pod killed"
  # Gold's reader's grants: its register role may read the schema (the stage grants its columns when it starts),
  # and the reader the catalog's tables.
  lb_db "GRANT USAGE ON SCHEMA transform_$x TO restrictions_reader_$x;
         GRANT SELECT ON public.iceberg_tables, public.iceberg_namespace_properties TO gold_reader_$x;" >/dev/null
  kc -n sdh-fhir rollout restart "deploy/transform-$p" >/dev/null
  kc -n sdh-fhir rollout status "deploy/transform-$p" --timeout=600s >/dev/null || lb_fail "transform didn't restart"
  python3 -I "$ROOT/scripts/lockbox-check.py" documents --run "$run" --out "$work/docs" \
    --base "$ROOT/connector-core/src/test/resources/ccda/google-synthea-sample1.xml" A B C D E >/dev/null \
    || { lb_fail "no documents"; rm -rf "$work"; return 1; }
  local -A item
  local who
  for who in A C D; do
    item[$who]="$(push "$p" "$work/docs/$who.xml" | grep -o '"itemId":"[0-9a-f-]*"' | cut -d'"' -f4)"
    [[ -n "${item[$who]}" ]] || lb_fail "$who's document wasn't landed"
  done
  for who in A C D; do
    wait_for 900 lb_ended "${item[$who]}" || lb_fail "$who's document (${item[$who]:0:8}) didn't reach gold"
  done
  lb_ok "A's, C's and D's documents in gold (${item[A]:0:8}, ${item[C]:0:8}, ${item[D]:0:8})"

  lb_store_up || { rm -rf "$work"; return 1; }
  python3 -I "$ROOT/scripts/lockbox-check.py" feed --out "$work/feed-$run-1.json" \
    "$(lb_name B)=$work/docs/B.id" "$(lb_name C)=$work/docs/C.id" >/dev/null
  lb_sign "$work/feed-$run-1.json" "$STATE/keys/$p-consent-signer.pem" "$(secret "consent-signer-passphrase-$p")"
  lb_put "$work/feed-$run-1.json" "feed-$run-1.json" && lb_put "$work/feed-$run-1.json.sig" "feed-$run-1.json.sig" \
    || lb_fail "the feed's file wasn't written"
  # Unsigned, and signed by a key the stage doesn't trust: each refused, never taken.
  python3 -I "$ROOT/scripts/lockbox-check.py" feed --out "$work/feed-$run-unsigned.json" \
    "$(lb_name D)=$work/docs/D.id" >/dev/null
  lb_put "$work/feed-$run-unsigned.json" "feed-$run-unsigned.json" || lb_fail "the unsigned file wasn't written"
  cp "$work/feed-$run-unsigned.json" "$work/feed-$run-stranger.json"
  sed -i 's/"collection"/"collection" /' "$work/feed-$run-stranger.json"
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$work/stranger.pem" 2>/dev/null
  openssl dgst -sha256 -sign "$work/stranger.pem" -out "$work/feed-$run-stranger.json.sig" \
    "$work/feed-$run-stranger.json"
  lb_put "$work/feed-$run-stranger.json" "feed-$run-stranger.json" \
    && lb_put "$work/feed-$run-stranger.json.sig" "feed-$run-stranger.json.sig" || lb_fail "the stranger's file"
  if wait_for 600 lb_feed_count taken 1; then lb_ok "the feed's signed file taken"
  else lb_fail "the feed's signed file wasn't taken in 10 minutes"
  fi
  if wait_for 600 lb_feed_count refused 2; then lb_ok "the unsigned file and the stranger's refused"
  else lb_fail "refused: $(lb_feed_state refused) of 2"
  fi
  lb_is B resolving || lb_is B active && lb_ok "B's restriction in the register ($(lb_status B))" \
    || lb_fail "B's restriction isn't in the register"

  # B's document after B's restriction: matched in its batch at transform. A transform pod killed with no grace
  # as it goes; its batch is taken up again by the other.
  item[B]="$(push "$p" "$work/docs/B.xml" | grep -o '"itemId":"[0-9a-f-]*"' | cut -d'"' -f4)"
  [[ -n "${item[B]}" ]] || lb_fail "B's document wasn't landed"
  lb_converted() {
    [[ "$(lb_db "SELECT count(*) FROM convert_$x.stage_item WHERE item_id = '${item[B]}' AND done >= 1")" == 1 ]]
  }
  wait_for 600 lb_converted || lb_fail "B's document didn't reach transform"
  kc -n sdh-fhir delete pod -l "app=transform-$p" --grace-period=0 --force --wait=false >/dev/null 2>&1
  lb_ok "every transform pod killed with no grace as B's document came"
  wait_for 900 lb_ended "${item[B]}" || lb_fail "B's document (${item[B]:0:8}) didn't reach gold after the kill"
  local matched
  matched="$(lb_db "SELECT count(*) FROM transform_$x.sdh_restricted_record WHERE restriction_id = '$(lb_name B)'
                    AND item_id = '${item[B]}'")"
  if [[ "$matched" -ge 1 ]]; then lb_ok "B's records matched at transform ($matched)"
  else lb_fail "B's records weren't matched to B's restriction"
  fi
  say "Waiting for B's and C's restrictions' second pass (once the batches at the first have ended)"
  wait_for 1800 lb_is B active && lb_ok "B's restriction active" || lb_fail "B's restriction is $(lb_status B)"
  wait_for 600 lb_is C active && lb_ok "C's restriction active" || lb_fail "C's restriction is $(lb_status C)"

  say "2. The register and the operator views, through the control APIs"
  local people items
  people="$(python3 -I -c '
import json, sys
names, ids = sys.argv[1:6], sys.argv[6:11]
print(json.dumps({k: {"restriction": names[i], "identifier": open(ids[i]).read().strip()}
                  for i, k in enumerate("ABCDE")}))' \
    "$(lb_name A)" "$(lb_name B)" "$(lb_name C)" "$(lb_name D)" "$(lb_name E)" \
    "$work/docs/A.id" "$work/docs/B.id" "$work/docs/C.id" "$work/docs/D.id" "$work/docs/E.id")"
  items="{\"A\": \"${item[A]}\", \"B\": \"${item[B]}\", \"C\": \"${item[C]}\", \"D\": \"${item[D]}\"}"
  gateway_up
  lb_controls operator --items "$items" --people "$people" || status=1
  gateway_down

  say "3. A's second pass, and gold read as its reader reads it"
  wait_for 1800 lb_is A active && lb_ok "A's restriction active" || lb_fail "A's restriction is $(lb_status A)"
  lb_is C withdrawn && lb_ok "C's restriction withdrawn" || lb_fail "C's restriction is $(lb_status C)"
  local out
  out="$(gold_check_lockbox "$p")"; printf '%s\n' "$out" | sed 's/^/     /'
  grep -q "checks failed: 0" <<<"$out" && lb_ok "the gold check passed: nothing the register holds read whole" \
    || lb_fail "the gold check failed"
  grep -qE "held, read refused: [1-9]" <<<"$out" && lb_ok "records the register holds were refused to the reader" \
    || lb_fail "no record was refused to the reader"
  grep -qE "open, read whole: [1-9]" <<<"$out" && lb_ok "records nothing holds were read whole" \
    || lb_fail "no record was read whole"
  lb_db "REVOKE restrictions_reader_$x FROM gold_reader_$x;" >/dev/null
  out="$(gold_check_lockbox "$p")"
  lb_db "GRANT restrictions_reader_$x TO gold_reader_$x;" >/dev/null
  if ! grep -qE "read whole: [1-9]|read partial: [1-9]" <<<"$out"; then
    lb_ok "with the register unreadable, nothing was read (fails closed)"
  else lb_fail "a record was read with the register unreadable"
  fi
  lb_alerts || lb_fail "the alert rules' tests"

  say "4. The register put back to an earlier time, and recovered from the control log"
  lb_db "SELECT 1" >/dev/null
  infra exec postgres-0 -- pg_dump -U postgres -d sdh -Fc --data-only -f "/tmp/lockbox-$run.dump" \
    -t "transform_$x.sdh_restriction" -t "transform_$x.sdh_restricted_record" \
    -t "transform_$x.sdh_restriction_override" -t "transform_$x.sdh_consent_feed" \
    -t "transform_$x.sdh_consent_feed_chunk" || lb_fail "the register wasn't backed up"
  lb_ok "the register's tables backed up (T)"
  python3 -I "$ROOT/scripts/lockbox-check.py" feed --out "$work/feed-$run-2.json" \
    "$(lb_name E)=$work/docs/E.id" "$(lb_name B)=$work/docs/B.id:inactive" >/dev/null
  lb_sign "$work/feed-$run-2.json" "$STATE/keys/$p-consent-signer.pem" "$(secret "consent-signer-passphrase-$p")"
  lb_put "$work/feed-$run-2.json" "feed-$run-2.json" && lb_put "$work/feed-$run-2.json.sig" "feed-$run-2.json.sig" \
    || lb_fail "the second feed file wasn't written"
  wait_for 600 lb_feed_count taken 2 || lb_fail "the second feed file wasn't taken"
  lb_kept() {
    [[ "$(lb_db "SELECT count(*) FROM transform_$x.sdh_restriction WHERE journaled
                 AND restriction_id IN ('$(lb_name E)', '$(lb_name B)') AND received_at > now() - interval '1 hour'
                 AND (status = 'withdrawn' OR restriction_id = '$(lb_name E)')")" -ge 2 ]]
  }
  if wait_for 600 lb_kept; then lb_ok "E's restriction and B's withdrawal kept in the control log"
  else lb_fail "the changes weren't kept in the control log"
  fi
  unforward 18333
  # The workers held (gateway-up holds them), then the tables put back to T.
  lb_restore() {
    lb_db "TRUNCATE transform_$x.sdh_restriction, transform_$x.sdh_restricted_record,
           transform_$x.sdh_restriction_override, transform_$x.sdh_consent_feed,
           transform_$x.sdh_consent_feed_chunk;" >/dev/null \
      && infra exec postgres-0 -- pg_restore -U postgres -d sdh --data-only --disable-triggers \
           "/tmp/lockbox-$run.dump"
  }
  local expect
  expect="{\"$(lb_name E)\": \"resolving|active\", \"$(lb_name B)\": \"withdrawn\"}"
  lb_restored_controls() {
    gateway_up
    lb_restore || { lb_fail "the register wasn't put back"; return 1; }
    [[ -z "$(lb_status E)" ]] && lb_ok "the register put back to T: E's restriction gone, B's $(lb_status B)" \
      || lb_fail "the register wasn't put back to T"
    # A restore stops the whole pipeline (HIPAA-OPERATIONS.md §7): restore-check refuses while any lease in the
    # stage's lease table is live, and the sandbox's stages share one. Split and convert are held by
    # lineage_controls_up; landing here. lockbox-check.py asks again until their leases have gone.
    kc -n "$n" scale deploy/landing --replicas=0 >/dev/null
    local rc=0
    lb_controls restore --expect "$expect" || rc=1
    # Landing back only once convert is placed: landing keeps off split's node, and placed first it takes the room
    # convert needs on the other (docs/SANDBOX.md "Memory").
    wait_for 300 lb_convert_ready || lb_fail "convert didn't start again"
    kc -n "$n" scale deploy/landing --replicas=1 >/dev/null
    return "$rc"
  }
  lb_restored_controls || status=1
  gateway_down
  infra exec postgres-0 -- rm -f "/tmp/lockbox-$run.dump"
  rm -rf "$work"
  if ((status)); then say "lockbox-check FAILED"; else say "lockbox-check PASSED"; fi
  return "$status"
}

# lockbox_keys_check: the register at a purge and at a move to another KEK (LOCKBOX.md §6.9, DESIGN.md (km)), on the
# first pipeline. Two people, F and G, one synthetic document each, both restricted by the signed feed. The stage's
# maintenance runs each minute meanwhile. In order:
#   1. F's and G's documents to gold, and their restrictions through both passes.
#   2. restrictions-kek set to a second Vault key, the first still usable: every sealed Consent and feed file moves,
#      once, and each version is kept in the control log again; the next runs move nothing.
#   3. The first key withdrawn from the stage. The register's restrictions and records lost, the workers held;
#      restore-repair rebuilds them from the log; G's restriction withdrawn, which opens its Consent; F's purge asked.
#   4. The workers back: F's rows go with the purge, F's restriction stays, and so do the others' rows.
#   5. The register moved back to the first key, and the settings as deploy made them, whatever failed before.
# Prints counts and states, never a value or an identifier.
lockbox_keys_check() {
  local p="$GATEWAY_PIPELINE" n x run work status=0 who before after events
  n="$(ns "$p")"; x="$(prefix "$p")"
  run="$(date -u +%Y%m%d%H%M%S)"
  local first="$p-restrictions" second="$p-restrictions-2" config="transform-$GATEWAY_PIPELINE-config"
  local -A item
  ! kc -n sdh-fhir get "deploy/sdh-control-transform-$p" >/dev/null 2>&1 \
    || { echo "The gateway is up, holding $p's transform stage: run scripts/sandbox.sh gateway-down first" >&2
         exit 1; }
  work="$(mktemp -d)"
  lockbox_helpers
  lk_keys() {  # <KEK>...: the lockbox KEKs the transform stage may use, now and whenever Vault is set up again
    LB_RESTRICTIONS_KEKS="$*" setup_vault
  }
  lk_config() {  # <KEK> <interval>: the transform stage's settings with these, its pods restarted
    sed -e "s/restrictions-kek: .*/restrictions-kek: $1/" \
        -e "s/maintenance: { interval: [0-9a-z]* }/maintenance: { interval: $2 }/" \
      "$work/application.yml" > "$work/changed.yml"
    grep -q "restrictions-kek: $1\$" "$work/changed.yml" && grep -q "interval: $2 }" "$work/changed.yml" \
      || { lb_fail "the transform stage's settings aren't as this check expects"; return 1; }
    kc -n sdh-fhir create configmap "$config" --from-file=application.yml="$work/changed.yml" \
      --dry-run=client -o yaml | kc apply -f - >/dev/null
    kc -n sdh-fhir rollout restart "deploy/transform-$p" >/dev/null
    kc -n sdh-fhir rollout status "deploy/transform-$p" --timeout=600s >/dev/null \
      || { lb_fail "transform didn't restart"; return 1; }
  }
  lk_not_under() {  # <KEK>: sealed rows under any other
    lb_db "SELECT (SELECT count(*) FROM transform_$x.sdh_restriction WHERE kek_ref <> '$1')
                + (SELECT count(*) FROM transform_$x.sdh_consent_feed WHERE kek_ref <> '$1')"
  }
  lk_moved() { [[ "$(lk_not_under "$1")" == 0 ]]; }
  lk_kept() { [[ "$(lb_db "SELECT count(*) FROM transform_$x.sdh_restriction WHERE NOT journaled")" == 0 ]]; }
  lk_events() { audited sdh-fhir "transform-$p" "restriction\.rekeyed"; }
  lk_rows() {  # <person>: the records their restriction covers of their item
    lb_db "SELECT count(*) FROM transform_$x.sdh_restricted_record WHERE restriction_id = '$(lb_name "$1")'
           AND item_id = '${item[$1]}'"
  }
  lk_has_rows() { [[ "$(lk_rows "$1")" -ge 1 ]]; }
  lk_no_rows() { [[ "$(lk_rows "$1")" == 0 ]]; }
  lk_versions() {
    lb_db "SELECT md5(restriction_id), version, consent_digest FROM transform_$x.sdh_restriction ORDER BY 1, 2"
  }
  lk_purged() {
    [[ "$(lb_db "SELECT lower(state) FROM transform_$x.sdh_control_purges WHERE item_id = '${item[F]}'")" == done ]]
  }
  # The gateway removed, and the stages placed again in the order they fit (docs/SANDBOX.md "Memory"): convert, whose
  # one possible node the gateway's pods or transform's may fill, then landing, and transform last, held meanwhile.
  lk_gateway_down() {
    gateway_down
    kc -n sdh-fhir annotate "scaledobject/transform-$p" autoscaling.keda.sh/paused-replicas=0 --overwrite >/dev/null
    wait_for 300 lb_convert_ready || lb_fail "convert didn't start again"
    kc -n "$n" scale deploy/landing --replicas=1 >/dev/null
    kc -n "$n" rollout status deploy/landing --timeout=300s >/dev/null || lb_fail "landing didn't start again"
    kc -n sdh-fhir annotate "scaledobject/transform-$p" autoscaling.keda.sh/paused-replicas- >/dev/null
  }

  # One step a function, so one that can't go on still leaves the last to put the settings back.
  lk_steps() {
    say "The lockbox's register at a purge and a move to another KEK, on pipeline $p, run $run"
    lk_config "$first" 1m || return 1
    say "1. F's and G's documents and restrictions"
    python3 -I "$ROOT/scripts/lockbox-check.py" documents --run "$run" --out "$work/docs" \
      --base "$ROOT/connector-core/src/test/resources/ccda/google-synthea-sample1.xml" F G >/dev/null \
      || { lb_fail "no documents"; return 1; }
    for who in F G; do
      item[$who]="$(push "$p" "$work/docs/$who.xml" | grep -o '"itemId":"[0-9a-f-]*"' | cut -d'"' -f4)"
      [[ -n "${item[$who]}" ]] || { lb_fail "$who's document wasn't landed"; return 1; }
    done
    for who in F G; do
      wait_for 900 lb_ended "${item[$who]}" || { lb_fail "$who's document didn't reach gold"; return 1; }
    done
    lb_store_up || return 1
    python3 -I "$ROOT/scripts/lockbox-check.py" feed --out "$work/feed-$run-1.json" \
      "$(lb_name F)=$work/docs/F.id" "$(lb_name G)=$work/docs/G.id" >/dev/null
    lb_sign "$work/feed-$run-1.json" "$STATE/keys/$p-consent-signer.pem" "$(secret "consent-signer-passphrase-$p")"
    lb_put "$work/feed-$run-1.json" "feed-$run-1.json" && lb_put "$work/feed-$run-1.json.sig" "feed-$run-1.json.sig" \
      || lb_fail "the feed's file wasn't written"
    unforward 18333
    for who in F G; do
      wait_for 600 lb_is "$who" active || { lb_fail "$who's restriction is $(lb_status "$who")"; return 1; }
      lk_has_rows "$who" && lb_ok "$who's restriction active, covering $(lk_rows "$who") of their records" \
        || { lb_fail "$who's restriction covers none of their records"; return 1; }
    done

    say "2. The register moved to a second key"
    vault_sh "vault read transit/keys/$second >/dev/null 2>&1 \
      || vault write -f transit/keys/$second type=aes256-gcm96" >/dev/null
    before="$(lk_not_under "$second")"
    lk_keys "$first" "$second"
    lk_config "$second" 1m || return 1
    wait_for 300 lk_moved "$second" && lb_ok "every sealed row moved to the second key ($before)" \
      || { lb_fail "$(lk_not_under "$second") of $before sealed rows not moved"; return 1; }
    wait_for 120 lk_kept && lb_ok "each version kept in the control log again" \
      || { lb_fail "versions moved weren't kept in the control log"; return 1; }
    events="$(lk_events)"
    [[ "$events" -ge 1 ]] && lb_ok "restriction.rekeyed audited ($events)" || lb_fail "restriction.rekeyed not audited"
    sleep 75  # One more run of the duty, which must move nothing.
    [[ "$(lk_events)" == "$events" ]] && lb_ok "the next run moved nothing" || lb_fail "a later run moved rows again"

    say "3. The first key withdrawn, the register lost, and rebuilt from the control log"
    lk_keys "$second"
    [[ "$(vault_sh "vault token capabilities $(cat "$STATE/secrets/vault-token-fhir-$p") transit/decrypt/$first")" \
        == deny ]] && lb_ok "the stage can't use the first key" || lb_fail "the stage can still use the first key"
    export LB_RESTRICTIONS_KEKS="$second"  # gateway-up sets Vault up again.
    gateway_up
    lk_versions > "$work/before"
    lb_db "TRUNCATE transform_$x.sdh_restriction, transform_$x.sdh_restricted_record" >/dev/null
    lb_ok "the register lost: $(wc -l < "$work/before") versions"
    kc -n "$n" scale deploy/landing --replicas=0 >/dev/null
    lb_controls restore --expect "{\"$(lb_name F)\": \"resolving|active\", \"$(lb_name G)\": \"resolving|active\"}" \
      --withdraw "$(lb_name G)" --purge "${item[F]}" || status=1
    lk_versions > "$work/after"
    if [[ -s "$work/before" && -z "$(comm -23 <(sort "$work/before") <(sort "$work/after"))" ]]; then
      lb_ok "every version is back, its Consent the same ($(wc -l < "$work/after") now)"
      lk_moved "$second" && lb_ok "each from its copy under the second key" \
        || lb_fail "$(lk_not_under "$second") put back under a key the stage can't use"
    else lb_fail "versions are missing after the repair"
    fi
    lk_has_rows F && lb_ok "F's records found again ($(lk_rows F))" || lb_fail "F's records weren't found again"
    lk_gateway_down

    say "4. F's item purged"
    wait_for 900 lk_purged && lb_ok "the purge is done" || { lb_fail "the purge isn't done"; return 1; }
    lk_no_rows F && lb_ok "F's rows went with it" || lb_fail "F's rows are left: $(lk_rows F)"
    wait_for 600 lb_is F active && lb_ok "F's restriction stays, active" || lb_fail "F's restriction is $(lb_status F)"
    lk_no_rows F && lb_ok "its passes found nothing of the purged item" || lb_fail "a pass found the purged item"
    lk_has_rows G && lb_ok "G's rows stay ($(lk_rows G))" || lb_fail "G's rows went too"
  }
  kc -n sdh-fhir get configmap "$config" -o jsonpath='{.data.application\.yml}' > "$work/application.yml"
  grep -q "restrictions-kek: $first\$" "$work/application.yml" \
    || { echo "Pipeline $p's transform stage doesn't keep its register under $first: run scripts/sandbox.sh deploy" >&2
         rm -rf "$work"; exit 1; }
  lk_steps || status=1

  say "5. The register moved back, and the settings as they were"
  unset LB_RESTRICTIONS_KEKS
  unforward 18333
  ! kc -n sdh-fhir get "deploy/sdh-control-transform-$p" >/dev/null 2>&1 || lk_gateway_down
  if lk_moved "$first"; then
    lb_ok "nothing is under the second key"
  else
    lk_keys "$first" "$second"
    lk_config "$first" 1m || true
    if wait_for 300 lk_moved "$first" && wait_for 120 lk_kept; then
      lb_ok "every sealed row back under the first key"
    else
      # Its settings and keys left able to open every row: put right, then run deploy.
      lb_fail "$(lk_not_under "$first") sealed rows still under $second, which the stage may still use"
      rm -rf "$work"; say "lockbox-keys-check FAILED"; return 1
    fi
  fi
  lk_keys "$first"
  lk_config "$first" 10m || true
  rm -rf "$work"
  if ((status)); then say "lockbox-keys-check FAILED"; else say "lockbox-keys-check PASSED"; fi
  return "$status"
}

# close_drill_check: the AWS session's purge and close drill, deploy/aws/k8s/pipeline/close-drill.sh, whole, on the
# first pipeline: its accounting periods made 5 minutes long (off the hour, so that a day's own periods aren't
# mixed with them) and maintenance run every 20 seconds meanwhile, by the stages' env Secrets; put back after.
close_drill_check() {
  local p="$GATEWAY_PIPELINE" n x work status=0 s keys
  n="$(ns "$p")"; x="$(prefix "$p")"
  ! kc -n sdh-fhir get "deploy/sdh-control-transform-$p" >/dev/null 2>&1 \
    || { echo "The gateway is up, holding $p's transform stage: run scripts/sandbox.sh gateway-down first" >&2
         exit 1; }
  work="$(mktemp -d)"
  lockbox_helpers
  export SDH_PIPELINE="$p" SDH_POC_STATE="$STATE" SDH_ONEOFF_MEMORY=512Mi
  # shellcheck source=deploy/aws/k8s/pipeline/close-drill.sh
  source "$ROOT/deploy/aws/k8s/pipeline/close-drill.sh"
  lbx_kc() { kc "$@"; }
  cld_send() { push "$p" "$1"; }
  cld_key() { cat "$STATE/keys/$p-accounting-public.pem"; }
  cd_env() {  # <JSON>: into every stage's env Secret; then the stages started again
    for s in landing splitter convert; do kc -n "$n" patch secret "$s-env" --type merge -p "$1" >/dev/null; done
    kc -n sdh-fhir patch secret "transform-$p-env" --type merge -p "$1" >/dev/null
    kc -n "$n" rollout restart deploy/landing deploy/splitter deploy/convert >/dev/null
    kc -n sdh-fhir rollout restart "deploy/transform-$p" >/dev/null
    for s in landing splitter convert; do
      kc -n "$n" rollout status "deploy/$s" --timeout=300s >/dev/null || { lb_fail "$s didn't start again"; return 1; }
    done
    kc -n sdh-fhir rollout status "deploy/transform-$p" --timeout=300s >/dev/null \
      || { lb_fail "transform didn't start again"; return 1; }
  }
  cd_into() { echo $((($(date +%s) + 120) % 300)); }  # seconds into the period, which starts 2 minutes off
  cd_passed() { [[ "$(lb_db "SELECT count(*) FROM transform_$x.stage_item WHERE item_id = '$1' AND passed > 0")" == 1 ]]; }
  cd_steps() {
    local period good bad
    say "The session's purge and close drill on pipeline $p"
    cd_env '{"stringData":{"SDH_ACCOUNTING_ZONE":"+00:02","SDH_ACCOUNTING_LENGTH":"5m","SDH_ACCOUNTING_INTERVAL":"20s","SDH_ACCOUNTING_DEADLINE":"30m","SDH_ACCOUNTING_GRACE":"10m","SDH_ACCOUNTING_STUCK":"20m","SDH_MAINTENANCE_INTERVAL":"20s"}}' \
      || return 1
    # Two documents that pass, each its own bytes, and one that is no document at all.
    python3 -I - "$ROOT" "$work" <<'PY' || { lb_fail "no inputs"; return 1; }
import importlib.util, sys, time
root, out = sys.argv[1:3]
spec = importlib.util.spec_from_file_location("inputs", root + "/deploy/aws/k8s/pipeline/load-inputs.py")
inputs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(inputs)
sample = root + "/connector-core/src/test/resources/ccda/alice-newman-uscdi-v3.xml"
for name in ("good", "last", "after"):
    open(f"{out}/{name}.xml", "w").write(inputs.tagged(inputs.document(sample), f"{name} {time.time()}"))
open(f"{out}/bad.xml", "w").write(f"<!-- close drill {time.time()} --><ClinicalDocument>")
PY
    (($(cd_into) < 45)) || { sleep $((302 - $(cd_into))); }
    period="$(date -u -d "@$(($(date +%s) - $(cd_into)))" +%FT%TZ)"
    say "1. Two documents in the period $period, one of them broken, and the good one purged"
    good="$(cld_arrive "$work/good.xml")" && bad="$(cld_arrive "$work/bad.xml")" || { lb_fail "not landed"; return 1; }
    wait_for 120 cd_passed "$good" || { lb_fail "$good didn't pass transform"; return 1; }
    cld_cmd_purge "$good" && lb_ok "$good purged; $bad fails at split" || { lb_fail "the purge"; return 1; }
    (($(cd_into) < 290)) && [[ "$(date -u -d "@$(($(date +%s) - $(cd_into)))" +%FT%TZ)" == "$period" ]] \
      && lb_ok "within the period" || lb_fail "the period ended before the purge did"
    say "2. The period closed, its report checked, and acknowledged"
    lb_store_up || return 1
    if cld_cmd_close "$period" "$work/close" | tee "$work/close.txt"; then
      grep -q "1 purged by request" "$work/close.txt" && lb_ok "the report says it was purged" \
        || lb_fail "the report doesn't say it was purged"
      grep -q "acknowledged; " "$work/close.txt" && lb_ok "closed with a failure, and acknowledged" \
        || lb_fail "nothing was acknowledged"
    else
      lb_fail "the close"
    fi
    say "3. Landing started after its last item is purged"
    cld_cmd_last "$work/last.xml" "$work/after.xml" && lb_ok "landing goes on" || lb_fail "landing"
  }
  (cd_steps; exit "$status") || status=1
  unforward 18333
  say "Putting the settings back"
  keys="$(printf '"%s":null,' SDH_ACCOUNTING_ZONE SDH_ACCOUNTING_LENGTH SDH_ACCOUNTING_INTERVAL SDH_ACCOUNTING_DEADLINE \
    SDH_ACCOUNTING_GRACE SDH_ACCOUNTING_STUCK SDH_MAINTENANCE_INTERVAL)"
  cd_env "{\"data\":{${keys%,}}}" || status=1
  rm -rf "$work"
  if ((status)); then say "close-drill-check FAILED"; else say "close-drill-check PASSED"; fi
  return "$status"
}

# lockbox_session_check: the AWS session's own tool, deploy/aws/k8s/pipeline/lockbox.sh, tried whole on the first
# pipeline before a paid session uses it (docs/AWS-SESSION-PLAN.md, P3); only where the feed's file is put and how a
# key is named differ. The stage's maintenance runs each minute meanwhile. In order:
#   1. Documents of two patients with many, from a small load of distinct documents (load-inputs.py), to gold.
#   2. Both restricted by the feed; a third person by the CLI, and one withdrawn by it; status, settled, kept.
#   3. The register's tables backed up (T); then a restriction, a withdrawal and an override (control-up).
#   4. The stages stopped and the tables put back to T: restored must say so; restore-check and restore-repair on all
#      four stages, each in a pod of its own, the CLI's rules those of the hipaa profile; restored must then pass.
#   5. The stages back; the register moved to a second key and back (rekeyed).
lockbox_session_check() {
  local p="$GATEWAY_PIPELINE" n x run work status=0 config="transform-$GATEWAY_PIPELINE-config" f i
  n="$(ns "$p")"; x="$(prefix "$p")"; run="$(date -u +%m%d%H%M%S)"
  ! kc -n sdh-fhir get "deploy/sdh-control-transform-$p" >/dev/null 2>&1 \
    || { echo "The gateway is up, holding $p's transform stage: run scripts/sandbox.sh gateway-down first" >&2
         exit 1; }
  work="$(mktemp -d)"
  lockbox_helpers
  export SDH_PIPELINE="$p" SDH_POC_STATE="$STATE" SDH_ONEOFF_MEMORY=1Gi SDH_CONTROL_MEMORY=1Gi \
    SDH_LOCKBOX_WAIT_MIN=10 \
    SDH_LOCKBOX_NEXT_RUN_S=75
  # shellcheck source=deploy/aws/k8s/pipeline/lockbox.sh
  source "$ROOT/deploy/aws/k8s/pipeline/lockbox.sh"
  lbx_kc() { kc "$@"; }
  lbx_put() { lb_put "$1" "$2"; }
  lbx_kek_ref() { echo "$p-$1"; }
  ls_do() {  # <command> <argument>...: one of lockbox.sh's, which must succeed
    if "lbx_cmd_$1" "${@:2}"; then lb_ok "lockbox.sh $1"; else lb_fail "lockbox.sh $1"; return 1; fi
  }
  ls_config() {  # <KEK> <interval>: with the stage held at none meanwhile: a second pod may not fit beside the first
    sed -e "s/restrictions-kek: .*/restrictions-kek: $1/" \
        -e "s/maintenance: { interval: [0-9a-z]* }/maintenance: { interval: $2 }/" \
      "$work/application.yml" > "$work/changed.yml"
    kc -n sdh-fhir create configmap "$config" --from-file=application.yml="$work/changed.yml" \
      --dry-run=client -o yaml | kc apply -f - >/dev/null
    kc -n sdh-fhir annotate "scaledobject/transform-$p" autoscaling.keda.sh/paused-replicas=0 --overwrite >/dev/null
    wait_for 300 transform_held "$p" || lb_fail "transform didn't stop"
    kc -n sdh-fhir annotate "scaledobject/transform-$p" autoscaling.keda.sh/paused-replicas- >/dev/null
    wait_for 300 ls_transform || lb_fail "transform didn't start again"
  }
  ls_stop() {
    for f in "$n splitter" "$n convert" "sdh-fhir transform-$p"; do
      kc -n "${f% *}" annotate "scaledobject/${f#* }" autoscaling.keda.sh/paused-replicas=0 --overwrite >/dev/null
    done
    kc -n "$n" scale deploy/landing --replicas=0 >/dev/null
    wait_for 300 lbx_stopped || lb_fail "the stages didn't stop"
  }
  ls_start() {  # In the order they fit (docs/SANDBOX.md "Memory"): split, convert, landing, transform.
    kc -n "$n" annotate scaledobject/splitter autoscaling.keda.sh/paused-replicas- >/dev/null
    kc -n "$n" annotate scaledobject/convert autoscaling.keda.sh/paused-replicas- >/dev/null
    wait_for 300 lb_convert_ready || lb_fail "convert didn't start again"
    kc -n "$n" scale deploy/landing --replicas=1 >/dev/null
    kc -n "$n" rollout status deploy/landing --timeout=300s >/dev/null || lb_fail "landing didn't start again"
    kc -n sdh-fhir annotate "scaledobject/transform-$p" autoscaling.keda.sh/paused-replicas- >/dev/null
    wait_for 300 ls_transform || lb_fail "transform didn't start again"
  }
  ls_transform() { [[ "$(kc -n sdh-fhir get deploy "transform-$p" -o jsonpath='{.status.readyReplicas}')" -ge 1 ]]; }
  ls_all_ended() {
    [[ "$(lb_db "SELECT count(*) FROM transform_$x.stage_item WHERE done >= 1 AND item_id IN ($items)")" == "$count" ]]
  }

  ls_steps() {
    local items="" count=0 id tables=(-t "transform_$x.sdh_restriction" -t "transform_$x.sdh_restricted_record"
      -t "transform_$x.sdh_restriction_override" -t "transform_$x.sdh_consent_feed"
      -t "transform_$x.sdh_consent_feed_chunk")
    say "The session's lockbox tool on pipeline $p, run $run"
    ls_config "$p-restrictions" 1m
    say "1. Documents of patients with many"
    python3 -I "$ROOT/deploy/aws/k8s/pipeline/load-inputs.py" "$work/load" "session-$run" 20 0 \
      "$TRANSFORMER/transform-stage/target/test-documents/documents" "$ROOT/connector-core/src/test/resources/ccda" 0 1 \
      || { lb_fail "no load"; return 1; }
    ls_do people "$work/load/manifest.json" "$work/people" 4 || return 1
    for i in 0 1; do
      for f in $(grep -lF "extension=\"$(cut -d'|' -f2 "$work/people/$i.id")\"" "$work"/load/c*.xml); do
        id="$(push "$p" "$f" | grep -o '"itemId":"[0-9a-f-]*"' | cut -d'"' -f4)"
        [[ -n "$id" ]] || { lb_fail "a document wasn't landed"; return 1; }
        items+="${items:+,}'$id'"; count=$((count + 1))
      done
    done
    wait_for 900 ls_all_ended && lb_ok "$count documents through transform" \
      || { lb_fail "documents didn't reach gold"; return 1; }

    say "2. The register, by the feed and the CLI"
    lb_store_up || return 1
    ls_do feed "$run-a=$work/people/0.id" "$run-b=$work/people/1.id" || return 1
    ls_do settled 10 || return 1
    [[ "$(lb_db "SELECT count(DISTINCT record_id) FROM transform_$x.sdh_restricted_record
                 WHERE restriction_id = '$(lbx_name "$run-a")'")" -ge 2 ]] \
      && lb_ok "the first patient's restriction holds several records" || lb_fail "it holds too few records"
    ls_do add "$run-c=$work/people/2.id" || return 1
    ls_do withdraw "$run-b" || return 1
    ls_do settled 10; ls_do kept; ls_do status

    say "3. A restore's point, and changes after it"
    infra exec postgres-0 -- pg_dump -U postgres -d sdh -Fc --data-only -f "/tmp/session-$run.dump" "${tables[@]}" \
      || { lb_fail "the register wasn't backed up"; return 1; }
    ls_do feed "$run-d=$work/people/3.id" "$run-c=$work/people/2.id:inactive" || return 1
    ls_do control-up || return 1
    ls_do override "$run-a" || return 1
    ls_do kept; ls_do save "$work/versions"; ls_do overrides
    ls_do control-down

    say "4. The register at the restore's point; each stage checked and repaired"
    ls_stop
    ls_do audit
    lb_db "TRUNCATE transform_$x.sdh_restriction, transform_$x.sdh_restricted_record,
      transform_$x.sdh_restriction_override, transform_$x.sdh_consent_feed, transform_$x.sdh_consent_feed_chunk" \
      >/dev/null
    infra exec postgres-0 -- pg_restore -U postgres -d sdh --data-only --disable-triggers "/tmp/session-$run.dump" \
      || { lb_fail "the register wasn't put back"; return 1; }
    if lbx_cmd_restored "$work/versions" 2>/dev/null; then lb_fail "restored didn't see the changes missing"
    else lb_ok "restored says the changes since T are missing"
    fi
    # The CLI's rules under the hipaa profile, as on AWS: a repair needs its four-eyes waiver and break-glass.
    export SDH_ONEOFF_JAVA=-Dsdh.compliance.profile=hipaa
    ls_do restore-check
    ls_do restore-repair OPS-10 || return 1
    unset SDH_ONEOFF_JAVA
    ls_do restored "$work/versions"
    [[ "$(lb_db "SELECT count(*) FROM transform_$x.sdh_restriction_override WHERE state = 'active'
                 AND restriction_id = '$(lbx_name "$run-a")'")" == 0 ]] \
      && lb_ok "the override given after T isn't in force again" || lb_fail "an override came back in force"
    ls_start

    say "5. The register moved to the second key"
    vault_sh "vault read transit/keys/$p-restrictions-2 >/dev/null 2>&1 \
      || vault write -f transit/keys/$p-restrictions-2 type=aes256-gcm96" >/dev/null
    LB_RESTRICTIONS_KEKS="$p-restrictions $p-restrictions-2" setup_vault
    ls_config "$p-restrictions-2" 1m
    ls_do rekeyed restrictions-2
  }
  kc -n sdh-fhir get configmap "$config" -o jsonpath='{.data.application\.yml}' > "$work/application.yml"
  grep -q "restrictions-kek: $p-restrictions\$" "$work/application.yml" \
    || { echo "Pipeline $p's transform stage doesn't keep its register under $p-restrictions: run scripts/sandbox.sh" \
           "deploy" >&2; rm -rf "$work"; exit 1; }
  ls_steps || status=1

  say "The register back under the first key, and the settings as they were"
  unforward 18333; unforward 18455
  ! kc -n sdh-fhir get "deploy/sdh-control-transform-$p" >/dev/null 2>&1 || lbx_cmd_control-down
  ls_transform || ls_start
  if [[ "$(lb_db "SELECT count(*) FROM transform_$x.sdh_restriction WHERE kek_ref <> '$p-restrictions'")" != 0 ]]; then
    ls_config "$p-restrictions" 1m
    SDH_LOCKBOX_NEXT_RUN_S=1
    ls_do rekeyed restrictions \
      || { echo "Sealed rows are left under $p-restrictions-2, which the stage may still use" >&2; rm -rf "$work"; return 1; }
  fi
  LB_RESTRICTIONS_KEKS="$p-restrictions" setup_vault
  ls_config "$p-restrictions" 10m
  infra exec postgres-0 -- rm -f "/tmp/session-$run.dump"
  rm -rf "$work"
  if ((status)); then say "lockbox-session-check FAILED"; else say "lockbox-session-check PASSED"; fi
  return "$status"
}

# session_alerts_check: the AWS session's alert rules and its three lockbox alerts, seen firing (docs/AWS-SESSION-
# PLAN.md, P4), through alerts.sh and lockbox.sh drill. A second Prometheus in the lgtm pod runs the PoC's own
# settings (deploy/aws/k8s/infra/telemetry.yaml) with the reference rules; it reads the stages' series from the
# pod's first one, and a made-up pipeline's sent to it as the PoC's collector sends them, which tests its labels.
# About 25 minutes: SdhRestrictionResolvingTooLong must hold for 15.
session_alerts_check() {
  local p="$GATEWAY_PIPELINE" x run work status=0 config="transform-$GATEWAY_PIPELINE-config" at=127.0.0.1:19099
  x="$(prefix "$p")"; run="$(date -u +%m%d%H%M%S)"; work="$(mktemp -d)"
  ! kc -n sdh-fhir get "deploy/sdh-control-transform-$p" >/dev/null 2>&1 \
    || { echo "The gateway is up, holding $p's transform stage: run scripts/sandbox.sh gateway-down first" >&2
         exit 1; }
  lockbox_helpers
  export SDH_PIPELINE="$p" SDH_POC_STATE="$STATE" SDH_LOCKBOX_WAIT_MIN=10
  # shellcheck source=deploy/aws/k8s/pipeline/lockbox.sh
  source "$ROOT/deploy/aws/k8s/pipeline/lockbox.sh"
  # shellcheck source=deploy/aws/k8s/infra/alerts.sh
  source "$ROOT/deploy/aws/k8s/infra/alerts.sh"
  lbx_kc() { kc "$@"; }
  lbx_put() { lb_put "$1" "$2"; }
  alr_get() { infra exec statefulset/lgtm -- curl -sSg "http://$at/api/v1/$1"; }
  sa_do() { if "$@"; then lb_ok "${*#*_cmd_}"; else lb_fail "${*#*_cmd_}"; return 1; fi; }
  sa_interval() {
    sed -e "s/maintenance: { interval: [0-9a-z]* }/maintenance: { interval: $1 }/" "$work/application.yml" \
      > "$work/changed.yml"
    kc -n sdh-fhir create configmap "$config" --from-file=application.yml="$work/changed.yml" \
      --dry-run=client -o yaml | kc apply -f - >/dev/null
    kc -n sdh-fhir annotate "scaledobject/transform-$p" autoscaling.keda.sh/paused-replicas=0 --overwrite >/dev/null
    wait_for 300 transform_held "$p" || lb_fail "transform didn't stop"
    kc -n sdh-fhir annotate "scaledobject/transform-$p" autoscaling.keda.sh/paused-replicas- >/dev/null
    wait_for 300 sa_transform || lb_fail "transform didn't start again"
  }
  sa_transform() { [[ "$(kc -n sdh-fhir get deploy "transform-$p" -o jsonpath='{.status.readyReplicas}')" -ge 1 ]]; }
  sa_stop() { infra exec statefulset/lgtm -- sh -c 'kill $(cat /tmp/poc-prometheus/pid) 2>/dev/null
      rm -rf /tmp/poc-prometheus' || true; }
  sa_ready() { infra exec statefulset/lgtm -- curl -sSf "http://$at/-/ready"; }
  sa_label() { alr_get "query?query=sdh_intake_up_ratio" | grep -q '"service_namespace":"made-up"'; }
  sa_steps() {
    say "1. The PoC's Prometheus settings and the reference rules"
    python3 -I - "$ROOT/deploy/aws/k8s/infra/telemetry.yaml" > "$work/prometheus.yml" <<'PY' || return 1
import re, sys
text = open(sys.argv[1]).read()
body = re.search(r"  prometheus\.yml: \|\n((?:    .*\n)+)", text).group(1)
print(re.sub(r"^    ", "", body, flags=re.M).replace("/etc/prometheus-rules/", "/tmp/poc-prometheus/"))
print("remote_read: [{ url: 'http://127.0.0.1:9090/api/v1/read', read_recent: true }]")
PY
    infra exec statefulset/lgtm -- mkdir -p /tmp/poc-prometheus
    infra exec -i statefulset/lgtm -- sh -c 'cat > /tmp/poc-prometheus/config.yml' < "$work/prometheus.yml"
    infra exec -i statefulset/lgtm -- sh -c 'cat > /tmp/poc-prometheus/prometheus-rules.yaml' < "$ALR_RULES"
    infra exec statefulset/lgtm -- sh -c 'cd /tmp/poc-prometheus
      nohup /otel-lgtm/prometheus/prometheus --config.file=config.yml --storage.tsdb.path=data \
        --web.enable-otlp-receiver --web.listen-address='"$at"' > log 2>&1 & echo $! > /tmp/poc-prometheus/pid'
    wait_for 60 sa_ready || { lb_fail "it didn't start"; infra exec statefulset/lgtm -- tail -5 /tmp/poc-prometheus/log
                             return 1; }
    python3 -I -c 'import json, time
value = lambda k, v: {"key": k, "value": {"stringValue": v}}
print(json.dumps({"resourceMetrics": [{"resource": {"attributes": [value("service.name", "landing-connector"),
    value("service.namespace", "made-up"), value("service.instance.id", "x")]}, "scopeMetrics": [{"metrics": [
    {"name": "sdh.intake.up", "unit": "1", "gauge": {"dataPoints": [{"asDouble": 0,
     "timeUnixNano": str(time.time_ns()), "attributes": [value("sdh.intake", "x")]}]}}]}]}]}))' \
      | infra exec -i statefulset/lgtm -- curl -sSf -X POST -H 'Content-Type: application/json' --data-binary @- \
        "http://$at/api/v1/otlp/v1/metrics" >/dev/null || lb_fail "it takes no OTLP metrics"
    wait_for 30 sa_label && lb_ok "a pipeline's name is kept as the label the rules go by" \
      || lb_fail "no service_namespace label"
    wait_for 120 alr_cmd_rules; sa_do alr_cmd_rules || return 1
    sa_do alr_cmd_wait SdhSourceUnreachable 3

    say "2. The register out of reach"
    lb_store_up || return 1
    sa_interval 1m
    sa_do lbx_cmd_drill unreadable || return 1
    sa_do alr_cmd_wait SdhRestrictionsUnavailable 10
    sa_do lbx_cmd_drill-end || return 1

    say "3. A feed file refused, and a restriction kept resolving"
    printf 'urn:oid:2.999|alerts-%s' "$run" > "$work/one.id"
    sa_do lbx_cmd_drill refused
    sa_do lbx_cmd_drill stuck || return 1
    sa_do lbx_cmd_add "alerts-$run=$work/one.id" || return 1
    sa_do alr_cmd_wait SdhConsentFeedRefused 10
    sa_do alr_cmd_wait SdhRestrictionResolvingTooLong 30
    sa_do lbx_cmd_drill-end || return 1
    sa_do lbx_cmd_settled 10
    sa_do lbx_cmd_withdraw "alerts-$run"
    say "The alerts now, and those that fired"
    alr_cmd_firing; alr_cmd_fired 60
  }
  kc -n sdh-fhir get configmap "$config" -o jsonpath='{.data.application\.yml}' > "$work/application.yml"
  sa_stop
  sa_steps || status=1
  lbx_cmd_drill-end || status=1
  [[ "$(lb_db "SELECT count(*) FROM pg_trigger WHERE tgname = 'sdh_drill_stuck'")" == 0 ]] \
    || lb_fail "the drill's trigger is left"
  sa_stop
  unforward 18333
  sa_interval 10m
  rm -rf "$work"
  if ((status)); then say "session-alerts-check FAILED"; else say "session-alerts-check PASSED"; fi
  return "$status"
}

# csv_privacy_check: what a CSV feed's privacy rests on (CSV-PRIVACY.md §9), on the CSV pipeline: a person's
# restriction from the consent feed, matched to their rows landed before it and after it; a row its source blocked; a
# file whose sender added a column; and a row with no patient number. Gold is read as its reader reads it, each row
# by name (LockboxCheck's CHECK_ROWS), and the operator views through the control APIs. Synthetic data only.
csv_privacy_check() {
  local p="$GATEWAY_PIPELINE" n x run work status=0
  n="$(ns "$p")"; x="$(prefix "$p")"
  run="$(date -u +%Y%m%d%H%M%S)"
  kc -n sdh-fhir get "deploy/transform-$p" >/dev/null 2>&1 \
    || { echo "Pipeline $p has no transform stage: run scripts/sandbox.sh deploy first" >&2; exit 1; }
  work="$(mktemp -d)"
  lockbox_helpers
  say "Privacy of a CSV feed on pipeline $p, run $run"
  lb_db "GRANT USAGE ON SCHEMA transform_$x TO restrictions_reader_$x;
         GRANT SELECT ON public.iceberg_tables, public.iceberg_namespace_properties TO gold_reader_$x;" >/dev/null
  kc -n sdh-fhir rollout restart "deploy/transform-$p" >/dev/null
  kc -n sdh-fhir rollout status "deploy/transform-$p" --timeout=600s >/dev/null || lb_fail "transform didn't restart"
  lb_store_up || { rm -rf "$work"; return 1; }

  local header row=",Testperson,Sam,03/04/1980,F,GLU,Glucose,94,mg/dL,02/11/2026 08:15"
  header="$(cat "$STATE/wstl-csv-labels.columns")"
  # R: the restricted person. Each other row is another's.
  printf '%s\n' "$header" "CPR$run$row,,,," "CPA$run$row,,,," > "$work/before.csv"
  printf '%s\n' "$header" "CPR$run$row,,,," "CPB$run$row,,,," > "$work/after.csv"
  printf '%s\n' "$header" "CPX$run$row,,,,NOAUTH" "CPC$run$row,,,," > "$work/blocked.csv"
  # A column added before the labels: the set would read the policy as another column's.
  printf '%s\n' "${header/,confidentiality/,ward,confidentiality}" "CPS$run$row,,,,42CFRPart2," > "$work/shifted.csv"
  # A blank patient number, which isn't empty to the mapping; an empty one; and one that is right.
  printf '%s\n' "$header" " $row,,,," "$row,,,," "CPD$run$row,,,," > "$work/unnamed.csv"
  local -A item
  cp_items() { lb_db "SELECT item_id FROM split_$x.split_item" | LC_ALL=C sort; }
  cp_drop() {  # <name>: the file put in the intake's folder; prints the item split took up for it
    local before id tries=0
    before="$(cp_items)"
    curl -sS --fail --aws-sigv4 "aws:amz:us-east-1:s3" --user "sandbox-admin:$(secret s3-sandbox-admin)" \
      -T "$work/$1.csv" "http://127.0.0.1:18333/$INTAKE_BUCKET/$p/privacy/$1-$run.csv" >/dev/null || return 1
    until id="$(LC_ALL=C comm -13 <(echo "$before") <(cp_items) | head -n 1)"; [[ -n "$id" ]]; do
      (( ++tries < 100 )) || return 1
      sleep 3
    done
    echo "$id"
  }
  cp_ended() {  # <item> <rows>: that many of its rows ended at transform, failures counted
    [[ "$(lb_db "SELECT count(*) FROM transform_$x.stage_item WHERE item_id = '$1' AND done >= $2")" == 1 ]]
  }
  cp_failed() {  # <stage's schema> <item>: its failures, as <seq>:<code>
    lb_db "SELECT string_agg(seq || ':' || error_code, ' ' ORDER BY seq) FROM $1_$x.stage_failure
           WHERE item_id = '$2'"
  }
  cp_matched() {  # <item>: its rows the restriction covers
    lb_db "SELECT string_agg(DISTINCT seq::text, ',') FROM transform_$x.sdh_restricted_record
           WHERE restriction_id = '$(lb_name R)' AND item_id = '$1'"
  }

  say "1. A file with the person's row, then their restriction, then the other files"
  item[before]="$(cp_drop before)" || lb_fail "before.csv wasn't taken up"
  wait_for 600 cp_ended "${item[before]}" 2 || lb_fail "before.csv's rows didn't reach gold"
  echo "urn:oid:2.999.1.1|CPR$run" > "$work/R.id"
  python3 -I "$ROOT/scripts/lockbox-check.py" feed --out "$work/feed-$run.json" "$(lb_name R)=$work/R.id" >/dev/null
  lb_sign "$work/feed-$run.json" "$STATE/keys/$p-consent-signer.pem" "$(secret "consent-signer-passphrase-$p")"
  lb_put "$work/feed-$run.json" "feed-$run.json" && lb_put "$work/feed-$run.json.sig" "feed-$run.json.sig" \
    || lb_fail "the feed's file wasn't written"
  wait_for 600 lb_feed_count taken 1 && lb_ok "the restriction's signed file taken" || lb_fail "the feed wasn't taken"
  local name
  for name in after blocked shifted unnamed; do
    item[$name]="$(cp_drop "$name")" || lb_fail "$name.csv wasn't taken up"
  done
  wait_for 600 cp_ended "${item[after]}" 2 || lb_fail "after.csv's rows didn't reach gold"
  wait_for 600 cp_ended "${item[blocked]}" 2 || lb_fail "blocked.csv's rows didn't reach gold"
  wait_for 600 cp_ended "${item[unnamed]}" 3 || lb_fail "unnamed.csv's rows didn't end at transform"

  say "2. The person's rows, found by the number the set mapped"
  cp_both() { [[ "$(cp_matched "${item[before]}")" == 0 && "$(cp_matched "${item[after]}")" == 0 ]]; }
  if wait_for 900 cp_both; then lb_ok "the rows landed before and after it matched, and neither file's other row"
  else lb_fail "rows matched: before.csv '$(cp_matched "${item[before]}")', after.csv '$(cp_matched "${item[after]}")'"
  fi

  say "3. A changed header, and rows with no patient number"
  local got
  got="$(cp_failed split "${item[shifted]}")"
  [[ "$got" == *:PARSE_CSV_COLUMNS && "$got" != *" "* ]] && lb_ok "the file with a column added refused whole ($got)" \
    || lb_fail "the file with a column added: failures '$got'"
  # The item itself goes on, as an end with no records.
  got="$(lb_db "SELECT count(*) FROM transform_$x.stage_record WHERE item_id = '${item[shifted]}'")"
  [[ "$got" == 0 ]] && lb_ok "none of its rows went past split" || lb_fail "its rows reached transform"
  got="$(cp_failed transform "${item[unnamed]}")"
  [[ "$got" == "0:TRANSFORM_PATIENT_UNIDENTIFIED 1:TRANSFORM_CHECK_FAILED" ]] \
    && lb_ok "the blank number and the empty one failed, the other row passed ($got)" \
    || lb_fail "the rows with no patient number: failures '$got'"

  say "4. The operator views, through the control APIs"
  gateway_up
  local rc=0
  lineage_controls_up && lb_forwards || rc=1
  if ((rc == 0)); then
    python3 -I "$ROOT/scripts/csv-privacy-check.py" --url "https://localhost:18443" \
      --prefix "/pipelines/$p/stages/transform" --ca "$STATE/pki/ca.crt" \
      --key "$STATE/keys/$HARNESS-issuer.pem" --kid "$HARNESS-issuer" \
      --split-url https://localhost:18453 --convert-url https://localhost:18454 \
      --items "{\"before\": \"${item[before]}\", \"after\": \"${item[after]}\", \"blocked\": \"${item[blocked]}\"}" \
      || rc=1
  fi
  ((rc == 0)) || status=1
  unforward 18443 18453 18454
  lineage_controls_down
  gateway_down

  say "5. Gold, as its reader reads it"
  local out want
  out="$(SDH_CHECK_ROWS="${item[before]}/0,${item[before]}/1,${item[after]}/0,${item[after]}/1,${item[blocked]}/0,\
${item[blocked]}/1,${item[unnamed]}/2" gold_check_lockbox "$p")"
  printf '%s\n' "$out" | sed 's/^/     /'
  grep -q "checks failed: 0" <<<"$out" && lb_ok "the gold check passed" || lb_fail "the gold check failed"
  for want in "before 0 held refused the restricted person's row, landed before" \
              "before 1 open whole the other row of its file" \
              "after 0 held refused the restricted person's row, landed after" \
              "after 1 open whole the other row of its file" \
              "blocked 0 open refused the row its source blocked" \
              "blocked 1 open whole the other row of its file" \
              "unnamed 2 open whole the row beside the two with no number"; do
    local which seq held given what
    read -r which seq held given what <<<"$want"
    if grep -q "row ${item[$which]}/$seq: $held, read $given" <<<"$out"; then lb_ok "$what: read $given"
    else lb_fail "$what wasn't read $given"
    fi
  done
  unforward 18333
  rm -rf "$work"
  if ((status)); then say "csv-privacy-check FAILED"; else say "csv-privacy-check PASSED"; fi
  return "$status"
}

# unfindable_check: a C-CDA document whose patient has no identifier, and says why (a nullFlavor), is stored with the
# stage's warning, counted, and SdhPatientsUnfindable's expression gives it (CSV-PRIVACY.md §8), on a C-CDA pipeline.
unfindable_check() {
  local p="$GATEWAY_PIPELINE" x run work status=0 item t=0 seen=0
  x="$(prefix "$p")"
  run="$(date -u +%Y%m%d%H%M%S)"
  work="$(mktemp -d)"
  lockbox_helpers
  say "A C-CDA patient with no identifier on pipeline $p, run $run"
  python3 -I - "$ROOT/connector-core/src/test/resources/ccda/google-synthea-sample1.xml" "$work/doc.xml" "$run" <<'PY'
import pathlib, re, sys
text = pathlib.Path(sys.argv[1]).read_text()
role = re.search(r"<patientRole[^>]*>", text)
found = re.compile(r"<id\s[^>]*/>").search(text, role.end())
text = text[:found.start()] + '<id nullFlavor="UNK"/>' + text[found.end():]
text = re.sub(r'(<ClinicalDocument[^>]*>.*?<id\s[^>]*?extension=")[^"]*(")',
              lambda m: m.group(1) + "unf-" + sys.argv[3] + m.group(2), text, count=1, flags=re.S)
pathlib.Path(sys.argv[2]).write_text(text)
PY
  item="$(push "$p" "$work/doc.xml" | grep -o '"itemId":"[0-9a-f-]*"' | cut -d'"' -f4)"
  [[ -n "$item" ]] || lb_fail "the document wasn't landed"
  wait_for 900 lb_ended "$item" || lb_fail "the document didn't end at transform"
  local failed
  failed="$(lb_db "SELECT count(*) FROM transform_$x.stage_failure WHERE item_id = '$item'")"
  [[ "$failed" == 0 ]] && lb_ok "stored, not failed (${item:0:8})" || lb_fail "it failed at transform"
  pkill -f "port-forward .* 19090:" 2>/dev/null || true
  infra port-forward statefulset/lgtm 19090:9090 >/dev/null 2>&1 &
  until (exec 3<>"/dev/tcp/127.0.0.1/19090") 2>/dev/null; do
    (( ++t < 60 )) || { lb_fail "the forward to Prometheus didn't open"; break; }
    sleep 0.5
  done
  un_fires() {
    curl -sS --get http://127.0.0.1:19090/api/v1/query --data-urlencode 'query=sum by (service_namespace, job)
      (increase(sdh_records_issues_total{sdh_rule="SDH-PATIENT",sdh_severity="warning"}[1h])) > 0' \
      | grep -q '"value"'
  }
  if wait_for 300 un_fires; then lb_ok "SdhPatientsUnfindable's expression gives it"
  else lb_fail "SdhPatientsUnfindable's expression gives nothing"
  fi
  unforward 19090
  rm -rf "$work"
  if ((status)); then say "csv-privacy-check (C-CDA) FAILED"; else say "csv-privacy-check (C-CDA) PASSED"; fi
  return "$status"
}

# gold_check_lockbox <pipeline>: the gold check's lockbox mode as a Job (deploy/sandbox/fhir/gold-check.yaml), with
# the transform stage held at none while it reads (no room beside two transform pods). Prints its lines.
gold_check_lockbox() {
  local p="$1" x work job="gold-check-$1" purged
  x="$(prefix "$p")"
  # The items the transform stage has purged: their messages are still on the topic, their records gone from gold.
  purged=""
  if [[ -n "$(infra exec postgres-0 -- psql -U postgres -d sdh -At -c \
      "SELECT to_regclass('transform_$x.sdh_control_purges')")" ]]; then
    purged="$(infra exec postgres-0 -- psql -U postgres -d sdh -At -c \
      "SELECT string_agg(item_id::text, ',') FROM transform_$x.sdh_control_purges WHERE state = 'done'")"
  fi
  # What the reader may read, which a new cluster hasn't been granted. The stage grants the register's columns when it
  # starts, to the roles that may use its schema by then: so it is restarted, once. The role's member is left as it is:
  # lockbox-check takes it away to try a reader that can't read the register.
  if [[ "$(infra exec postgres-0 -- psql -U postgres -d sdh -At -c \
      "SELECT has_schema_privilege('restrictions_reader_$x', 'transform_$x', 'USAGE')
          AND has_column_privilege('restrictions_reader_$x', 'transform_$x.sdh_restriction_policy', 'id', 'SELECT')
          AND has_table_privilege('gold_reader_$x', 'public.iceberg_tables', 'SELECT')")" != t ]]; then
    infra exec postgres-0 -- psql -U postgres -d sdh -q -v ON_ERROR_STOP=1 -c \
      "GRANT USAGE ON SCHEMA transform_$x TO restrictions_reader_$x;
       GRANT SELECT ON public.iceberg_tables, public.iceberg_namespace_properties TO gold_reader_$x;" >&2 || return 1
    kc -n sdh-fhir rollout restart "deploy/transform-$p" >&2
    kc -n sdh-fhir rollout status "deploy/transform-$p" --timeout=600s >&2 || return 1
  fi
  need_images
  work="$(mktemp -d)"
  (cd "$TRANSFORMER" && ./mvnw -o -q -pl transform-stage test-compile) >&2 || { rm -rf "$work"; return 1; }
  (cd "$TRANSFORMER/transform-stage/target/test-classes" && jar --create --file "$work/gold-check.jar" \
    com/sdh/healthcare/transform/GoldCheck*.class com/sdh/healthcare/transform/GoldReaderExample*.class \
    com/sdh/healthcare/transform/LockboxCheck*.class com/sdh/healthcare/transform/GoldBundles.class)
  vault_public_key "$p-transform-signing" > "$work/transform-signer.pem"
  kc -n sdh-fhir create configmap "$job" --from-file=gold-check.jar="$work/gold-check.jar" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  apply_secret sdh-fhir "$job-keys" --from-file=consumer.pem="$STATE/keys/$p-consumer.pem" \
    --from-file=transform-signer.pem="$work/transform-signer.pem" \
    --from-file=vault-token="$STATE/secrets/vault-token-gold-reader-$p"
  apply_secret sdh-fhir "$job-env" --from-literal=CONSUMER_PASSPHRASE="$(secret "consumer-passphrase-$p")" \
    --from-literal=CATALOG_PASSWORD="$(secret "db-gold-reader-$p")" \
    --from-literal=S3_SECRET_ACCESS_KEY="$(secret "s3-gold-reader-$p")"
  kc -n sdh-fhir annotate "scaledobject/transform-$p" autoscaling.keda.sh/paused-replicas=0 --overwrite >/dev/null
  wait_for 300 transform_held "$p" >&2 || true
  kc -n sdh-fhir delete job "$job" --ignore-not-found --wait=true >/dev/null
  TRANSFORM_IMAGE="$transform_stage" PIPELINE="$p" ICEBERG_PREFIX="$x" KAFKA_BROKERS="$KAFKA_BROKERS" \
    PURGED_ITEMS="$purged" LABEL_FACILITY="${SDH_LABEL_FACILITY:-}" LABEL_SINCE="${SDH_LABEL_SINCE:-}" \
    CHECK_ROWS="${SDH_CHECK_ROWS:-}" \
    envsubst '$TRANSFORM_IMAGE $PIPELINE $ICEBERG_PREFIX $KAFKA_BROKERS $PURGED_ITEMS $LABEL_FACILITY $LABEL_SINCE
              $CHECK_ROWS' \
      < "$DEPLOY/fhir/gold-check.yaml" \
    | kc apply -f - >/dev/null
  # Ended either way: a reader refused everything fails the Job, which a wait for Complete alone outwaits.
  gc_ended() {
    kc -n sdh-fhir get "job/$job" -o jsonpath='{.status.conditions[?(@.status=="True")].type}' 2>/dev/null \
      | grep -qwE 'Complete|Failed'
  }
  wait_for 1800 gc_ended || true
  kc -n sdh-fhir logs "job/$job" 2>/dev/null | grep -oE '^gold-check: .*|[A-Za-z.]+(Exception|Error)\b' || true
  kc -n sdh-fhir annotate "scaledobject/transform-$p" autoscaling.keda.sh/paused-replicas- >/dev/null 2>&1 || true
  rm -rf "$work"
}

# lb_alerts: the reference alert rules' tests with promtool in the lgtm pod (OBSERVABILITY.md §6.3), and their
# expressions against its Prometheus (scripts/alert-rules-check.py), the lockbox's three among them.
lb_alerts() {
  local promtool rc=0 t=0
  promtool="$(infra exec statefulset/lgtm -- sh -c 'command -v promtool || find / -name promtool -type f 2>/dev/null \
    | head -n 1')"
  [[ -n "$promtool" ]] || { echo "  FAIL no promtool in the lgtm pod"; return 1; }
  infra exec -i statefulset/lgtm -- sh -c 'cat > /tmp/prometheus-rules.yaml' \
    < "$ROOT/deploy/reference/prometheus-rules.yaml"
  infra exec -i statefulset/lgtm -- sh -c 'cat > /tmp/prometheus-rules.test.yaml' \
    < "$ROOT/deploy/reference/prometheus-rules.test.yaml"
  if infra exec statefulset/lgtm -- sh -c "cd /tmp && $promtool test rules prometheus-rules.test.yaml" \
      >/dev/null; then
    echo "  ok   promtool test rules: every alert's tests pass"
  else echo "  FAIL promtool test rules"; rc=1
  fi
  # The pod's port: the lgtm Service names Grafana's and OTLP's only.
  pkill -f "port-forward .* 19090:" 2>/dev/null || true
  infra port-forward statefulset/lgtm 19090:9090 >/dev/null 2>&1 &
  until (exec 3<>"/dev/tcp/127.0.0.1/19090") 2>/dev/null; do
    (( ++t < 60 )) || { echo "  FAIL the forward to Prometheus didn't open"; return 1; }
    sleep 0.5
  done
  python3 -I "$ROOT/scripts/alert-rules-check.py" http://127.0.0.1:19090 --pipeline "$GATEWAY_PIPELINE" \
    | grep -iE "restriction|consent|failed|error" | sed 's/^/     /' || true
  python3 -I "$ROOT/scripts/alert-rules-check.py" http://127.0.0.1:19090 --pipeline "$GATEWAY_PIPELINE" >/dev/null \
    && echo "  ok   every rule's expression evaluates" || { echo "  FAIL a rule's expression"; rc=1; }
  # SdhConsentFeedRefused's expression over the files this run refused: the alert fires (the sandbox's Prometheus
  # holds no rules; its expression is asked). The other two are promtool's: one needs the stage's register down,
  # the other a restriction resolving for 35 minutes.
  local firing t2=0 query
  query='sum by (sdh_outcome) (increase(sdh_consent_feed_files_total{sdh_outcome!="taken"}[1h])) > 0'
  until firing="$(curl -sS --data-urlencode "query=$query" http://127.0.0.1:19090/api/v1/query \
      | python3 -I -c 'import json, sys
print(len(json.load(sys.stdin)["data"]["result"]))' 2>/dev/null)" && [[ "${firing:-0}" -ge 1 ]]; do
    (( ++t2 < 20 )) || break
    sleep 15
  done
  [[ "${firing:-0}" -ge 1 ]] && echo "  ok   SdhConsentFeedRefused fires on the refused files ($firing outcomes)" \
    || { echo "  FAIL SdhConsentFeedRefused doesn't fire"; rc=1; }
  pkill -f "port-forward .* 19090:" 2>/dev/null || true
  return "$rc"
}

# node_loss_check [count]: no loss when a worker node is lost mid-load (SOAK-TESTS.md §5, "No loss across all of
# it"). count copies of the sample documents (scale-demo's, each an item and a record of its own) are pushed to the
# first demo pipeline; once the transform stage has stored a quarter of them, the worker VM a transform pod runs on
# is destroyed (virsh destroy: no shutdown, as a host failing), taking whatever else it runs (a Kafka broker among
# them), then started again (minikube node start). Every item pushed must then end at split, convert and transform
# exactly once, each item's records all done at transform, none twice; the .fhir topic's growth is shown beside the
# records stored (a redelivered message is a reader's to drop by its record ID). What is counted is what landing
# acknowledged, by item ID: the pusher runs in the producer pod, which the lost node may take with it (2026-12-22: it
# did, and 84 of 300 were never sent), so pushes not made are shown, not counted lost. Item counts only.
node_loss_check() {
  local p="${PIPELINES%% *}" count="${1:-${SDH_LOSS_COUNT:-300}}" n x run since status=0 samples=() file
  local node pusher before after
  n="$(ns "$p")"; x="$(prefix "$p")"
  run="$(date -u +%Y%m%dT%H%M%SZ)"
  for file in "$ROOT"/connector-core/src/test/resources/ccda/*.xml; do samples+=("$(basename "$file")"); done
  nl_db() { infra exec postgres-0 -- psql -U postgres -d sdh -At -c "$1"; }
  nl_fail() { echo "  FAIL $*"; status=1; }
  nl_ok() { echo "  ok   $*"; }
  since="$(nl_db "SELECT now()")"
  before="$(topic_count "$p.fhir")"
  nl_split() { nl_db "SELECT count(*) FROM split_$x.split_item WHERE updated_at >= '$since'"; }
  nl_split_ended() { nl_db "SELECT count(*) FROM split_$x.split_item WHERE ended_at >= '$since'"; }
  nl_converted() { nl_db "SELECT count(*) FROM convert_$x.stage_item WHERE expected IS NOT NULL
                          AND done >= expected AND item_id IN (SELECT item_id FROM convert_$x.stage_record
                          WHERE stored_at >= '$since')"; }
  nl_stored() { nl_db "SELECT count(*) FROM transform_$x.stage_record WHERE stored_at >= '$since'"; }
  nl_transformed() { nl_db "SELECT count(*) FROM transform_$x.stage_item WHERE expected IS NOT NULL
                            AND done >= expected AND item_id IN (SELECT item_id FROM transform_$x.stage_record
                            WHERE stored_at >= '$since')"; }
  # The items landing acknowledged, from the pushes' answers.
  nl_acked() { grep -o '"itemId":"[0-9a-f-]*"' "$STATE/node-loss-$run.push" | cut -d'"' -f4 | sort -u; }
  nl_in() { nl_acked | sed "s/.*/'&'/" | paste -sd, -; }
  nl_ended() {
    local ids
    ids="$(nl_in)"
    [[ -n "$ids" ]] || { echo 0; return; }
    nl_db "SELECT count(*) FROM transform_$x.stage_item WHERE expected IS NOT NULL AND done >= expected
           AND item_id IN ($ids)"
  }
  nl_all() { [[ "$(nl_ended)" -ge "$(nl_acked | wc -l)" ]]; }
  nl_quarter() { [[ "$(nl_stored)" -ge $((count / 4)) ]]; }

  say "Losing a worker node while $count documents go through $p (run $run)"
  local url="https://landing.$n.svc:8443/intakes/$p/items"
  (cd "$ROOT/connector-core/src/test/resources/ccda" && tar -c "${samples[@]}") \
    | kc -n sdh-producers exec -i deploy/producer -- sh -c '
        d="$(mktemp -d)"; tar -x -C "$d"; set -- "$d"/*.xml; i=0
        while [ "$i" -lt "'"$count"'" ]; do
          for f in "$@"; do
            [ "$i" -lt "'"$count"'" ] || break
            i=$((i + 1))
            sed "s#</ClinicalDocument>#<!-- sandbox node-loss '"$run"' $i --></ClinicalDocument>#" "$f" \
              | curl -sS --fail --retry 20 --retry-all-errors --retry-delay 3 \
              --cacert /etc/producer/ca.crt --cert /etc/producer/tls.crt --key /etc/producer/tls.key \
              -H "Content-Type: application/octet-stream" --data-binary @- "'"$url"'" || echo "push $i failed"
            echo
          done
        done
        rm -rf "$d"' > "$STATE/node-loss-$run.push" 2>&1 &
  pusher=$!
  wait_for 1200 nl_quarter || nl_fail "a quarter of the documents weren't stored in 20 minutes"
  # A worker the transform stage runs on, never the control plane (Postgres, Vault, the registry).
  node="$(kc -n sdh-fhir get pods -l "app=transform-$p" -o jsonpath='{.items[*].spec.nodeName}' | tr ' ' '\n' \
    | grep -v "^$PROFILE\$" | head -n 1)"
  [[ -n "$node" ]] || node="$PROFILE-m03"
  virsh -c qemu:///system destroy "$node" >/dev/null || nl_fail "node $node wasn't destroyed"
  nl_ok "node $node destroyed with $(nl_stored) of $count stored"
  sleep 60
  minikube -p "$PROFILE" node start "$node" >/dev/null 2>&1 || nl_fail "node $node didn't start again"
  kc wait node "$node" --for=condition=Ready --timeout=600s >/dev/null || nl_fail "node $node isn't ready"
  nl_ok "node $node started again"
  wait "$pusher" || true
  local unpushed
  unpushed="$(grep -c "push .* failed" "$STATE/node-loss-$run.push" || true)"
  [[ "$unpushed" == 0 ]] || nl_fail "$unpushed pushes failed (see $STATE/node-loss-$run.push)"
  local acked
  acked="$(nl_acked | wc -l)"
  if [[ "$acked" -lt "$count" ]]; then
    nl_ok "landing acknowledged $acked of $count pushes ($((count - acked)) not made: the pusher's node was lost)"
  else nl_ok "landing acknowledged all $acked pushes"
  fi
  ((acked >= count / 4)) || nl_fail "too few pushes acknowledged to show anything ($acked)"
  if wait_for 2400 nl_all; then nl_ok "every item acknowledged ended at transform: $(nl_ended) of $acked"
  else nl_fail "ended at transform: $(nl_ended) of the $acked acknowledged in 40 minutes"
  fi
  local landed split_ended converted twice
  landed="$(nl_split)"; split_ended="$(nl_split_ended)"; converted="$(nl_converted)"
  # Landing may hold an item whose answer the lost node took: every item landed must end, and none acknowledged
  # be missing.
  ((landed >= acked)) && nl_ok "landed: $landed, every one acknowledged among them" \
    || nl_fail "landed: $landed, fewer than the $acked acknowledged"
  [[ "$split_ended" == "$landed" ]] && nl_ok "split ended each landed item: $split_ended" \
    || nl_fail "split ended: $split_ended of $landed"
  [[ "$converted" == "$landed" ]] && nl_ok "convert done with each: $converted" \
    || nl_fail "convert done: $converted of $landed"
  [[ "$(nl_transformed)" == "$landed" ]] && nl_ok "transform done with each: $landed" \
    || nl_fail "transform done: $(nl_transformed) of $landed"
  twice="$(nl_db "SELECT count(*) FROM (SELECT item_id, seq FROM transform_$x.stage_record
                  WHERE stored_at >= '$since' GROUP BY item_id, seq HAVING count(*) > 1) t")"
  [[ "$twice" == 0 ]] && nl_ok "no record stored twice" || nl_fail "records stored twice: $twice"
  after="$(topic_count "$p.fhir")"
  nl_ok "messages on $p.fhir: $((after - before)) for $(nl_stored) records stored"
  rm -f "$STATE/node-loss-$run.push"
  if ((status)); then say "node-loss-check FAILED"; else say "node-loss-check PASSED"; fi
  return "$status"
}

# recent_check: every check of the features built since 2026-12-20, and their recovery (SOAK-TESTS.md §5), in
# order on the demo pipeline, then the harness's sandbox level, each one's result in one report
# ($STATE/recent-check-<time>.txt) and on the terminal. A check that fails doesn't stop the others.
#   1. lockbox-check (the feed, a kill at transform, the operator views, overrides, the reader's gold check, the
#      alert rules, the register restored and repaired);
#   2. labels-check, once a transform pod is up again;
#   3. node-loss-check (a worker node destroyed mid-load; nothing lost or twice);
#   4. gateway-up, access-log-check and accounting-check (with the documents of 3 in gold), gateway-down;
#   5. scripts/harness.sh sandbox, all scenarios (the phase 1 features).
recent_check() {
  local report="$STATE/recent-check-$(date -u +%Y%m%dT%H%M%SZ).txt" failed=0 name started
  rc_run() {  # <name> <command>...: runs one, its result in the report
    started=$SECONDS; name="$1"; shift
    # In a subshell: a check exits on a missing prerequisite, which would end this one too.
    if ( "$@" ); then echo "PASSED  $name ($(( (SECONDS - started) / 60 )) min)" >> "$report"
    else echo "FAILED  $name ($(( (SECONDS - started) / 60 )) min)" >> "$report"; failed=1
    fi
  }
  rc_stages_up() {  # each stage with a pod ready again: a check before held some at none
    local ns
    ns="$(ns "$GATEWAY_PIPELINE")"
    [[ "$(kc -n "$ns" get deploy splitter -o jsonpath='{.status.readyReplicas}')" -ge 1 \
      && "$(kc -n "$ns" get deploy convert -o jsonpath='{.status.readyReplicas}')" -ge 1 \
      && "$(kc -n "$ns" get deploy landing -o jsonpath='{.status.readyReplicas}')" -ge 1 \
      && "$(kc -n sdh-fhir get deploy "transform-$GATEWAY_PIPELINE" -o jsonpath='{.status.readyReplicas}')" -ge 1 ]]
  }
  echo "recent-check $(date -u +%FT%TZ), pipeline $GATEWAY_PIPELINE" > "$report"
  rc_run lockbox-check lockbox_check
  rc_run lockbox-keys-check lockbox_keys_check
  wait_for 600 rc_stages_up || echo "FAILED  the stages didn't all come back after lockbox-check" >> "$report"
  rc_run labels-check labels_check
  wait_for 600 rc_stages_up || echo "FAILED  the stages didn't all come back after labels-check" >> "$report"
  rc_run node-loss-check node_loss_check
  wait_for 900 rc_stages_up || echo "FAILED  the stages didn't all come back after node-loss-check" >> "$report"
  gateway_up
  rc_run access-log-check access_log_check
  rc_run accounting-check accounting_check
  gateway_down
  rc_run "harness sandbox level" "$ROOT/scripts/harness.sh" sandbox
  say "recent-check: $report"
  cat "$report"
  return "$failed"
}

# split_kill_check: a split pod killed part way through an item (SIGKILL: deleted with no grace), which the kill
# checks of 2026-11-18 didn't catch: they stopped pods between items. An item of 1,000 small documents is pushed to
# the first demo pipeline; once split's registry shows it SPLITTING, every split pod is deleted with no grace. The
# item must then be taken up again from its checkpoint (STAGES.md §10) and end with each of its 1,000 records at
# convert exactly once: none lost, none twice, and not noted as a copy. Item IDs and counts only.
split_kill_check() {
  local p="$GATEWAY_PIPELINE" n x work id state="" pending="" tries=0 status=0 i rows
  n="$(ns "$p")"; x="$(prefix "$p")"
  work="$(mktemp -d)"
  sk_db() { infra exec postgres-0 -- psql -U postgres -d sdh -At -F'|' -c "$1"; }
  { echo "<documents><!-- split-kill-check $(date -u +%Y%m%dT%H%M%S%N) -->"
    for (( i = 0; i < 1000; i++ )); do
      echo "<ClinicalDocument xmlns=\"urn:hl7-org:v3\"><id root=\"2.16.840.1.113883.19.5\" extension=\"$i\"/></ClinicalDocument>"
    done
    echo '</documents>'; } > "$work/big.xml"
  say "Killing $p's split pods while an item of 1,000 documents is part split"
  id="$(push "$p" "$work/big.xml" | grep -o '"itemId":"[0-9a-f-]*"' | cut -d'"' -f4)"
  rm -rf "$work"
  [[ -n "$id" ]] || { echo "  FAIL the item wasn't landed"; return 1; }
  # Every 0.2 s, for up to 5 minutes, until split has started on it.
  while (( tries++ < 1500 )); do
    IFS='|' read -r state pending <<<"$(sk_db "SELECT state, pending IS NOT NULL FROM split_$x.split_item
      WHERE item_id = '$id'")"
    [[ "$state" == SPLITTING || "$state" == COMPLETED || "$state" == FAILED ]] && break
    sleep 0.2
  done
  if [[ "$state" != SPLITTING ]]; then
    echo "  FAIL split was never caught part way through the item (state ${state:-none})"; return 1
  fi
  kc -n "$n" delete pod -l app=splitter --grace-period=0 --force --wait=false >/dev/null 2>&1
  rows="$(sk_db "SELECT count(*) FROM convert_$x.stage_record WHERE item_id = '$id'")"
  echo "  ok   the split pods killed with the item SPLITTING (a batch being committed: $pending; records at convert" \
    "then: $rows)"
  tries=0
  until [[ "$(sk_db "SELECT state FROM split_$x.split_item WHERE item_id = '$id'")" == COMPLETED ]]; do
    (( ++tries < 120 )) || { echo "  FAIL split didn't end the item in 10 minutes after the kill"; return 1; }
    sleep 5
  done
  echo "  ok   split took the item up again and ended it"
  tries=0
  until [[ "$(sk_db "SELECT count(*) FROM convert_$x.stage_item WHERE item_id = '$id' AND expected IS NOT NULL
      AND done >= expected")" == 1 ]]; do
    (( ++tries < 120 )) || { echo "  FAIL convert didn't end the item in 10 minutes"; status=1; break; }
    sleep 5
  done
  IFS='|' read -r expected done all distinct <<<"$(sk_db "SELECT i.expected, i.done, (SELECT count(*) FROM
    convert_$x.stage_record r WHERE r.item_id = i.item_id), (SELECT count(DISTINCT record_id) FROM
    convert_$x.stage_record r WHERE r.item_id = i.item_id) FROM convert_$x.stage_item i WHERE i.item_id = '$id'")"
  if [[ "$expected" == 1000 && "$all" == 1000 && "$distinct" == 1000 ]]
  then echo "  ok   convert: 1,000 expected, $done ended, 1,000 records, each once"
  else echo "  FAIL convert: expected $expected, ended $done, records $all ($distinct distinct)"; status=1
  fi
  rows="$(sk_db "SELECT count(*) FROM split_$x.split_copy WHERE item_id = '$id'")"
  [[ "$rows" == 0 ]] && echo "  ok   not noted as a copy" || { echo "  FAIL noted as a copy ($rows)"; status=1; }
  say "split-kill-check: $([[ "$status" == 0 ]] && echo "all passed" || echo FAILED) (item $id)"
  return "$status"
}

# key_overlap_check: KEYS.md §5's replacement of an inbox key pair with an overlap (DESIGN.md (gj)), on the first
# demo pipeline's convert stage, which nothing had tried on a cluster. With convert held at none, two documents are
# pushed, so split seals their records to convert's old inbox key and they wait in the broker. A new key pair is made
# (convert-<p>-inbox-2); convert is restarted with it as its inbox and the old one under sdh.crypto.keys.overlap,
# for an hour (step 3), and must open the waiting records with the old key: keys.overlap_started and
# keys.previous_key_read audited, nothing refused (stage.message_rejected), both items converted and ended at
# transform. Then split is moved to the new key (step 4) and a third document goes through under it. Last, the old
# settings are put back, split first, and a fourth document goes through without an overlap. Item IDs only.
key_overlap_check() {
  local p="$GATEWAY_PIPELINE" n x work status=0 tries ids="" id doc until since old_sha new_sha passed
  n="$(ns "$p")"; x="$(prefix "$p")"
  work="$(mktemp -d)"
  ko_ok() { echo "  ok   $1"; }
  ko_bad() { echo "  FAIL $1"; status=1; }
  ko_converted() {  # <item ID>...: how many of them convert ended, every record
    infra exec postgres-0 -- psql -U postgres -d sdh -At -c "SELECT count(*) FROM convert_$x.stage_item
      WHERE item_id IN ($(printf "'%s'," "$@" | sed 's/,$//')) AND expected IS NOT NULL AND done >= expected"
  }
  ko_transformed() {
    infra exec postgres-0 -- psql -U postgres -d sdh -At -c "SELECT count(*) FROM transform_$x.stage_item
      WHERE item_id IN ($(printf "'%s'," "$@" | sed 's/,$//')) AND expected IS NOT NULL AND done >= expected"
  }
  ko_wait_count() {  # <function> <want> <seconds> <item ID>...
    local f="$1" want="$2" limit="$3" t=0; shift 3
    until [[ "$("$f" "$@")" == "$want" ]]; do (( (t += 5) < limit )) || return 1; sleep 5; done
  }
  ko_push_one() {  # <sample>: its item ID
    sed -E "s#</ClinicalDocument>#<!-- key-overlap-check $(date -u +%s%N) --></ClinicalDocument>#" \
      "$ROOT/connector-core/src/test/resources/ccda/$1.xml" > "$work/doc.xml"
    push "$p" "$work/doc.xml" | grep -o '"itemId":"[0-9a-f-]*"' | cut -d'"' -f4
  }
  ko_convert_logs() { kc -n "$n" logs -l app=convert --tail=-1 --since-time="$since" --prefix 2>/dev/null; }
  ko_patch_data() {  # <secret> <key>=<file>...: sets those keys
    local secret="$1" json="{" sep=""; shift
    for pair in "$@"; do json+="$sep\"${pair%%=*}\":\"$(base64 -w0 < "${pair#*=}")\""; sep=","; done
    kc -n "$n" patch secret "$secret" --type merge -p "{\"data\":$json}}" >/dev/null
  }
  ko_restart() {  # <app>: its pods replaced, and running again
    kc -n "$n" rollout restart "deploy/$1" >/dev/null && kc -n "$n" rollout status "deploy/$1" --timeout=300s >/dev/null
  }

  say "Key overlap on $p's convert inbox key (KEYS.md §5)"
  for object in configmap/convert-config configmap/splitter-config secret/convert-keys secret/convert-env \
      secret/splitter-keys; do
    kc -n "$n" get "$object" -o json | python3 -I -c 'import json, sys
o = json.load(sys.stdin)
for k in ("resourceVersion", "uid", "creationTimestamp", "managedFields", "annotations"):
    o["metadata"].pop(k, None)
json.dump(o, sys.stdout)' > "$work/${object/\//-}.json"
  done
  ko_restore() {
    say "Putting $p's convert inbox key back: split first, then convert"
    kc -n "$n" replace -f "$work/configmap-splitter-config.json" >/dev/null
    kc -n "$n" replace -f "$work/secret-splitter-keys.json" >/dev/null
    ko_restart splitter || true
    kc -n "$n" replace -f "$work/configmap-convert-config.json" >/dev/null
    kc -n "$n" replace -f "$work/secret-convert-keys.json" >/dev/null
    kc -n "$n" replace -f "$work/secret-convert-env.json" >/dev/null
    kc -n "$n" annotate scaledobject/convert autoscaling.keda.sh/paused-replicas- >/dev/null 2>&1 || true
    ko_restart convert || true
  }
  # On return, and on an exit: set -e ends the script at a failed command (a push that can't reach landing), which a
  # RETURN trap doesn't see, and convert was then left held (2026-12-20).
  trap 'ko_restore; rm -rf "$work"; trap - RETURN EXIT' RETURN EXIT

  echo ">> Records sealed to the old key, waiting while convert is held"
  kc -n "$n" annotate scaledobject/convert autoscaling.keda.sh/paused-replicas=0 --overwrite >/dev/null
  tries=0
  until [[ -z "$(kc -n "$n" get pods -l app=convert -o name)" ]]; do
    (( ++tries < 60 )) || { ko_bad "convert's pods didn't stop"; return 1; }; sleep 5
  done
  for doc in alice-newman-uscdi-v3 myra-jones-v7; do
    id="$(ko_push_one "$doc")"; [[ -n "$id" ]] && ids+=" $id"
  done
  read -ra ids <<<"$ids"
  (( ${#ids[@]} == 2 )) || { ko_bad "the two documents weren't landed"; return 1; }
  tries=0
  until [[ "$(infra exec postgres-0 -- psql -U postgres -d sdh -At -c "SELECT count(*) FROM split_$x.split_item
      WHERE item_id IN ('${ids[0]}', '${ids[1]}') AND state = 'COMPLETED'")" == 2 ]]; do
    (( ++tries < 60 )) || { ko_bad "split didn't split the two items"; return 1; }; sleep 5
  done
  ko_ok "two items split while convert is held, their records sealed to convert-$p-inbox: ${ids[*]}"

  echo ">> Convert restarted with a new inbox key, the old one in an overlap for an hour (step 3)"
  ec_key "$STATE/keys/$p-convert-inbox-2" "$(secret "convert-inbox-2-passphrase-$p")"
  old_sha="$(fingerprint "$STATE/keys/$p-convert-inbox-public.pem")"
  new_sha="$(fingerprint "$STATE/keys/$p-convert-inbox-2-public.pem")"
  until="$(date -u -d '+1 hour' +%Y-%m-%dT%H:%M:%SZ)"
  kc -n "$n" get configmap convert-config -o jsonpath='{.data.application\.yml}' > "$work/convert.yml"
  python3 -I - "$work/convert.yml" "$p" "$old_sha" "$new_sha" "$until" <<'PY'
import re, sys
path, p, old, new, until = sys.argv[1:]
s = open(path).read()
assert s.count(f"kid: convert-{p}-inbox,") == 1 and s.count(old) == 1, "convert's inbox settings not as expected"
s = s.replace(f"kid: convert-{p}-inbox,", f"kid: convert-{p}-inbox-2,").replace(old, new)
line = re.search(r"\n( *)landing-signer: [^\n]*\n", s)
s = s[:line.end()] + (f'{line.group(1)}overlap: {{ until: "{until}", inbox: {{ kid: convert-{p}-inbox,'
                      f' pem: /run/secrets/inbox-old.pem }} }}\n') + s[line.end():]
open(path, "w").write(s)
PY
  kc -n "$n" create configmap convert-config --from-file=application.yml="$work/convert.yml" --dry-run=client \
    -o yaml | kc apply -f - >/dev/null
  ko_patch_data convert-keys "inbox.pem=$STATE/keys/$p-convert-inbox-2.pem" \
    "inbox-public.pem=$STATE/keys/$p-convert-inbox-2-public.pem" "inbox-old.pem=$STATE/keys/$p-convert-inbox.pem"
  printf '%s' "$(secret "convert-inbox-2-passphrase-$p")" > "$work/new-pass"
  printf '%s' "$(secret "convert-inbox-passphrase-$p")" > "$work/old-pass"
  ko_patch_data convert-env "SDH_CRYPTO_KEYS_INBOX_PASSPHRASE=$work/new-pass" \
    "SDH_CRYPTO_KEYS_OVERLAP_INBOX_PASSPHRASE=$work/old-pass"
  since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  kc -n "$n" annotate scaledobject/convert autoscaling.keda.sh/paused-replicas- >/dev/null
  if ko_wait_count ko_converted 2 600 "${ids[@]}"; then ko_ok "convert opened both items' records and ended them"
  else ko_bad "convert didn't end the two items in 10 minutes"; fi
  ko_convert_logs > "$work/convert.log"
  grep -q 'keys.overlap_started' "$work/convert.log" && ko_ok "keys.overlap_started audited" \
    || ko_bad "no keys.overlap_started in convert's logs"
  grep -q 'keys.previous_key_read' "$work/convert.log" && ko_ok "keys.previous_key_read audited: records opened with the old key" \
    || ko_bad "no keys.previous_key_read in convert's logs"
  grep -q 'stage.message_rejected' "$work/convert.log" && ko_bad "convert refused a message (stage.message_rejected)" \
    || ko_ok "nothing refused"
  if ko_wait_count ko_transformed 2 600 "${ids[@]}"; then ko_ok "both items ended at transform"
  else ko_bad "the two items didn't end at transform in 10 minutes"; fi

  echo ">> Split moved to the new key (step 4); a third document under it"
  kc -n "$n" get configmap splitter-config -o jsonpath='{.data.application\.yml}' > "$work/splitter.yml"
  python3 -I - "$work/splitter.yml" "$p" "$old_sha" "$new_sha" <<'PY'
import sys
path, p, old, new = sys.argv[1:]
s = open(path).read()
assert s.count(f"recipient: {{ kid: convert-{p}-inbox,") == 1 and s.count(old) == 1, "split's recipient not as expected"
open(path, "w").write(s.replace(f"recipient: {{ kid: convert-{p}-inbox,", f"recipient: {{ kid: convert-{p}-inbox-2,")
                      .replace(old, new))
PY
  kc -n "$n" create configmap splitter-config --from-file=application.yml="$work/splitter.yml" --dry-run=client \
    -o yaml | kc apply -f - >/dev/null
  ko_patch_data splitter-keys "recipient.pem=$STATE/keys/$p-convert-inbox-2-public.pem"
  ko_restart splitter || ko_bad "split didn't restart"
  since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  id="$(ko_push_one alice-newman-uscdi-v3)"
  if [[ -n "$id" ]] && ko_wait_count ko_converted 1 600 "$id"; then ko_ok "a third item, sealed to the new key, converted ($id)"
  else ko_bad "the third item wasn't converted in 10 minutes"; fi
  ko_convert_logs > "$work/convert.log"
  grep -q 'stage.message_rejected' "$work/convert.log" && ko_bad "convert refused a message under the new key" \
    || ko_ok "nothing refused"

  trap - RETURN EXIT
  ko_restore
  echo ">> The old settings back, no overlap; a fourth document"
  since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  id="$(ko_push_one alice-newman-uscdi-v3)"
  if [[ -n "$id" ]] && ko_wait_count ko_converted 1 600 "$id"; then ko_ok "a fourth item converted under the old key again ($id)"
  else ko_bad "the fourth item wasn't converted in 10 minutes"; fi
  ko_convert_logs > "$work/convert.log"
  grep -q 'keys.overlap_started' "$work/convert.log" && ko_bad "convert still has an overlap" || ko_ok "no overlap left"
  rm -rf "$work"
  passed=$([[ "$status" == 0 ]] && echo "all passed" || echo "FAILED")
  say "key-overlap-check: $passed"
  return "$status"
}

# accounting_check: pipeline accounting on the gateway pipeline as a whole (scripts/accounting-check.py), which the
# control harness's accounting scenario can't show, its pipeline having no transform stage: today's period counted
# and balanced by landing, split, convert, transform and gold; point F, with scripts/fhir-loader.py standing in for
# the buyer's FHIR loader on the transform stage's mtls control API with the sdh-fhir-loader client certificate
# (accounting.deliver alone); the periods past their deadline closed; and a drill at the transform stage. Needs the
# gateway up, and documents taken to gold before it (gateway-up holds the transform stage at none): run `check`
# first. The period is the day the pipeline's latest item landed, read from its UUIDv7 item ID. Waits up to 20
# minutes for the landing, split and convert stages' scheduled counts (sdh.accounting.interval, 15 minutes).
accounting_check() {
  local p="$GATEWAY_PIPELINE" svc node nodeport port=18446 forward latest landed status=0 tries=0
  local mtls="sdh-control-transform-$GATEWAY_PIPELINE-mtls"
  svc="$(kc -n envoy-gateway-system get svc -l gateway.envoyproxy.io/owning-gateway-name=sdh-control \
    -o jsonpath='{.items[0].metadata.name}')"
  [[ -n "$svc" ]] || { echo "No gateway: run scripts/sandbox.sh check, then gateway-up" >&2; exit 1; }
  nodeport="$(kc -n envoy-gateway-system get svc "$svc" -o jsonpath='{.spec.ports[?(@.port==9443)].nodePort}')"
  node="$(kc -n envoy-gateway-system get pods -l gateway.envoyproxy.io/owning-gateway-name=sdh-control \
    -o jsonpath='{.items[0].status.hostIP}')"
  [[ -n "$nodeport" && -n "$node" ]] || { echo "The gateway has no node port for 9443" >&2; exit 1; }
  [[ -f "$STATE/pki/control-clients/sdh-fhir-loader.crt" ]] || {
    echo "No loader certificate: gateway-up made the clients' CA before sdh-fhir-loader was added; run gateway-up again" >&2
    exit 1; }
  latest="$(infra exec postgres-0 -- psql -U postgres -d sdh -At -c \
    "SELECT max(item_id::text) FROM split_$(prefix "$p").split_item")"
  [[ -n "$latest" ]] || { echo "Nothing has landed on $p: run scripts/sandbox.sh check first" >&2; exit 1; }
  landed="$(python3 -I -c 'import datetime, sys
ms = int(sys.argv[1].replace("-", "")[:12], 16)
print(datetime.datetime.fromtimestamp(ms / 1000, datetime.timezone.utc).isoformat().replace("+00:00", "Z"))' "$latest")"
  say "Accounting on $p, the period its latest item landed in ($latest, $landed)"
  forward="kubectl.* port-forward svc/$svc $port:443"
  pkill -f "$forward" 2>/dev/null || true
  kc -n envoy-gateway-system port-forward "svc/$svc" "$port:443" >/dev/null 2>&1 &
  until (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; do
    (( ++tries < 60 )) || { echo "The forward on port $port didn't open" >&2; pkill -f "$forward"; return 1; }
    sleep 0.5
  done
  python3 -I "$ROOT/scripts/accounting-check.py" --url "https://localhost:$port" \
    --prefix "/pipelines/$p/stages/transform" --ca "$STATE/pki/ca.crt" \
    --key "$STATE/keys/$HARNESS-issuer.pem" --kid "$HARNESS-issuer" \
    --mtls-url "https://$node:$nodeport" --mtls-name "$mtls.sdh-fhir.svc" \
    --loader-cert "$STATE/pki/control-clients/sdh-fhir-loader.crt" \
    --loader-key "$STATE/pki/control-clients/sdh-fhir-loader.key" --landed "$landed" || status=$?
  pkill -f "$forward" 2>/dev/null || true
  return "$status"
}

# control_env <Deployment> <kubectl set env argument>: sets or unsets a setting of the transform stage's control API
# in sdh-fhir, stopping its pod first: a rolling restart would need room for a second 1,536 MiB pod beside the first,
# which the sandbox hasn't once the debug checks' control APIs are up (docs/SANDBOX.md "Memory"). Prints the
# scheduler's events if the new pod doesn't start.
control_env() {
  local control="$1" setting="$2"
  kc -n sdh-fhir scale "deploy/$control" --replicas=0 >/dev/null
  kc -n sdh-fhir wait --for=delete pod -l "app=$control" --timeout=120s >/dev/null 2>&1 || true
  kc -n sdh-fhir set env "deploy/$control" "$setting" >/dev/null
  kc -n sdh-fhir scale "deploy/$control" --replicas=1 >/dev/null
  if ! kc -n sdh-fhir rollout status "deploy/$control" --timeout=300s >/dev/null; then
    kc -n sdh-fhir describe pod -l "app=$control" | sed -n '/^Events:/,$p'
    return 1
  fi
}

# gateway_check: tries the control API through the gateway (scripts/control-gateway-check.py), from a
# port-forward to the gateway's Service.
gateway_check() {
  local svc port=18443 forward status=0
  svc="$(kc -n envoy-gateway-system get svc -l gateway.envoyproxy.io/owning-gateway-name=sdh-control \
    -o jsonpath='{.items[0].metadata.name}')"
  [[ -n "$svc" ]] || { echo "No gateway: run scripts/sandbox.sh gateway-up" >&2; exit 1; }
  kc -n envoy-gateway-system port-forward "svc/$svc" "$port:443" >/dev/null 2>&1 &
  forward=$!
  sleep 3
  python3 -I "$ROOT/scripts/control-gateway-check.py" --url "https://localhost:$port" \
    --pipeline "$GATEWAY_PIPELINE" --ca "$STATE/pki/ca.crt" --key "$STATE/keys/$HARNESS-issuer.pem" \
    --kid "$HARNESS-issuer" || status=$?
  killtree "$forward" || true
  gateway_push_check || status=1
  gateway_mtls_check || status=1
  # The gateway logs no token (§2.2): its access log has the paths and statuses only.
  if kc -n envoy-gateway-system logs -l gateway.envoyproxy.io/owning-gateway-name=sdh-control -c envoy \
       --tail=-1 2>/dev/null | grep -qE 'Bearer|eyJ[A-Za-z0-9_-]{10,}\.'; then
    echo "  FAIL the gateway's log holds a token"; status=1
  else
    echo "  ok   the gateway's log holds no token"
  fi
  return "$status"
}

# gateway_push_check: a synthetic C-CDA pushed through the gateway's passthrough listener, as a producer outside
# the cluster would (deploy/reference/perimeter/push-gateway.yaml): the landing node's own certificate comes back
# (the gateway ends no TLS), the producer's certificate is checked by the landing node (a push without one is
# refused), a name the route doesn't hold reaches nothing, and the push is landed with a receipt.
gateway_push_check() {
  local svc p="$GATEWAY_PIPELINE" host port=18444 forward="" status=0 sample served code
  host="landing.$(ns "$p").svc"
  svc="$(kc -n envoy-gateway-system get svc -l gateway.envoyproxy.io/owning-gateway-name=sdh-control \
    -o jsonpath='{.items[0].metadata.name}')"
  # kubectl's port-forward ends after a connection the gateway resets, so each probe gets a forward of its own.
  push_forward() {
    [[ -n "$forward" ]] && { killtree "$forward"; wait "$forward" 2>/dev/null; }
    kc -n envoy-gateway-system port-forward "svc/$svc" "$port:8443" >/dev/null 2>&1 &
    forward=$!
    sleep 3
  }
  echo "Pushing through the gateway's passthrough listener as $host"
  push_forward
  served="$(openssl s_client -connect "localhost:$port" -servername "$host" </dev/null 2>/dev/null \
    | openssl x509 -noout -fingerprint -sha256 2>/dev/null || true)"
  local own
  own="$(openssl x509 -noout -fingerprint -sha256 -in "$STATE/pki/landing-$p.crt")"
  if [[ -n "$served" && "$served" == "$own" ]]
  then echo "  ok   the certificate served is the landing node's own: TLS passes through"
  else echo "  FAIL the certificate served isn't the landing node's"; status=1
  fi
  push_forward
  sample="$(ls "$ROOT"/connector-core/src/test/resources/ccda/*.xml | head -n 1)"
  code="$(curl -s -o /dev/null -w '%{http_code}' --resolve "$host:$port:127.0.0.1" --cacert "$STATE/pki/ca.crt" \
    -H "Content-Type: application/octet-stream" --data-binary "@$sample" "https://$host:$port/intakes/$p/items" \
    2>/dev/null || true)"
  if [[ "$code" != 202 ]]
  then echo "  ok   a push without a client certificate is refused by the landing node (${code:-no answer})"
  else echo "  FAIL a push without a client certificate was landed"; status=1
  fi
  push_forward
  code="$(curl -s -o /dev/null -w '%{http_code}' --resolve "other.example.invalid:$port:127.0.0.1" -k \
    "https://other.example.invalid:$port/intakes/$p/items" 2>/dev/null || true)"
  if [[ "$code" == 000 || -z "$code" ]]
  then echo "  ok   a name the route doesn't hold reaches nothing"
  else echo "  FAIL another name reached something ($code)"; status=1
  fi
  local receipt
  push_forward
  receipt="$(curl -sS --fail-with-body --resolve "$host:$port:127.0.0.1" --cacert "$STATE/pki/ca.crt" \
    --cert "$STATE/pki/producer.crt" --key "$STATE/pki/producer.key" -H "Content-Type: application/octet-stream" \
    --data-binary "@$sample" "https://$host:$port/intakes/$p/items" 2>&1 || true)"
  if [[ "$receipt" == *'"itemId"'* ]]
  then echo "  ok   a producer's push through the gateway is landed, with a receipt"
  else echo "  FAIL the producer's push wasn't landed: ${receipt:0:200}"; status=1
  fi
  killtree "$forward" || true
  unset -f push_forward
  return "$status"
}

# gateway_mtls_check: the stage's two control APIs tried side by side through the gateway, as control-modes-check
# tries the harness's split stage's (scripts/control-modes-check.py): the token one through the HTTPS listener's
# route, the mtls one through the passthrough listener by its Service's name, so that the client's certificate
# reaches the pod and its own certificate comes back. The passthrough listener is reached at the gateway's node
# port, not a port-forward, which the first refused handshake would end, on the node its Envoy pod runs on: Envoy
# Gateway's Service keeps external traffic to the node it reached (externalTrafficPolicy: Local).
gateway_mtls_check() {
  local p="$GATEWAY_PIPELINE" svc node nodeport port=18445 status=0 served own forward
  local mtls="sdh-control-transform-$GATEWAY_PIPELINE-mtls"
  svc="$(kc -n envoy-gateway-system get svc -l gateway.envoyproxy.io/owning-gateway-name=sdh-control \
    -o jsonpath='{.items[0].metadata.name}')"
  nodeport="$(kc -n envoy-gateway-system get svc "$svc" -o jsonpath='{.spec.ports[?(@.port==9443)].nodePort}')"
  node="$(kc -n envoy-gateway-system get pods -l gateway.envoyproxy.io/owning-gateway-name=sdh-control \
    -o jsonpath='{.items[0].status.hostIP}')"
  [[ -n "$nodeport" && -n "$node" ]] || { echo "  FAIL the gateway has no node port for 9443"; return 1; }
  echo "The transform stage's mtls control API through the gateway's passthrough listener as $mtls.sdh-fhir.svc"
  served="$(openssl s_client -connect "$node:$nodeport" -servername "$mtls.sdh-fhir.svc" </dev/null 2>/dev/null \
    | openssl x509 -noout -fingerprint -sha256 2>/dev/null || true)"
  own="$(openssl x509 -noout -fingerprint -sha256 -in "$STATE/pki/$mtls.crt")"
  if [[ -n "$served" && "$served" == "$own" ]]
  then echo "  ok   the certificate served is the control pod's own: TLS passes through"
  else echo "  FAIL the certificate served isn't the control pod's"; status=1
  fi
  # A forward is a kubectl under minikube's wrapper, which killing the wrapper leaves running: ended by its command
  # line, before and after.
  forward="kubectl.* port-forward svc/$svc $port:443"
  pkill -f "$forward" 2>/dev/null || true
  kc -n envoy-gateway-system port-forward "svc/$svc" "$port:443" >/dev/null 2>&1 &
  local tries=0
  until (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; do
    (( ++tries < 60 )) || { echo "  FAIL the forward on port $port didn't open"; pkill -f "$forward"; return 1; }
    sleep 0.5
  done
  python3 -I "$ROOT/scripts/control-modes-check.py" check --mtls "https://$node:$nodeport" \
    --mtls-name "$mtls.sdh-fhir.svc" --jwt "https://localhost:$port/pipelines/$p/stages/transform" \
    --server-ca "$STATE/pki/ca.crt" --clients "$STATE/pki/control-clients" \
    --other-cert "$STATE/pki/producer.crt" --other-key "$STATE/pki/producer.key" \
    --key "$STATE/keys/$HARNESS-issuer.pem" --kid "$HARNESS-issuer" || status=$?
  pkill -f "$forward" 2>/dev/null || true
  if kc -n sdh-fhir logs "deploy/$mtls" --tail=-1 2>/dev/null | grep -qE 'Bearer|eyJ[A-Za-z0-9_-]{10,}\.|PRIVATE KEY'
  then echo "  FAIL the mtls pod's log holds a token or a key"; status=1
  else echo "  ok   the mtls pod's log holds no token or key"
  fi
  return "$status"
}

# gateway_down: removes the gateway, Envoy Gateway and the control API it served, and lets the transform stage
# scale again.
gateway_down() {
  local p="$GATEWAY_PIPELINE" control="sdh-control-transform-$GATEWAY_PIPELINE" manifest
  local mtls="sdh-control-transform-$GATEWAY_PIPELINE-mtls"
  start_cluster
  PIPELINE="$p" envsubst '$PIPELINE' < "$DEPLOY/gateway/control-transform-mtls.yaml" \
    | kc delete --ignore-not-found -f - >/dev/null
  kc -n sdh-fhir delete --ignore-not-found deploy/"$mtls" svc/"$mtls" networkpolicy/"$mtls" configmap/"$mtls" \
    secret/"$mtls-tls" secret/"$mtls-clients" >/dev/null
  PIPELINE="$p" envsubst '$PIPELINE' < "$DEPLOY/gateway/control-transform.yaml" \
    | kc delete --ignore-not-found -f - >/dev/null
  PIPELINE="$p" envsubst '$PIPELINE' < "$DEPLOY/gateway/push.yaml" | kc delete --ignore-not-found -f - >/dev/null
  kc -n sdh-fhir delete --ignore-not-found deploy/"$control" svc/"$control" networkpolicy/"$control" \
    configmap/"$control" secret/"$control-tls" configmap/sdh-control-ca >/dev/null
  K8S_NS=sdh-fhir envsubst '$K8S_NS' < "$DEPLOY/harness/issuer.yaml" | kc delete --ignore-not-found -f - >/dev/null
  kc -n sdh-fhir delete --ignore-not-found configmap/jwks >/dev/null
  kc delete --ignore-not-found -f "$DEPLOY/gateway/gateway.yaml" >/dev/null 2>&1 || true
  manifest="$(gateway_manifest)"
  kc delete --ignore-not-found -f "$manifest" >/dev/null 2>&1 || true
  kc -n sdh-fhir annotate "scaledobject/transform-$p" autoscaling.keda.sh/paused-replicas- >/dev/null 2>&1 || true
  say "Gateway removed; pipeline $p's transform stage scales again"
}

# demo_scaled <pipeline>: the demo pipeline's ScaledObjects, as "<namespace> <name>", those that exist.
demo_scaled() {
  local n so
  n="$(ns "$1")"
  for so in "$n splitter" "$n convert" "sdh-fhir transform-$1"; do
    kc -n "${so% *}" get "scaledobject/${so#* }" >/dev/null 2>&1 && echo "$so"
  done
  return 0
}

# hold_demo: stops the demo pipelines, so the harness's fits in memory (docs/SANDBOX.md "Memory"): the landing
# node scaled to none, and KEDA told to hold each stage at none. Their items wait in Kafka and the registries.
hold_demo() {
  local p so
  for p in $PIPELINES; do
    kc get ns "$(ns "$p")" >/dev/null 2>&1 || continue
    say "Stopping pipeline $p while the harness runs"
    kc -n "$(ns "$p")" scale deploy/landing --replicas=0 >/dev/null 2>&1 || true
    while read -r so; do
      [[ -n "$so" ]] || continue
      kc -n "${so% *}" annotate "scaledobject/${so#* }" autoscaling.keda.sh/paused-replicas=0 --overwrite \
        >/dev/null
    done < <(demo_scaled "$p")
    wait_for 300 demo_stopped "$p" || { echo "Pipeline $p's pods didn't stop" >&2; exit 1; }
  done
}

# hold_others: the demo pipelines deployed but not named in SDH_PIPELINES (the C-CDA pipeline while the CSV
# pipeline runs, and the other way round) held at none, as hold_demo holds them: one demo pipeline is all the
# memory has room for (docs/SANDBOX.md "Memory"). Each held one's namespace is marked sdh/held, and deploying it
# again starts it (release_held). Their items wait in Kafka and the registries.
hold_others() {
  local n p so
  for n in $(kc get deploy -A --field-selector metadata.name=landing \
      -o jsonpath='{range .items[*]}{.metadata.namespace}{"\n"}{end}' | sort -u); do
    p="${n#sdh-}"
    [[ "$p" != "$HARNESS" && " $PIPELINES " != *" $p "* ]] || continue
    [[ -z "$(kc get ns "$n" -o jsonpath='{.metadata.annotations.sdh/held}')" ]] || continue
    say "Holding pipeline $p at none while $PIPELINES runs"
    kc annotate ns "$n" sdh/held=other-pipeline --overwrite >/dev/null
    kc -n "$n" scale deploy/landing --replicas=0 >/dev/null 2>&1 || true
    while read -r so; do
      [[ -n "$so" ]] || continue
      kc -n "${so% *}" annotate "scaledobject/${so#* }" autoscaling.keda.sh/paused-replicas=0 --overwrite \
        >/dev/null
    done < <(demo_scaled "$p")
    wait_for 300 demo_stopped "$p" || { echo "Pipeline $p's pods didn't stop" >&2; exit 1; }
  done
}

# release_held <pipeline>: started again if hold_others held it.
release_held() {
  local n so
  n="$(ns "$1")"
  [[ -n "$(kc get ns "$n" -o jsonpath='{.metadata.annotations.sdh/held}' 2>/dev/null)" ]] || return 0
  while read -r so; do
    [[ -n "$so" ]] || continue
    kc -n "${so% *}" annotate "scaledobject/${so#* }" autoscaling.keda.sh/paused-replicas- >/dev/null 2>&1 || true
  done < <(demo_scaled "$1")
  kc -n "$n" scale deploy/landing --replicas=1 >/dev/null 2>&1 || true
  kc annotate ns "$n" sdh/held- >/dev/null
  say "  pipeline $1 started again, held since another ran"
}

# demo_stopped <pipeline>: none of its pods left.
demo_stopped() {
  [[ -z "$(kc -n "$(ns "$1")" get pods -l 'app in (landing,splitter,convert)' -o name)" \
    && -z "$(kc -n sdh-fhir get pods -l "app=transform-$1" -o name)" ]]
}

# release_demo: the demo pipelines started again, as they were.
release_demo() {
  local p so
  for p in $PIPELINES; do
    kc get ns "$(ns "$p")" >/dev/null 2>&1 || continue
    while read -r so; do
      [[ -n "$so" ]] || continue
      kc -n "${so% *}" annotate "scaledobject/${so#* }" autoscaling.keda.sh/paused-replicas- >/dev/null 2>&1 || true
    done < <(demo_scaled "$p")
    kc -n "$(ns "$p")" scale deploy/landing --replicas=1 >/dev/null 2>&1 || true
    say "Pipeline $p started again"
  done
  place_demo
}

# stages_unplaced: the demo stages' pods the scheduler has no room for.
stages_unplaced() {
  local p
  for p in $PIPELINES; do
    kc -n "$(ns "$p")" get pods -l 'app in (landing,splitter,convert)' -o \
      jsonpath='{range .items[*]}{.metadata.name} {.status.conditions[?(@.type=="PodScheduled")].reason}{"\n"}{end}' \
      2>/dev/null | grep -w Unschedulable || true
  done
}

stages_placed() { [[ -z "$(stages_unplaced)" ]]; }

# place_demo: after the demo's pods come back together, the collector and the producer, which outlived them, may
# sit on the worker the convert pod needs (they are never beside it; the split pod never is either), leaving it
# Pending (2026-12-20). If a stage's pod still has no room after a while, both are stopped until the stages are
# placed, then started again where room is left.
place_demo() {
  local deadline=$((SECONDS + 90))
  until stages_placed; do
    if ((SECONDS >= deadline)); then
      say "A demo stage has no room: moving the collector and the producer until the stages are placed"
      infra scale deploy/otel-collector --replicas=0 >/dev/null
      kc -n sdh-producers scale deploy/producer --replicas=0 >/dev/null
      wait_for 300 stages_placed \
        || echo "A demo stage still has no room: $(stages_unplaced)" >&2
      infra scale deploy/otel-collector --replicas=1 >/dev/null
      kc -n sdh-producers scale deploy/producer --replicas=1 >/dev/null
      return 0
    fi
    sleep 10
  done
}

# harness_sql <database> <sql>: runs it in the database as postgres.
harness_sql() {
  printf '%s\n' "$2" | infra exec -i postgres-0 -- env PGPASSWORD="" psql -q -v ON_ERROR_STOP=1 -U postgres -d "$1"
}

# harness_store: the harness pipeline's database and buckets, made anew (harness_clean removes them): the
# database for its stages' roles, as sdh is for the demo's (setup_database), the buckets empty.
harness_store() {
  local db
  db="$(pipeline_database "$HARNESS")"
  harness_sql postgres "SELECT 'CREATE DATABASE $db' WHERE NOT EXISTS
      (SELECT FROM pg_database WHERE datname = '$db')\\gexec
    GRANT CREATE ON DATABASE $db TO sdh_catalog;" >/dev/null
  harness_sql "$db" "GRANT ALL ON SCHEMA public TO sdh_catalog;" >/dev/null
  make_bucket "$(pipeline_bucket "$HARNESS" bronze)"
  make_bucket "$(pipeline_bucket "$HARNESS" silver)"
  make_bucket "$(pipeline_bucket "$HARNESS" audit)"
}

harness_up() {
  start_cluster
  start_services
  need_images
  if kc get ns "$(ns "$HARNESS")" >/dev/null 2>&1; then
    say "The harness pipeline is there from an earlier run: removing it first"
    harness_clean
  fi
  hold_demo
  say "Harness pipeline $HARNESS"
  PIPELINES="$HARNESS" setup_topics
  harness_store
  # The landing node's lease, control and audit tables, in a schema of its own (the others are in the stages'
  # registries).
  harness_sql "$(pipeline_database "$HARNESS")" \
    "CREATE SCHEMA IF NOT EXISTS landing_$(prefix "$HARNESS") AUTHORIZATION sdh_catalog;" >/dev/null
  harness_issuer
  deploy_producer
  deploy_pipeline "$HARNESS"
  kc -n sdh-producers rollout status deploy/producer --timeout=300s >/dev/null
}

# harness_clean: deletes the harness pipeline and everything it stored: its namespace, its database, its topics
# and groups, and its buckets, every object version in them. Its Vault keys are kept (they can't be deleted;
# harness-up uses them again). Synthetic data only. What it stored in sdh and the shared buckets before it had a
# database and buckets of its own (2026-11-24) is removed too.
harness_clean() {
  local n x
  n="$(ns "$HARNESS")"; x="$(prefix "$HARNESS")"
  kc delete ns "$n" --ignore-not-found --wait=true --timeout=300s >/dev/null
  harness_sql postgres "DROP DATABASE IF EXISTS $(pipeline_database "$HARNESS") WITH (FORCE);" >/dev/null
  harness_sql sdh "SET client_min_messages TO warning;
    DROP SCHEMA IF EXISTS landing_$x, split_$x, convert_$x CASCADE;
    DO \$\$ BEGIN
      IF to_regclass('public.sdh_lease') IS NOT NULL THEN
        DELETE FROM public.sdh_lease WHERE name LIKE '%split-$HARNESS%' OR name LIKE '%convert-$HARNESS%';
      END IF;
      IF to_regclass('public.iceberg_tables') IS NOT NULL THEN
        DELETE FROM public.iceberg_tables WHERE table_namespace IN ('$x', '${x}_landing');
      END IF;
      IF to_regclass('public.iceberg_namespace_properties') IS NOT NULL THEN
        DELETE FROM public.iceberg_namespace_properties WHERE namespace IN ('$x', '${x}_landing');
      END IF;
    END \$\$;" >/dev/null
  infra exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --if-exists \
    --topic "$HARNESS\\..*" >/dev/null
  local group
  for group in "splitter-$HARNESS" "convert-$HARNESS"; do
    infra exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --delete \
      --group "$group" >/dev/null 2>&1 || true
  done
  infra exec statefulset/seaweedfs -- sh -c "printf '%s\n' 'fs.rm -r /buckets/sdh-bronze/warehouse/${x}_landing' \
    'fs.rm -r /buckets/sdh-silver/warehouse/$x' \
    's3.bucket.delete -name $(pipeline_bucket "$HARNESS" bronze)' \
    's3.bucket.delete -name $(pipeline_bucket "$HARNESS" silver)' \
    's3.bucket.delete -name $(pipeline_bucket "$HARNESS" audit)' | weed shell -master=localhost:9333" \
    >/dev/null 2>&1 || true
}

harness_down() {
  start_cluster
  say "Removing the harness pipeline and what it stored"
  harness_clean
  release_demo
}

# --- Using it --------------------------------------------------------------------------------------------------

# push <pipeline> <file>...: each file as an item, from the producer pod; prints each receipt.
push() {
  local p="$1"; shift
  local n file
  n="$(ns "$p")"
  for file in "$@"; do
    kc -n sdh-producers exec -i deploy/producer -- curl -sS --fail-with-body --cacert /etc/producer/ca.crt \
      --cert /etc/producer/tls.crt --key /etc/producer/tls.key -H "Content-Type: application/octet-stream" \
      --data-binary @- "https://landing.$n.svc:8443/intakes/$p/items" < "$file"
    echo
  done
}

# audited <namespace> <app> <event pattern>: how many times the app's pods, all of them, have logged an audit
# event since they started.
audited() {
  kc -n "$1" logs -l "app=$2" --tail=-1 --max-log-requests=10 2>/dev/null | grep -cE "(^|[] ])$3( |$)" || true
}

# topic_count <topic>: messages on a topic.
topic_count() {
  infra exec kafka-0 -- /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$1" \
    2>/dev/null | awk -F: '{sum += $3} END {print sum + 0}'
}

check() {
  local p="${PIPELINES%% *}" n samples=() file
  n="$(ns "$p")"
  [[ "$(pipeline_kind "$p")" == ccda ]] || { echo "check pushes C-CDA: $p takes CSV files (labels-check feeds" \
    "it)" >&2; exit 2; }
  for file in "$ROOT"/connector-core/src/test/resources/ccda/*.xml; do
    samples+=("$file")
  done
  local landed_before split_before records_before fhir_before split_done converted prefix
  prefix="$(prefix "$p")"
  db() { infra exec postgres-0 -- psql -U postgres -d sdh -At -c "$1"; }
  landed_before="$(topic_count "$p.landed")"
  split_before="$(topic_count "$p.split")"
  records_before="$(topic_count "$p.records")"
  fhir_before="$(topic_count "$p.fhir")"
  split_done="$(audited "$n" splitter "item\.completed")"
  converted="$(audited "$n" convert "stage\.item_completed")"
  say "Pushing ${#samples[@]} synthetic and de-identified C-CDA documents to $p"
  local pushed ids
  pushed="$(push "$p" "${samples[@]}")"
  sed 's/^/   /' <<<"$pushed"
  ids="$(grep -o '"itemId":"[0-9a-f-]*"' <<<"$pushed" | cut -d'"' -f4 | sed "s/.*/'&'/" | paste -sd,)"
  # The pushed items whose every record has ended at the transform stage, from its registry: mapped to a bundle
  # or kept in the fail store. An item with a failure stays open until an operator settles it (STAGES.md §15.6),
  # so completion isn't waited for. The pods' logs would miss a pod scaled away.
  local ended_sql="FROM transform_$prefix.stage_item WHERE item_id IN (${ids:-NULL}) AND expected IS NOT NULL
    AND NOT upstream_open AND done >= expected"
  transformed() { db "SELECT count(*) $ended_sql"; }
  transformed_all() { [[ "$(transformed)" -ge ${#samples[@]} ]]; }
  done_by() { [[ "$(audited "$n" "$1" "$2")" -ge $(($3 + ${#samples[@]})) ]]; }
  local failures=0
  if wait_for 300 done_by splitter "item\.completed" "$split_done"; then
    say "  all ${#samples[@]} split (item.completed)"
  else
    say "  FAIL: not all split"; failures=1
  fi
  if wait_for 300 done_by convert "stage\.item_completed" "$converted"; then
    say "  all ${#samples[@]} converted (stage.item_completed)"
  else
    say "  FAIL: not all converted"; failures=1
  fi
  if wait_for 300 transformed_all; then
    local counts expected done failed
    counts="$(db "SELECT coalesce(sum(expected), 0), coalesce(sum(done), 0), coalesce(sum(failed), 0)
      $ended_sql")"
    IFS='|' read -r expected done failed <<<"$counts"
    if ((expected > 0 && done == expected)); then
      say "  all ${#samples[@]} transformed (every record ended): $expected records, $((done - failed)) mapped to" \
        "a FHIR bundle in gold, $failed kept as they came in the fail store"
    else
      say "  FAIL: $done of $expected records ended at the transform stage"; failures=1
    fi
  else
    say "  FAIL: not all transformed ($(transformed) of ${#samples[@]} with every record ended)"; failures=1
  fi
  say "  item.landed messages: $(($(topic_count "$p.landed") - landed_before)) more on $p.landed"
  say "  split stage messages: $(($(topic_count "$p.split") - split_before)) more on $p.split"
  say "  convert stage messages: $(($(topic_count "$p.records") - records_before)) more on $p.records"
  say "  transform stage messages: $(($(topic_count "$p.fhir") - fhir_before)) more on $p.fhir"
  local pod where
  for where in "$n" "sdh-fhir -l app=transform-$p"; do
    # shellcheck disable=SC2086
    for pod in $(kc -n $where get pods -o name); do
      if kc -n "${where%% *}" logs "$pod" --all-containers 2>/dev/null \
          | grep -qE "ClinicalDocument|Newman|\.xml"; then
        say "  FAIL: $pod's log holds document content or a filename"; failures=1
      fi
    done
  done
  return "$failures"
}

# scale_demo [count]: pushes count copies of the sample documents, each made an item and a record of its own by a
# numbered comment before its root element's end tag (the content is otherwise the same: a comment before the
# root is outside the record, so its copies would share a record ID, the key its messages are partitioned by),
# and follows KEDA scaling the transform stage out to share them, and back. The split and convert stages are held
# to one pod each here (docs/SANDBOX.md "Memory"). What is done is counted in the stages' registries, so a pod
# scaled away still counts; how the work was shared is from the transform stage's records (who stored each).
scale_demo() {
  local p="${PIPELINES%% *}" count="${1:-300}" n run prefix samples=()
  [[ "$count" =~ ^[0-9]+$ && "$count" -gt 0 ]] || { echo "usage: $0 scale-demo [count]" >&2; exit 2; }
  n="$(ns "$p")"
  prefix="$(prefix "$p")"
  run="$(date -u +%Y%m%dT%H%M%SZ)"
  local file
  for file in "$ROOT"/connector-core/src/test/resources/ccda/*.xml; do
    samples+=("$(basename "$file")")
  done
  db() { infra exec postgres-0 -- psql -U postgres -d sdh -At -c "$1"; }
  local since
  since="$(db "SELECT now()")"
  split_done() { db "SELECT count(*) FROM split_$prefix.split_item WHERE ended_at >= '$since'"; }
  converted() { db "SELECT count(*) FROM convert_$prefix.stage_item WHERE completed_at >= '$since'"; }
  # Items whose every record has ended at the transform stage, mapped or failed: one with a failure stays open
  # until an operator settles it (STAGES.md §15.6), so completion isn't waited for.
  transformed() { db "SELECT count(*) FROM transform_$prefix.stage_item i WHERE i.expected IS NOT NULL
      AND NOT i.upstream_open AND i.done >= i.expected AND i.item_id IN (SELECT item_id
      FROM transform_$prefix.stage_record WHERE stored_at >= '$since')"; }
  # Pods ready, not only asked for: one with no room to run doesn't count.
  replicas() { kc -n sdh-fhir get deploy "transform-$p" -o jsonpath='{.status.readyReplicas}'; }

  say "Pushing $count copies of ${#samples[@]} sample C-CDA documents to $p (run $run), one at a time"
  local url="https://landing.$n.svc:8443/intakes/$p/items"
  (cd "$ROOT/connector-core/src/test/resources/ccda" && tar -c "${samples[@]}") \
    | kc -n sdh-producers exec -i deploy/producer -- sh -c '
        d="$(mktemp -d)"; tar -x -C "$d"; set -- "$d"/*.xml; i=0
        while [ "$i" -lt "'"$count"'" ]; do
          for f in "$@"; do
            [ "$i" -lt "'"$count"'" ] || break
            i=$((i + 1))
            sed "s#</ClinicalDocument>#<!-- sandbox scale-demo '"$run"' $i --></ClinicalDocument>#" "$f" \
              | curl -sS --fail -o /dev/null \
              --cacert /etc/producer/ca.crt --cert /etc/producer/tls.crt --key /etc/producer/tls.key \
              -H "Content-Type: application/octet-stream" --data-binary @- "'"$url"'" || echo "push $i failed"
          done
        done
        rm -rf "$d"' &
  local pusher=$!

  local started=$SECONDS most=0 split_now=0 convert_now=0 transform_now=0 t
  while ((SECONDS - started < 1800)); do
    sleep 15
    split_now="$(split_done)"
    convert_now="$(converted)"
    transform_now="$(transformed)"
    t="$(replicas)"; t="${t:-0}"; ((t > most)) && most=$t
    say "  $((SECONDS - started))s: split $split_now/$count, converted $convert_now/$count, transformed" \
      "$transform_now/$count on $t pod(s)"
    ((transform_now >= count)) && break
  done
  wait "$pusher" || true

  local failures=0 worked again
  say "  transform stage: up to $most pods; records each stored (from its registry):"
  db "SELECT split_part(owner, '/', 1), count(*) FROM transform_$prefix.stage_record WHERE stored_at >= '$since'
      GROUP BY 1 ORDER BY 1" | while IFS='|' read -r pod did; do say "    $pod: $did"; done
  worked="$(db "SELECT count(DISTINCT split_part(owner, '/', 1)) FROM transform_$prefix.stage_record
      WHERE stored_at >= '$since'")"
  again="$(db "SELECT count(*) FROM transform_$prefix.stage_record WHERE stored_at >= '$since' AND attempts > 1")"
  ((again == 0)) || say "  $again record(s) mapped on a second claim: their first pod stopped holding them"
  if ((transform_now < count)); then
    say "  FAIL: $split_now split, $convert_now converted and $transform_now transformed of $count in 30 minutes"
    failures=1
  fi
  if ((most < 2 || worked < 2)); then
    say "  FAIL: the transform stage didn't scale out (its backlog may not have passed 5 records)"; failures=1
  fi
  ((failures)) || say "  The transform stage scaled out and shared the work. KEDA scales it back to one pod" \
    "about two minutes after its backlog is gone (scripts/sandbox.sh status)."
  return "$failures"
}

status() {
  kc get nodes -o wide
  echo
  kc top nodes 2>/dev/null || true
  echo
  kc get pods -A -o wide -l 'app' --field-selector=metadata.namespace!=kube-system 2>/dev/null \
    | grep -E "^(NAMESPACE|sdh-)" || true
  local p
  for p in $PIPELINES; do
    echo
    echo "$p: $(topic_count "$p.landed") on $p.landed, $(topic_count "$p.split") on $p.split," \
      "$(topic_count "$p.records") on $p.records, $(topic_count "$p.fhir") on $p.fhir," \
      "$(topic_count "$p.convert.dlq") on $p.convert.dlq, $(topic_count "$p.fhir.dlq") on $p.fhir.dlq"
    kc -n "$(ns "$p")" get scaledobject,hpa 2>/dev/null || true
    kc -n sdh-fhir get "scaledobject/transform-$p" "hpa/keda-hpa-transform-$p" 2>/dev/null || true
  done
}

case "${1:-}" in
  up)
    start_cluster
    start_services
    if [[ -s "$STATE/images.env" ]]; then
      say "Ready. Deployed pipelines restart by themselves; scripts/sandbox.sh deploy deploys changes"
    else
      say "Ready. Next: scripts/sandbox.sh images, then deploy"
    fi
    ;;
  images) build_images ;;
  images-before)
    [[ $# -ge 2 ]] || { echo "usage: $0 images-before <connectors commit> [<transformer commit>]" >&2; exit 2; }
    build_before_images "$2" "${3:-}"
    ;;
  going-back)
    start_cluster
    start_services
    going_back
    ;;
  deploy)
    start_cluster
    start_services
    deploy_pipelines
    ;;
  push)
    [[ $# -ge 3 ]] || { echo "usage: $0 push <pipeline> <file>..." >&2; exit 2; }
    shift; push "$@"
    ;;
  check) check ;;
  scale-demo) scale_demo "${2:-300}" ;;
  status) status ;;
  harness-up) harness_up ;;
  control-modes-check) start_cluster; control_modes_check ;;
  revocation-check) start_cluster; revocation_check ;;
  row-security-check) start_cluster; start_services; row_security_check ;;
  harness-down) harness_down ;;
  gateway-up) gateway_up ;;
  gateway-check) gateway_check ;;
  debug-access-check) debug_access_check ;;
  access-log-check) access_log_check ;;
  labels-check) labels_check ;;
  csv-privacy-check)
    start_cluster
    if [[ "$(pipeline_kind "$GATEWAY_PIPELINE")" == csv ]]; then csv_privacy_check; else unfindable_check; fi
    ;;
  lockbox-check)
    start_cluster
    failed=0
    lockbox_check || failed=1
    lockbox_keys_check || failed=1
    exit "$failed"
    ;;
  lockbox-gold-check) gold_check_lockbox "$GATEWAY_PIPELINE" ;;
  lockbox-keys-check) start_cluster; lockbox_keys_check ;;
  lockbox-session-check) start_cluster; lockbox_session_check ;;
  close-drill-check) start_cluster; close_drill_check ;;
  session-alerts-check) start_cluster; session_alerts_check ;;
  observability-check)
    start_cluster
    # shellcheck source=scripts/observability-check.sh
    source "$ROOT/scripts/observability-check.sh"
    observability_check "${2:-}"
    ;;
  soak)
    [[ "${2:-}" == verdict ]] || start_cluster
    source "$ROOT/scripts/soak.sh"
    soak "${@:2}"
    exit
    ;;
  node-loss-check) start_cluster; node_loss_check "${2:-}" ;;
  recent-check) start_cluster; recent_check ;;
  accounting-check) accounting_check ;;
  key-overlap-check) start_cluster; key_overlap_check ;;
  split-kill-check) start_cluster; split_kill_check ;;
  gateway-down) gateway_down ;;
  grafana)
    say "Grafana at http://localhost:3000, user admin, password in $STATE/secrets/grafana (Ctrl-C to stop)"
    infra port-forward svc/lgtm 3000:3000
    ;;
  stop) minikube stop -p "$PROFILE" ;;
  delete)
    [[ "${2:-}" == "--yes" ]] || { echo "This deletes the cluster and every volume in it: $0 delete --yes" >&2
      exit 2; }
    minikube delete -p "$PROFILE"
    ;;
  *) sed -n '2,/^set -euo/p' "$0" | sed '$d' | sed 's/^# \{0,1\}//'; exit 2 ;;
esac
exit
}
