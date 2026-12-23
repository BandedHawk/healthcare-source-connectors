#!/usr/bin/env bash
# Checks that the AWS deployment's settings and the load test's scripts still hold the fixes found on AWS
# (docs/PERFORMANCE.md §10, DESIGN.md revisions (dk) to (dv)), so none creeps back unnoticed. No AWS, cluster or network: it reads the files, and runs the
# load test's own functions against stand-ins for aws and kubectl.
#
#   check-config.sh            every check; exits 1 if any fails
#
# Run it before `poc.sh up`, and after changing anything under deploy/aws. Needs bash, python3 and gzip.
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
K8S="$HERE/k8s"
P="$K8S/pipeline"
TF="$HERE/terraform/compute"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

failures=0
pass() { echo "  ok    $1"; }
fail() { echo "  FAIL  $1"; failures=$((failures + 1)); }
check() {  # <what> <command>...: passes if the command does
  local what="$1"; shift
  if "$@" >/dev/null 2>&1; then pass "$what"; else fail "$what"; fi
}
func() {  # <file> <name>: a file holding the shell function's definition, to source: not inlined in a bash -c,
  # whose command line a pkill -f in the function would match
  awk -v n="$2" '$0 ~ "^" n "\\(\\) \\{" { on = 1 } on { print } on && /^}/ { exit }' "$1" > "$work/$2.sh"
  echo "$work/$2.sh"
}
setting() {  # <file> <regex with one group>: the group's first match
  sed -nE "s/$2/\1/p" "$1" | head -1
}

echo "Deploy settings"

# Spot gives two minutes' notice; a stage pod needs time to finish its batch and hand back its claims and any
# duties lease (DESIGN.md revision (dv), 2026-11-18). Under 60 s it can't; at 120 s or more the node goes first.
for stage in splitter convert transform; do
  grace="$(setting "$P/$stage-patch.yaml" '^ *terminationGracePeriodSeconds: *([0-9]+).*')"
  check "$stage pods have 60-119 s to stop (have ${grace:-none})" test "${grace:-0}" -ge 60 -a "${grace:-0}" -lt 120
done

# The read-only catalogs hold one Postgres connection, not Iceberg's two (revision (dv)): ~24 at the maxima.
for app in splitter transform; do
  check "$app's read-only catalog holds one connection (clients: 1)" grep -qE '^ +clients: 1$' "$P/$app-application.yml"
done

# One burst node group a zone, which Auto Scaling never rebalances: a group over three zones ended busy nodes
# without a drain (run 46, 2026-11-18).
burst="$(awk '/^resource "aws_eks_node_group" "burst"/ { on = 1 } on { print } on && /^}/ { exit }' "$TF/main.tf")"
check "burst nodes are one node group a zone" grep -qE 'for_each += data\.aws_subnet\.burst_zone' <<<"$burst"
check "each burst group is in one subnet" grep -qE 'subnet_ids += \[each\.value\.id\]' <<<"$burst"

# The Cluster Autoscaler caps the cluster at the base nodes, the state node, the duties node and burst_max, over
# all the burst groups.
zones="$(awk '/^variable "zones"/ { on = 1 } on && /default/ { print; exit }' "$TF/variables.tf" \
  | grep -o '"[a-z0-9-]*"' | wc -l)"
burst_max="$(awk '/^variable "burst_max"/ { on = 1 } on && /default/ { print $3; exit }' "$TF/variables.tf")"
cap="$(setting "$K8S/infra/cluster-autoscaler.yaml" '^ *- --max-nodes-total=([0-9]+).*')"
check "the autoscaler's cap is the $zones base nodes + the state and duties nodes + burst_max $burst_max (have\
 ${cap:-none})" test "${cap:-0}" -eq $((zones + 2 + burst_max))

# Postgres, PgBouncer and Kafka on the on-demand state node, tainted for them alone (DESIGN.md revision (fk)).
state_group="$(awk '/^resource "aws_eks_node_group" "state"/ { on = 1 } on { print } on && /^}/ { exit }' "$TF/main.tf")"
check "the state node is on-demand" grep -qE 'capacity_type += "ON_DEMAND"' <<<"$state_group"
check "the state node is tainted for the state pods alone" grep -qE 'key += "sdh-poc/state"' <<<"$state_group"
check "Postgres, PgBouncer and Kafka need the state node and tolerate it" \
  test "$(grep -c '"sdh-poc/pool": state' "$K8S/infra/state.yaml")" -eq 3 \
    -a "$(grep -c 'key: sdh-poc/state' "$K8S/infra/state.yaml")" -eq 3
check "the autoscaler balances the per-zone groups" \
  grep -qE '^ *- --balance-similar-node-groups' "$K8S/infra/cluster-autoscaler.yaml"

# Each scaled stage's duties are its duties pod's, on the on-demand duties node, never Spot; the stage's own pods
# take them up only as a fallback (DESIGN.md revision (dz), 2026-11-19).
duties="$(awk '/^resource "aws_eks_node_group" "duties"/ { on = 1 } on { print } on && /^}/ { exit }' "$TF/main.tf")"
check "the duties node is on-demand" grep -qE 'capacity_type += "ON_DEMAND"' <<<"$duties"
check "the duties node is tainted for the duties pods alone" grep -qE 'key += "sdh-poc/duties"' <<<"$duties"
check "the duties pod takes no input and needs the duties node" \
  bash -c "grep -qE 'SDH_STAGE_DUTIES_ONLY, value: \"true\"' '$P/duties-patch.yaml' \
    && grep -qE 'requiredDuringScheduling' '$P/duties-patch.yaml' && grep -qE 'values: \[duties\]' '$P/duties-patch.yaml'"
for stage in splitter convert transform; do
  check "$stage pods take the duties only as a fallback" \
    grep -qE 'SDH_STAGE_DUTIES_FALLBACKAFTER, value: [1-9]' "$P/$stage-patch.yaml"
done
check "apply.sh deploys each scaled stage's duties pod" test "$(grep -c 'duties-patch.yaml' "$P/apply.sh")" -ge 4

# The gold check's Job survives a pod disrupted by a node going, and keeps off nodes the autoscaler empties
# (2026-11-16: its burst node was removed part way through the read).
check "the gold check ignores a disrupted pod (podFailurePolicy)" \
  grep -qE 'action: Ignore, onPodConditions: \[\{ type: DisruptionTarget \}\]' "$P/gold-check.yaml"
check "the gold check's pod isn't safe to evict" \
  grep -qE 'cluster-autoscaler\.kubernetes\.io/safe-to-evict: "false"' "$P/gold-check.yaml"

# Landing is single-active: at most a holder and a standby, never autoscaled.
landing="$(setting "$P/landing-patch.yaml" '^  replicas: *([0-9]+).*')"
check "landing runs at most two pods, a holder and a standby (have ${landing:-none})" test "${landing:-9}" -le 2
check "landing isn't autoscaled" bash -c "! grep -qE 'scaleTargetRef: \{ name: landing' '$P/scaling.yaml'"

# Postgres: 2 GiB at least (512 MiB ran out at 200 backends, 2026-11-17; 4 GiB since revision (fk)), and connections enough for every stage pod at
# KEDA's maxima. A pod's pools, as measured at the maxima (docs/PERFORMANCE.md §10, runs 46-47): split 8, convert
# 4, transform 8; landing, the system and psql about 15 in all.
mem="$(sed -nE '/name: postgres, namespace/,/^---/ s/^ *limits: \{ memory: ([0-9]+)(Mi|Gi) \}.*/\1 \2/p' \
  "$K8S/infra/state.yaml" | head -1 | awk '{ print $2 == "Gi" ? $1 * 1024 : $1 }')"
check "Postgres has at least 2 GiB (have ${mem:-no} MiB)" test "${mem:-0}" -ge 2048
max_conn="$(setting "$K8S/infra/state.yaml" '.*max_connections=([0-9]+).*')"
read -r split_max convert_max transform_max <<<"$(awk '
  /scaleTargetRef/ { name = $0 }
  /maxReplicaCount/ {
    if (name ~ /splitter/) s = $2; else if (name ~ /convert/) c = $2; else if (name ~ /transform/) t = $2
  }
  END { print s, c, t }' "$P/scaling.yaml")"
needed=$((split_max * 8 + convert_max * 4 + transform_max * 8 + 15))
check "Postgres allows the stages' connections at their maxima ($split_max/$convert_max/$transform_max: ~$needed of\
 ${max_conn:-none})" test "${max_conn:-0}" -ge "$needed"
check "Postgres allows the scaled-out maxima of runs 45-48 (6/12/18: ~$((6 * 8 + 12 * 4 + 18 * 8 + 15)))" \
  test "${max_conn:-0}" -ge $((6 * 8 + 12 * 4 + 18 * 8 + 15))

# Every client comes through PgBouncer (k8s/infra/state.yaml, DESIGN.md revision (ea)), in transaction pooling,
# which pgjdbc's prepared statements need 1.21 or later for, with max_prepared_statements; its connections stay
# under max_connections.
check "no stage connects to Postgres but through PgBouncer" \
  bash -c "! grep -qE 'postgres\.sdh-infra\.svc' '$P'/*-application.yml"
# The gold check's role is made by gold-check.sh, which PgBouncer's users (poc.sh) don't include: it goes to
# Postgres itself, as psql does (run 50, 2026-11-19: through PgBouncer its login failed).
check "the gold check connects to Postgres itself, with verify-full" \
  grep -qE 'value: "jdbc:postgresql://postgres\.sdh-infra\.svc:5432/sdh\?sslmode=verify-full&' "$P/gold-check.yaml"
check "PgBouncer pools transactions and keeps pgjdbc's prepared statements" \
  bash -c "grep -qE '^ +pool_mode = transaction$' '$K8S/infra/state.yaml' \
    && grep -qE '^ +max_prepared_statements = [1-9]' '$K8S/infra/state.yaml' \
    && grep -qE 'image: edoburu/pgbouncer:v1\.(2[1-9]|[3-9][0-9])' '$K8S/infra/state.yaml'"
# Each PgBouncer has its own max_db_connections, so all of them together (revision (fk): two).
pooled="$(setting "$K8S/infra/state.yaml" '^ +max_db_connections = ([0-9]+)$')"
bouncers="$(sed -nE '/name: pgbouncer, namespace/,/^---/ s/^  replicas: ([0-9]+)$/\1/p' "$K8S/infra/state.yaml" | head -1)"
check "PgBouncer keeps under max_connections, with room for psql (${bouncers:-?} × ${pooled:-none} of\
 ${max_conn:-none})" test $((${bouncers:-9} * ${pooled:-999})) -le $((${max_conn:-0} - 20))

# Nothing in plaintext on the network (DESIGN.md revision (fk)).
check "Postgres refuses connections without TLS" \
  bash -c "grep -qE '^ +hostnossl +all +all +all +reject$' '$K8S/infra/state.yaml' \
    && ! grep -qE '^ +host +' '$K8S/infra/state.yaml'"
check "PgBouncer takes and makes TLS connections only" \
  bash -c "grep -qE '^ +client_tls_sslmode = require$' '$K8S/infra/state.yaml' \
    && grep -qE '^ +server_tls_sslmode = verify-full$' '$K8S/infra/state.yaml'"
check "Kafka's plaintext listeners are on the loopback only" \
  bash -c "grep -qE 'KAFKA_LISTENERS, value: \"INTERNAL://127\.0\.0\.1:9092,CONTROLLER://127\.0\.0\.1:9093,SASL_SSL://:9094\"' \
    '$K8S/infra/state.yaml'"
check "the stages use the hipaa profile, Kafka over SASL_SSL and Postgres with verify-full" \
  bash -c "for f in '$P'/{landing,splitter,convert,transform}-application.yml; do
    grep -qE 'compliance: \{ profile: hipaa \}' \"\$f\" || exit 1
    ! grep -E 'kafka:' \"\$f\" | grep -qv 'securityProtocol=SASL_SSL' || exit 1
    ! grep -E 'jdbc:postgresql' \"\$f\" | grep -qv 'sslmode=verify-full' || exit 1
  done"
check "KEDA logs in to Kafka" test "$(grep -c 'authenticationRef: { name: keda-kafka }' "$P/scaling.yaml")" -eq 3
check "the clients' network policy lets the stages reach PgBouncer" \
  grep -qE 'name: clients-to-pgbouncer' "$K8S/infra/namespace.yaml"

echo "Load test"

for script in "$HERE"/*.sh "$P"/*.sh; do
  check "$(basename "$script") parses" bash -n "$script"
done

# Stand-ins for the CLIs, on the PATH ahead of the real ones.
mkdir -p "$work/bin"
cat > "$work/bin/kubectl" <<'EOF'
#!/usr/bin/env bash
# A cluster with one stage pod running and one still starting, which has no log yet.
case "$*" in
  *"get pods"*)
    echo pod/transform-running
    [[ "$*" == *status.phase=Running* ]] || echo pod/transform-starting ;;
  *"logs -f"*)
    [[ "$*" == *transform-starting* ]] && exit 1
    echo "2026-11-18T00:00:00Z WARN 1 --- sdh.audit : stage.claims_recovered stage=transform count=1" ;;
esac
EOF
cat > "$work/bin/aws" <<'EOF'
#!/usr/bin/env bash
# s3 cp: notes each call; the first whole-slice copy fails as $AWS_MODE says. The slice holds a.xml and b.xml.
echo "$*" >> "$CALLS"
if [[ "$1 $2" == "s3 ls" ]]; then
  printf '2026-11-20 10:00:00 100 %s\n' a.xml b.xml
  exit 0
fi
# head-object: the object is in the intake only after a failed copy that was written all the same.
if [[ "$1 $2" == "s3api head-object" ]]; then [[ "$AWS_MODE" == written ]] && exit 0; exit 254; fi
if [[ "$*" == *--recursive* && ! -e "$CALLS.once" ]]; then
  touch "$CALLS.once"
  # The copy S3 acknowledged before the failure, on stdout as the CLI does.
  echo "copy: s3://staging/s00000/a.xml to s3://intake/a.xml"
  case "$AWS_MODE" in
    part-way|written) echo "copy failed: s3://staging/s00000/b.xml to s3://intake/" >&2; exit 1 ;;
    listing) echo "An error occurred (RequestTimeout) when calling the ListObjectsV2 operation" >&2; exit 1 ;;
  esac
  # silent (run 57): the copy ends well, b.xml left out with nothing said; otherwise all the rest is copied.
  [[ "$AWS_MODE" == silent ]] || echo "copy: s3://staging/s00000/b.xml to s3://intake/b.xml"
  exit 0
fi
case "$*" in
  "s3 sync "*) echo "copy: s3://staging/s00000/b.xml to s3://intake/b.xml" ;;
  "s3 cp --no-progress s3://"*) echo "copy: $4 to $5${4##*/}" ;;
esac
exit 0
EOF
chmod +x "$work/bin/kubectl" "$work/bin/aws"

# Stopping the log follower, in the EXIT trap under set -e, must not fail when there is nothing left to stop: it
# ended both runs 47 and 48 with 1, the logs not gzipped and the staged copies left in S3 (2026-11-18).
mkdir -p "$work/stop/pod-logs"; echo line > "$work/stop/pod-logs/a.log"
check "stopping the log follower with nothing left to stop doesn't end the run" bash -euo pipefail -c "
  source '$(func "$P/load-test.sh" stop_logs)'
  out='$work/stop'; sleep 30 & log_follower=\$!; kill \$log_follower; wait \$log_follower 2>/dev/null || true
  stop_logs; echo after > '$work/stop/after'"
check "stopping the log follower gzips the logs" test -s "$work/stop/after" -a -f "$work/stop/pod-logs/a.log.gz"

# The follower takes up only running pods: a pod still starting has no log, so `logs -f` ends at once and the pod
# was never looked at again (about half of run 47's pods left no log, 2026-11-18).
mkdir -p "$work/follow/pod-logs"
PATH="$work/bin:$PATH" bash -c "
  source '$(func "$P/load-test.sh" follow_logs)'
  sleep() { exit 0; }   # one pass of the loop
  N=sdh-ccda-push out='$work/follow'; follow_logs" >/dev/null 2>&1
command sleep 1
check "the log follower keeps a running pod's log" test -s "$work/follow/pod-logs/sdh-fhir_transform-running.log"
check "the log follower leaves a starting pod for later" \
  bash -c "! ls '$work/follow/pod-logs' | grep -q starting"

# A slice copy that failed part way copies again only the objects that failed, never one already copied, which
# landing may have landed and deleted (2026-11-17: re-copied objects were landed twice); and of those, only one not
# in the intake already, since a copy reported failed may have been written (run 54: the CLI's own retry wrote an
# object twice). One that failed listing copied nothing, and is synced, which copies only what isn't there.
copy_slice_with() {  # <mode>
  mkdir -p "$work/$1/copy-errors" "$work/$1/acks" "$work/$1/unreported"
  : > "$work/$1/copied-again"; : > "$work/$1/written-anyway"
  CALLS="$work/$1/calls" AWS_MODE="$1" PATH="$work/bin:$PATH" bash -c "
    source '$(func "$P/load-test.sh" copy_slice)'
    sleep() { :; }
    staging=s3://staging/ out='$work/$1' INTAKE=s3://intake/; copy_slice 0"
}
check "a slice copy that failed part way ends copied" copy_slice_with part-way
check "it copies again only the object that failed, once it finds it isn't there" bash -c "
  [[ \$(grep -c -- --recursive '$work/part-way/calls') == 1 ]] \
    && grep -qx 's3api head-object --bucket intake --key b.xml' '$work/part-way/calls' \
    && grep -qx 's3 cp --no-progress s3://staging/s00000/b.xml s3://intake/' '$work/part-way/calls' \
    && [[ \$(grep -vc '^s3 ls ' '$work/part-way/calls') == 3 ]] \
    && grep -qx 's3://staging/s00000/b.xml' '$work/part-way/copied-again'"
check "it keeps each copy S3 acknowledged, for the report's count of those never acknowledged" \
  grep -qx 'copy: s3://staging/s00000/a.xml to s3://intake/a.xml' "$work/part-way/acks/0"
check "a copy reported failed but written ends copied" copy_slice_with written
check "it isn't copied again" bash -c "
  [[ \$(grep -vc '^s3 ls ' '$work/written/calls') == 2 ]] && [[ ! -s '$work/written/copied-again' ]] \
    && grep -qx 's3://staging/s00000/b.xml' '$work/written/written-anyway'"
check "a slice copy whose listing failed ends copied" copy_slice_with listing
check "it syncs the slice, copying only what isn't there" bash -c "
  [[ \$(grep -c -- --recursive '$work/listing/calls') == 1 ]] \
    && grep -qx 's3 sync --size-only --no-progress s3://staging/s00000/ s3://intake/' '$work/listing/calls' \
    && [[ ! -s '$work/listing/copied-again' ]]"
for m in part-way written listing; do
  check "the slice check then finds nothing left unacknowledged ($m)" bash -c "
    grep -qx 's3 ls s3://staging/s00000/' '$work/$m/calls' && ! ls '$work/$m/unreported' | grep -q ."
done
# A copy that ends well may still have left objects out, with nothing said (run 57: 30 of 90,000 never written):
# the slice check finds each, and copies it if it isn't in the intake.
check "a slice copy that ended well but left an object out ends copied" copy_slice_with silent
check "the slice check copies the object left out, once it finds it isn't there" bash -c "
  grep -qx 's3://staging/s00000/b.xml' '$work/silent/unreported/0' \
    && grep -qx 's3api head-object --bucket intake --key b.xml' '$work/silent/calls' \
    && grep -qx 's3 cp --no-progress s3://staging/s00000/b.xml s3://intake/' '$work/silent/calls' \
    && grep -qx 'copy: s3://staging/s00000/b.xml to s3://intake/b.xml' '$work/silent/acks/0' \
    && [[ \$(grep -c '^s3 ls ' '$work/silent/calls') == 2 ]]"

# Each copy of a test document differs, by an element of the load test's own namespace, so no stage takes one
# for a resend of another (2026-11-15: comments were stripped, and transform's copies were identical again); and
# each stays well formed. healthcare-data-transformer's GoldCheckTest holds GoldCheck to this marker.
mkdir -p "$work/docs"
printf '<?xml version="1.0"?>\n<ClinicalDocument xmlns="urn:hl7-org:v3"><title>t</title></ClinicalDocument>\n' \
  > "$work/docs/one.xml"
check "the load test makes its inputs" \
  python3 -I "$P/load-inputs.py" "$work/inputs" run1 3 0 "$work/docs" "$ROOT/connector-core/src/test/resources/ccda"
check "each copy of a document differs from the others" bash -c "
  [[ \$(ls '$work'/inputs/c000*-00.xml | wc -l) == 3 ]] \
    && [[ \$(md5sum '$work'/inputs/c000*-00.xml | cut -d' ' -f1 | sort -u | wc -l) == 3 ]]"
check "each copy is well formed, its marker the load test's element before the end tag" python3 -I -c "
import glob, sys, xml.etree.ElementTree as ET
for f in glob.glob(sys.argv[1] + '/c*.xml'):
    root = ET.parse(f).getroot()
    assert root[-1].tag == '{urn:sdh-poc:load}sdhLoadCopy' and root[-1].get('run') == 'run1', f
" "$work/inputs"

# A load of distinct documents (SDH_LOAD_DISTINCT=1): each copy's own ID, wherever the document repeats it, and its
# patient's are its own, a comment's and another's are left, and taking the suffixes off gives the document again.
# healthcare-data-transformer's LoadInputsTest maps such a load and holds each copy to its document.
mkdir -p "$work/docs2"
cat > "$work/docs2/one.xml" <<'XML'
<?xml version="1.0"?>
<ClinicalDocument xmlns="urn:hl7-org:v3"><!-- <id root="9.9"/> --><id root="1.2"/><setId root="1.2" extension="s"/>
<recordTarget><patientRole><id root="1.3" extension="p"/><patient/></patientRole></recordTarget>
<author><id root="1.4" extension="a"/></author><relatedDocument><parentDocument><id root="1.2"/></parentDocument></relatedDocument>
</ClinicalDocument>
XML
check "the load test makes a load of distinct documents" \
  python3 -I "$P/load-inputs.py" "$work/distinct" run1 20 0 "$work/docs2" "$ROOT/connector-core/src/test/resources/ccda" 0 1
check "each distinct copy has its own IDs, and is its document again without them" python3 -I -c "
import glob, json, re, sys
original = open(sys.argv[2], 'rb').read()
documents, patients = set(), []
for f in glob.glob(sys.argv[1] + '/c*.xml'):
    copy = open(f, 'rb').read()
    own = re.findall(rb'sdhload-[0-9a-f]{8}-c[0-9]+', copy)
    assert len(own) == 3 and len(set(own)) == 1, f
    documents.add(own[0])
    patients += re.findall(rb'p-sdhload-[0-9a-f]{8}-p[0-9]+', copy)
    copy = re.sub(rb'<sdhLoadCopy [^>]*/>', b'', copy)
    copy = re.sub(rb' extension=\"sdhload-[0-9a-f]{8}-[cp][0-9]+\"|-sdhload-[0-9a-f]{8}-[cp][0-9]+', b'', copy)
    assert copy == original, f
assert len(documents) == 20 and len(patients) == 20 and len(set(patients)) == 5, (len(documents), len(set(patients)))
made = json.load(open(sys.argv[1] + '/manifest.json'))['distinct']
assert made['patients'] == 5 and made['with_many_documents'][0]['documents'] == 2, made
" "$work/distinct" "$work/docs2/one.xml"

# The settings' switches (k8s/pipeline/settings.sh; docs/AWS-SESSION-PLAN.md, P2): each reaches the stages it is for
# and no other, unset it changes nothing, and what a stage would refuse is refused here. PocSettingsTest
# (connector-stage) reads what they write as the stages do.
rendered() {  # <directory> [<switch>=<value>]...: the settings with those switches alone, for a pipeline named x
  local d="$work/settings/$1"; shift; mkdir -p "$d"
  env -i PATH="$PATH" PIPELINE=x ICEBERG_PREFIX=x "$@" bash -euo pipefail -c '. "$1/settings.sh"; render_settings "$2"' - "$P" "$d"
}
changed() { diff -rq "$work/settings/$1" "$work/settings/$2" | sed -nE 's/.* and .*\/([a-z]+)-application.yml differ/\1/p' | xargs; }
check "the stages' settings are written" rendered plain
check "and with the privacy features" rendered privacy SDH_POC_PRIVACY=1
for c in "SDH_ACCOUNTING_LENGTH=60m|length: 60m" "SDH_ACCOUNTING_DEADLINE=2h|deadline: 2h" \
    "SDH_ACCOUNTING_GRACE=5m|grace: 5m" "SDH_ACCOUNTING_INTERVAL=2m|interval: 2m"; do
  d="${c%%=*}"
  rendered "$d" "${c%|*}"
  check "${c%|*} is every stage's" test "$(changed plain "$d")" = "convert landing splitter transform" \
    -a "$(tail -qn1 "$work/settings/$d"/*.yml | sort -u)" = "    ${c#*|}"
done
rendered interval SDH_TRANSFORM_MAINTENANCE_INTERVAL=5m
check "SDH_TRANSFORM_MAINTENANCE_INTERVAL is the transform stage's alone" test "$(changed plain interval)" = transform \
  -a "$(tail -n1 "$work/settings/interval/transform-application.yml")" = "  maintenance: { interval: 5m }"
rendered second SDH_POC_PRIVACY=1 SDH_RESTRICTIONS_KEY=restrictions-2
check "the lockbox's key is the first, unless SDH_RESTRICTIONS_KEY names the second" test \
  "$(changed privacy second)" = transform \
  -a "$(grep -h 'restrictions-kek:' "$work/settings/privacy/transform-application.yml" | xargs)" \
    = "restrictions-kek: alias/sdh-poc-x-restrictions" \
  -a "$(grep -h 'restrictions-kek:' "$work/settings/second/transform-application.yml" | xargs)" \
    = "restrictions-kek: alias/sdh-poc-x-restrictions-2"
for c in SDH_ACCOUNTING_LENGTH=7m SDH_ACCOUNTING_LENGTH=90s SDH_ACCOUNTING_LENGTH=2d SDH_ACCOUNTING_GRACE=7h \
    SDH_ACCOUNTING_DEADLINE=soon SDH_TRANSFORM_MAINTENANCE_INTERVAL=0m SDH_RESTRICTIONS_KEY=restrictions-2 \
    "SDH_POC_PRIVACY=1 SDH_RESTRICTIONS_KEY=other"; do
  # shellcheck disable=SC2086
  if rendered refused $c 2>/dev/null; then fail "$c is refused"; else pass "$c is refused"; fi
done
check "the load test reads the periods' length from the deployed settings" bash -c "
  . '$(func "$P/load-test.sh" period_minutes)'
  test \"\$(period_minutes < '$work/settings/plain/landing-application.yml')\" = 1440 \
    -a \"\$(period_minutes < '$work/settings/SDH_ACCOUNTING_LENGTH/landing-application.yml')\" = 60"

# The session's lockbox and restore tool (k8s/pipeline/lockbox.sh, P3): the pods it makes from a stage's Deployment have
# the stage's image, account and Secrets, and run what is asked. scripts/sandbox.sh lockbox-session-check runs all of it.
cat > "$work/stage.json" <<'JSON'
{"metadata": {"namespace": "sdh-fhir"}, "spec": {"template": {"spec": {"serviceAccountName": "transform",
 "affinity": {"podAntiAffinity": {}, "nodeAffinity": {}}, "volumes": [], "containers": [{"image": "i@sha256:1",
 "env": [{"name": "SPRING_CONFIG_ADDITIONAL_LOCATION", "value": "file:/config/"}], "readinessProbe": {},
 "envFrom": [{"secretRef": {"name": "e"}}], "volumeMounts": []}]}}}}
JSON
check "a restore's one-off pod is the stage's own, and waives four eyes for its one command" python3 -I -c "
import json, subprocess, sys
make = lambda *a: json.loads(subprocess.run([sys.executable, '-I', sys.argv[1], *a], stdin=open(sys.argv[2]),
                                            capture_output=True, check=True).stdout)
pod = make('admin', 'oneoff', '2Gi', 'restore-repair', '--ticket', 'T 1')
spec = pod['spec']; c = spec['containers'][0]
assert pod['kind'] == 'Pod' and spec['restartPolicy'] == 'Never' and spec['serviceAccountName'] == 'transform'
assert c['image'] == 'i@sha256:1' and c['envFrom'] and 'readinessProbe' not in c
assert c['command'][-4:] == ['admin', 'restore-repair', '--ticket', 'T 1']
assert any(a.startswith('-Dsdh.compliance.waive.cli-four-eyes=') for a in c['command'])
assert spec['affinity'] == {'nodeAffinity': {}}
control = make('control', 'c', '1Gi')['spec']['template']['spec']['containers'][0]
assert control['args'] == ['control'] and control['env'][0]['value'] == 'file:/config/,file:/control/'
assert not any('waive' in str(v) for v in control.values())
" "$P/stage-pod.py" "$work/stage.json"
check "the lockbox tool finds the patients of a distinct load" bash -c "
  '$P/lockbox.sh' people '$work/distinct/manifest.json' '$work/people' 1 \
    && grep -qE '^urn:oid:1\.3\|p-sdhload-[0-9a-f]{8}-p0\$' '$work/people/0.id'"
check "and refuses a restriction's name that isn't one" bash -c "! '$P/lockbox.sh' withdraw \"x' OR 1=1\""

# The alert rules in the session's Prometheus (k8s/infra/alerts.sh, P4). scripts/sandbox.sh session-alerts-check runs
# the settings and the rules together, and sees the lockbox's alerts fire.
check "Prometheus loads the alert rules and keeps the label they go by" python3 -I -c "
import re, sys
text = open(sys.argv[1]).read()
assert 'rule_files: [/etc/prometheus-rules/*.yaml]' in text
assert '{ name: rules, mountPath: /etc/prometheus-rules, readOnly: true }' in text
assert '{ name: rules, configMap: { name: prometheus-rules } }' in text
assert 'service.namespace' in re.search(r'promote_resource_attributes: (.*)', text).group(1)
poc = open(sys.argv[2]).read()
assert 0 < poc.index('infra/alerts.sh\" load') < poc.index('infra/telemetry.yaml')
" "$K8S/infra/telemetry.yaml" "$K8S/../poc.sh"
# The job label is <pipeline>/<service.name> since the stages send the pipeline's name.
check "the load test's metric queries match a job with its pipeline's name" bash -c "
  ! grep -nE 'job=\\\"[a-z-]+\\\"' '$P/load-test.sh' '$P/measure.sh' && grep -qF 'job=~\"(.+/)?transform-stage\"' '$P/load-test.sh'"

# The harness's revocation check (k8s/harness/revocation.sh, P5): its list and responder, answered here by OpenSSL.
# scripts/sandbox.sh revocation-check runs all of it in a cluster.
check "the revocation check's list and certificates say what it expects" bash -c '
  set -e
  mkdir -p "$1/rev/harness/pki"
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj "/CN=t" -keyout "$1/rev/t.key" \
    -out "$1/rev/harness/pki/ca.crt" 2>/dev/null
  export SDH_POC_STATE="$1/rev"; source "$2"; rev_pki; cd "$REV_DIR"
  serial() { openssl x509 -in "$1.crt" -noout -serial | cut -d= -f2; }
  listed="$(openssl crl -in clients.crl -CAfile lists.crt -noout -text 2>&1)"
  grep -q "verify OK" <<<"$listed"
  grep -q "$(serial lists-revoked)" <<<"$listed" && ! grep -q "$(serial lists-good)" <<<"$listed"
  for c in good revoked; do
    openssl ocsp -issuer ocsp.crt -cert "ocsp-$c.crt" -reqout "$c.req" -no_nonce >/dev/null 2>&1
    openssl ocsp -index index.txt -CA ocsp.crt -rsigner responder.crt -rkey responder.key -reqin "$c.req" \
      -respout "$c.resp" -nmin 5 >/dev/null 2>&1
    openssl ocsp -respin "$c.resp" -issuer ocsp.crt -cert "ocsp-$c.crt" -CAfile ocsp.crt -no_nonce 2>/dev/null \
      | grep -q "ocsp-$c.crt: $c"
  done' _ "$work" "$K8S/harness/revocation.sh"

echo
if ((failures)); then echo "check-config.sh: $failures check(s) failed"; exit 1; fi
echo "check-config.sh: all checks passed"
