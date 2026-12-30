# shellcheck shell=bash
# scripts/sandbox.sh observability-check (OBSERVABILITY-REVIEW.md, OB4), sourced by it: on the first pipeline, real
# faults caused, and the reference alert rules and delivery run over what the stages then send, with their own times
# (scripts/alert-watch.py); each document's trace; telemetry over TLS under a private CA; and every patient detail of
# the documents pushed looked for in all that was stored (scripts/telemetry-search.py). About two and a half hours: the
# slowest alerts wait 75 minutes. Every fault is undone at the end, also after a failure; observability-check undo does
# it alone, after a run that was killed.
#
# SDH_OBS_STEPS: which of its steps to run, as "1 2 5"; all unless given. The 8th always runs.
# SDH_ALERT_TOOLS: a folder with loki, prometheus and alertmanager. SDH_OBS_OUT: where the results are kept.

oc_set() {  # <stage> <KEY=value | KEY>...: into its env Secret, or out of it, and its pods started again
  local where json sep="" each; where="$(lbx_where "$1")"; shift
  json='{"data":{'
  for each; do
    if [[ "$each" == *=* ]]; then json+="$sep\"${each%%=*}\":\"$(printf '%s' "${each#*=}" | base64 -w0)\""
    else json+="$sep\"$each\":null"; fi
    sep=,
  done
  kc -n "${where% *}" patch secret "${where#* }-env" --type merge -p "$json}}" >/dev/null
  if [[ "$where" == sdh-fhir* ]]; then   # a second transform pod may not fit beside the first: held at none meanwhile
    oc_hold transform
    wait_for 300 transform_held "$p" || lb_fail "transform didn't stop"
    oc_hold transform release
  else kc -n "${where% *}" rollout restart "deploy/${where#* }" >/dev/null
  fi
}
oc_up() {  # <stage>: whether it has started
  local where; where="$(lbx_where "$1")"
  oc_ready() { [[ "$(kc -n "${where% *}" get deploy "${where#* }" -o jsonpath='{.status.readyReplicas}')" -ge 1 ]]; }
  { kc -n "${where% *}" rollout status "deploy/${where#* }" --timeout=420s >/dev/null && wait_for 420 oc_ready; } \
    || { lb_fail "$1 didn't start"; return 1; }
}
oc_key() {  # <stage> <key>=<file>...: into its keys Secret
  local where json='{"data":{' sep="" each; where="$(lbx_where "$1")"; shift
  for each; do json+="$sep\"${each%%=*}\":\"$(base64 -w0 < "${each#*=}")\""; sep=,; done
  kc -n "${where% *}" patch secret "${where#* }-keys" --type merge -p "$json}}" >/dev/null
}
oc_hold() {  # <stage> [release]
  local where; where="$(lbx_where "$1")"
  if [[ "${2:-}" == release ]]; then
    kc -n "${where% *}" annotate "scaledobject/${where#* }" autoscaling.keda.sh/paused-replicas- >/dev/null 2>&1 || true
  else
    kc -n "${where% *}" annotate "scaledobject/${where#* }" autoscaling.keda.sh/paused-replicas=0 --overwrite >/dev/null
  fi
}
oc_sent() {  # <receiver> <alert> [stage]: whether it was sent there, firing
  python3 -I -c 'import json, sys
out, receiver, alert, stage = sys.argv[1:5]
sys.exit(not any(a["receiver"] == receiver and a["alert"] == alert and a["status"] == "firing"
                 and (not stage or a["stage"] == stage) and a["pipeline"] in (sys.argv[5], None)
                 for a in map(json.loads, open(out))))' "$OC_OUT/alerts.jsonl" "$1" "$2" "${3:-}" "$p" 2>/dev/null
}
oc_expect() {  # <minutes> <receiver>:<alert>[:<stage>]...: each within so many minutes from now
  local end=$((SECONDS + $1 * 60)) each r a s; shift
  for each; do
    IFS=: read -r r a s <<<"$each"
    until oc_sent "$r" "$a" "$s"; do ((SECONDS < end)) || break; sleep 5; done
    if oc_sent "$r" "$a" "$s"; then lb_ok "$a${s:+ ($s)} sent to $r"; else lb_fail "$a${s:+ ($s)} wasn't sent to $r"; fi
  done
}
oc_doc() {  # <out> [<sample>]: a sample made its own by a comment
  sed -E "s#</ClinicalDocument>#<!-- observability $(date -u +%s%N) --></ClinicalDocument>#" "${2:-$OC_SAMPLE}" > "$1"
}
oc_push() { push "$p" "$1" 2>/dev/null | grep -o '"itemId":"[0-9a-f-]*"' | cut -d'"' -f4; }
oc_feed() {  # a document every 30 seconds, so that a stage that stops shows
  while true; do oc_doc "$work/feed.xml"; oc_push "$work/feed.xml" >> "$OC_OUT/fed" || true; sleep 30; done
}
oc_forwards() {
  unforward 19090 19095 13100 13200
  while true; do infra port-forward statefulset/lgtm 19090:9090 19095:9095 13100:3100 13200:3200 >/dev/null 2>&1; sleep 1; done
}
oc_ended() { [[ "$(lb_db "SELECT count(*) FROM transform_$x.stage_item WHERE item_id IN ($1) AND done >= 1")" -ge "$2" ]]; }
oc_kafka() { infra scale statefulset/kafka --replicas="$1" >/dev/null; }

oc_restore() {
  local s
  say "Undoing every fault"
  [[ -z "${OC_FEED:-}" ]] || killtree "$OC_FEED"
  [[ -z "${OC_LOCK:-}" ]] || killtree "$OC_LOCK"
  oc_kafka 3
  lb_db "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'observability-check'" >/dev/null || true
  lbx_cmd_drill-end || true
  [[ -z "${OC_ROW:-}" ]] || lb_db "UPDATE split_$x.sdh_audit_event SET severity = '${OC_ROW##*|}'
    WHERE chain_id = '${OC_ROW%%|*}' AND seq = $(cut -d'|' -f2 <<<"$OC_ROW")" >/dev/null || true
  oc_key landing "tls.crt=$STATE/pki/landing-$p.crt" "producers-ca.pem=$STATE/pki/ca.crt"
  oc_set landing SDH_LANDING_HTTP_MTLS_CRL SDH_LANDING_HTTP_MTLS_CRLURLS SDH_LANDING_HTTP_MTLS_SOFTFAIL \
    SDH_MAINTENANCE_INTERVAL SDH_MAINTENANCE_MANIFESTS
  oc_set split SDH_TELEMETRY_JOURNAL_ARCHIVE_LOCATION SDH_COMPLIANCE_BOUNDARY SDH_COMPLIANCE_LOCATIONS \
    SDH_COMPLIANCE_PROFILE SDH_COMPLIANCE_WAIVE_CLIFOUREYES
  oc_set convert SDH_TELEMETRY_OTLP_ENDPOINT SDH_TELEMETRY_OTLP_TRUSTEDCAS SDH_COMPLIANCE_PROFILE \
    SDH_CRYPTO_KEYS_OVERLAP_UNTIL SDH_CRYPTO_KEYS_OVERLAP_INBOX_KID SDH_CRYPTO_KEYS_OVERLAP_INBOX_PEM \
    SDH_CRYPTO_KEYS_OVERLAP_INBOX_PASSPHRASE
  oc_set transform SDH_MAINTENANCE_INTERVAL
  infra delete deploy/otel-collector-tls svc/otel-collector-tls configmap/otel-collector-tls \
    secret/otel-collector-tls networkpolicy/clients-to-otel-collector-tls --ignore-not-found >/dev/null
  # Split first, then what keeps convert off a node follows it, so that each has room.
  oc_hold split release
  wait_for 180 split_followed "$(ns "$p")" || true
  for s in convert transform; do oc_hold "$s" release; done
  for s in landing split convert transform; do oc_up "$s" || true; done
  unforward 18333
}

oc_tls_collector() {  # a second collector, over TLS with a certificate of the sandbox's own CA
  issue "$STATE/pki/otel-collector-tls" "/O=SDH Sandbox/CN=otel-collector-tls.sdh-infra.svc" \
    "extendedKeyUsage=serverAuth
subjectAltName=DNS:otel-collector-tls.sdh-infra.svc"
  infra create secret tls otel-collector-tls --cert="$STATE/pki/otel-collector-tls.crt" \
    --key="$STATE/pki/otel-collector-tls.key" --dry-run=client -o yaml | kc apply -f - >/dev/null
  python3 -I - "$DEPLOY/infra/telemetry.yaml" <<'PY' | kc apply -f - >/dev/null
import sys, yaml
for each in yaml.safe_load_all(open(sys.argv[1])):
    if each["metadata"]["name"] != "otel-collector":
        continue
    name = each["metadata"]["name"] = "otel-collector-tls"
    if each["kind"] == "ConfigMap":
        config = yaml.safe_load(each["data"]["config.yaml"])
        config["receivers"]["otlp"]["protocols"]["http"]["tls"] = {
            "cert_file": "/run/tls/tls.crt", "key_file": "/run/tls/tls.key"}
        each["data"]["config.yaml"] = yaml.safe_dump(config)
    elif each["kind"] == "Service":
        each["spec"]["selector"] = {"app": name}
    else:
        spec = each["spec"]
        spec["selector"]["matchLabels"] = spec["template"]["metadata"]["labels"] = {"app": name}
        pod = spec["template"]["spec"]
        pod.pop("affinity")
        pod["tolerations"] = [{"operator": "Exists"}]
        pod["volumes"] = [{"name": "config", "configMap": {"name": name}},
                          {"name": "tls", "secret": {"secretName": name, "defaultMode": 0o444}}]
        pod["containers"][0]["volumeMounts"].append({"name": "tls", "mountPath": "/run/tls", "readOnly": True})
    print("---")
    print(yaml.safe_dump(each))
PY
  # As the first collector's: the pipelines' namespaces may send to it.
  kc apply -f - >/dev/null <<'NP'
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: { name: clients-to-otel-collector-tls, namespace: sdh-infra }
spec:
  podSelector: { matchLabels: { app: otel-collector-tls } }
  policyTypes: [Ingress]
  ingress:
    - from: [{ namespaceSelector: { matchLabels: { sdh.smiledigitalhealth.com/infra-client: "true" } } }]
      ports: [{ port: 4318 }]
NP
  infra rollout status deploy/otel-collector-tls --timeout=180s >/dev/null
}

oc_step() { [[ " ${SDH_OBS_STEPS:-1 2 3 4 5 6 7} " == *" $1 "* ]]; }  # whether it is to be run
oc_step_1() {
  say "1. The sample documents, each to gold or a failure; their traces"
  for doc in "$ROOT"/connector-core/src/test/resources/ccda/*.xml; do
    oc_doc "$work/doc.xml" "$doc"
    id="$(oc_push "$work/doc.xml")"; [[ -n "$id" ]] || { lb_fail "$(basename "$doc") wasn't landed"; continue; }
    ids+=("$id")
  done
  in_list="$(printf "'%s'," "${ids[@]}")"; in_list="${in_list%,}"
  # Not every sample is one split and convert pass; the first, a CCD, is.
  wait_for 600 oc_ended "$in_list" 8 || lb_fail "fewer than 8 of ${#ids[@]} documents ended at transform"
  list="$(lb_db "SELECT item_id FROM transform_$x.stage_item WHERE item_id IN ($in_list) AND done >= 1")"
  sleep 45   # the spans' and the collectors' batches
  # shellcheck disable=SC2086
  python3 -I "$ROOT/scripts/telemetry-search.py" traces $list && lb_ok "each document's trace has all four stages" \
    || lb_fail "a document's trace isn't whole"
}

oc_step_2() {
  say "2. Faults that leave the pipeline running"
  oc_tls_collector || lb_fail "the TLS collector didn't start"
  # Landing: its certificate good for 5 days, a second CA for 20, that CA's list for 4 hours, and none to be had for the
  # producers' own CA; its clean-up every 2 hours, so it seems to have stopped.
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 20 -subj "/O=SDH Sandbox/CN=Drill CA" \
    -addext "keyUsage=critical,keyCertSign,cRLSign" -keyout "$work/ca2.key" -out "$work/ca2.crt" 2>/dev/null
  cat "$STATE/pki/ca.crt" "$work/ca2.crt" > "$work/cas.pem"
  : > "$work/index"; echo 01 > "$work/crlnumber"
  printf '[ca]\ndefault_ca=d\n[d]\ndatabase=%s/index\ncrlnumber=%s/crlnumber\ndefault_md=sha256\n' "$work" "$work" \
    > "$work/ca.cnf"
  openssl ca -config "$work/ca.cnf" -gencrl -crlhours 4 -cert "$work/ca2.crt" -keyfile "$work/ca2.key" \
    -out "$work/ca2.crl" 2>/dev/null || lb_fail "no revocation list made"
  openssl x509 -req -in <(openssl req -new -key "$STATE/pki/landing-$p.key" -subj "/O=SDH Sandbox/CN=landing.$n.svc") \
    -CA "$STATE/pki/ca.crt" -CAkey "$STATE/pki/ca.key" -set_serial "0x$(openssl rand -hex 8)" -days 5 \
    -extfile <(printf 'extendedKeyUsage=serverAuth\nsubjectAltName=DNS:landing.%s.svc\n' "$n") \
    -out "$work/landing.crt" 2>/dev/null
  oc_key landing "tls.crt=$work/landing.crt" "producers-ca.pem=$work/cas.pem" "drill.crl=$work/ca2.crl"
  oc_set landing SDH_LANDING_HTTP_MTLS_CRL=/run/secrets/drill.crl SDH_LANDING_HTTP_MTLS_SOFTFAIL=true \
    "SDH_LANDING_HTTP_MTLS_CRLURLS=http://postgres.sdh-infra.svc:9/none.crl" SDH_MAINTENANCE_INTERVAL=2h SDH_MAINTENANCE_MANIFESTS=2h
  oc_up landing
  # Split: an archive that isn't there, and a data boundary no other stage has.
  oc_set split "SDH_TELEMETRY_JOURNAL_ARCHIVE_LOCATION=s3://sdh-no-such-bucket/$p" SDH_COMPLIANCE_BOUNDARY=CA \
    SDH_COMPLIANCE_LOCATIONS=cluster=CA,sdh-test-issuer.invalid=CA   # the second for its control API's sign-in
  oc_up split
  # Convert: an old key for an hour more, and its telemetry over TLS under a private CA.
  ec_key "$STATE/keys/$p-convert-inbox-2" "$(secret "convert-inbox-2-passphrase-$p")"
  oc_key convert "drill-old.pem=$STATE/keys/$p-convert-inbox-2.pem" "otel-ca.pem=$STATE/pki/ca.crt" \
    "otel-ca-other.pem=$work/ca2.crt"
  # First with another CA: the collector must not be trusted.
  oc_set convert SDH_TELEMETRY_OTLP_ENDPOINT=https://otel-collector-tls.sdh-infra.svc:4318 \
    SDH_TELEMETRY_OTLP_TRUSTEDCAS=/run/secrets/otel-ca-other.pem
  oc_up convert
  wait_for 180 logged "$n" deploy/convert "PKIX path|unable to find valid certification path|SSLHandshakeException" \
    && lb_ok "a collector whose certificate another CA signed is refused" \
    || lb_fail "no refusal of a collector whose certificate another CA signed"
  oc_set convert SDH_TELEMETRY_OTLP_ENDPOINT=https://otel-collector-tls.sdh-infra.svc:4318 \
    SDH_TELEMETRY_OTLP_TRUSTEDCAS=/run/secrets/otel-ca.pem \
    "SDH_CRYPTO_KEYS_OVERLAP_UNTIL=$(date -u -d '+3 hours' +%Y-%m-%dT%H:%M:%SZ)" \
    "SDH_CRYPTO_KEYS_OVERLAP_INBOX_KID=convert-$p-inbox-2" SDH_CRYPTO_KEYS_OVERLAP_INBOX_PEM=/run/secrets/drill-old.pem \
    "SDH_CRYPTO_KEYS_OVERLAP_INBOX_PASSPHRASE=$(secret "convert-inbox-2-passphrase-$p")"
  oc_up convert
  oc_tls_metrics() {  # metrics from convert less than a minute old, which only the TLS collector can have brought
    ! logged "$n" deploy/convert "Failed to export" && python3 -I -c 'import json, sys, urllib.parse, urllib.request
query = "time() - max(timestamp(target_info{job=\"%s/convert-stage\"}))" % sys.argv[1]
answer = json.load(urllib.request.urlopen("http://127.0.0.1:19090/api/v1/query?query=" + urllib.parse.quote(query)))
sys.exit(not float(answer["data"]["result"][0]["value"][1]) < 60)' "$p"
  }
  sleep 90   # past what the pods before it sent
  wait_for 120 oc_tls_metrics && lb_ok "convert's telemetry arrives over TLS under a private CA" \
    || lb_fail "convert's telemetry doesn't arrive over TLS"
  # Transform: a feed file signed by a stranger, a restriction whose passes are never noted, a patient with no
  # identifier; and messages no stage signed; and documents that aren't any.
  oc_set transform SDH_MAINTENANCE_INTERVAL=1m
  oc_up transform
  t0=$SECONDS
  lbx_cmd_drill refused || lb_fail "the refused feed file"
  lbx_cmd_drill stuck || lb_fail "the register's drill"
  printf 'urn:oid:2.999|observability-%s' "$run" > "$work/one.id"
  lbx_cmd_add "observability-$run=$work/one.id" || lb_fail "the restriction"
  python3 -I - "$OC_SAMPLE" "$work/unnamed.xml" "$run" <<'PY'
import pathlib, re, sys
text = pathlib.Path(sys.argv[1]).read_text()
role = re.search(r"<patientRole[^>]*>.*?</patientRole>", text, re.S)
body = re.sub(r"<id\s[^>]*/>", "", role.group(0)).replace(">", '><id nullFlavor="UNK"/>', 1)
pathlib.Path(sys.argv[2]).write_text(text[:role.start()] + body + text[role.end():] + f"<!-- {sys.argv[3]} -->")
PY
  oc_push "$work/unnamed.xml" >/dev/null || lb_fail "the document with no identifier"
  for s in landed split records; do
    infra exec -i kafka-0 -- sh -c "/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic $p.$s" \
      <<<"not a message of this pipeline" >/dev/null 2>&1 || lb_fail "no message put on $p.$s"
  done
  for s in $(seq 45); do   # more than one a minute over the half hour
    echo "<!-- $run $s --><ClinicalDocument>" > "$work/bad.xml"; oc_push "$work/bad.xml" >/dev/null || true
  done
  oc_expect 45 heartbeat:SdhWatchdog page:SdhMessageRejected page:SdhComplianceOff warn:SdhConsentFeedRefused \
    warn:SdhPatientsUnfindable page:SdhCertificateExpiresSoon:landing-connector \
    warn:SdhCertificateExpiring:landing-connector page:SdhRevocationListLapsing \
    warn:SdhClientRevocationUnavailable warn:SdhCrlFetchFailing warn:SdhKeyOverlapEnding \
    page:SdhAuditArchiveBehind:file-connector warn:SdhRestrictionResolvingTooLong warn:SdhFailuresOpen \
    warn:SdhFailuresRising
  echo "     $(((SECONDS - t0) / 60)) minutes"
  lbx_cmd_drill-end || lb_fail "the register's drill isn't undone"
  lbx_cmd_withdraw "observability-$run" || true
}

oc_step_3() {
  say "3. The audit journal held, and the lockbox's register unreadable"
  infra exec postgres-0 -- env PGAPPNAME=observability-check psql -U postgres -d sdh -qAt \
    -c "BEGIN; LOCK TABLE split_$x.sdh_audit_event IN SHARE ROW EXCLUSIVE MODE; SELECT pg_sleep(480); COMMIT" \
    >/dev/null 2>&1 & OC_LOCK=$!
  lbx_cmd_drill unreadable || lb_fail "the register's drill"
  oc_expect 15 page:SdhAuditJournalBehind:file-connector page:SdhRestrictionsUnavailable:transform-stage
  lbx_cmd_drill-end || lb_fail "the register's drill isn't undone"
  wait "$OC_LOCK" || true; OC_LOCK=
}

oc_step_4() {
  say "4. The broker down"
  oc_kafka 0
  oc_expect 14 page:SdhInputUnreachable
  oc_kafka 3
  infra rollout status statefulset/kafka --timeout=300s >/dev/null || lb_fail "the broker didn't come back"
}

oc_step_5() {
  say "5. Convert refused by its compliance profile, so down, while documents go on arriving"
  oc_set convert SDH_COMPLIANCE_PROFILE=hipaa
  oc_expect 45 warn:SdhStartRefused page:SdhStageDown:convert-stage page:SdhNoProgress:transform-stage
  ! oc_sent page SdhNoProgress convert-stage && ! oc_sent warn SdhTelemetryMissing convert-stage \
    && lb_ok "what follows from convert being down was held back" || lb_fail "what follows from convert being down was sent"
  oc_set convert SDH_COMPLIANCE_PROFILE
}

oc_refusals() {  # alone as step "refusals"
  # Split's control API: calls with no credential, and calls by someone without the permission.
  if lineage_controls_up; then
    kc -n "$n" port-forward svc/sdh-control-split 18453:8443 >/dev/null 2>&1 &
    sleep 5
    python3 -I "$ROOT/scripts/control-refusals.py" https://localhost:18453 "$STATE/pki/ca.crt" \
      "$STATE/keys/$HARNESS-issuer.pem" "$HARNESS-issuer" || lb_fail "the control API's refusals"
    unforward 18453
    oc_expect 14 warn:SdhSignInsRefused warn:SdhCallsDenied
  else lb_fail "split's control API didn't start"
  fi
  lineage_controls_down >/dev/null
}

oc_step_6() {
  say "6. What operators do that is alerted on, with every stage after landing stopped"
  for s in split convert transform; do oc_hold "$s"; done
  wait_for 420 lineage_workers_held "$n" || lb_fail "split and convert didn't stop"
  wait_for 420 transform_held "$p" || lb_fail "transform didn't stop"
  local item; item="$(lb_db "SELECT item_id FROM split_$x.split_item WHERE state = 'COMPLETED' ORDER BY item_id DESC LIMIT 1")"
  # A break-glass is asked for only under a profile: on for this command, while split has no pod.
  oc_set split SDH_TELEMETRY_JOURNAL_ARCHIVE_LOCATION SDH_COMPLIANCE_PROFILE=hipaa \
    "SDH_COMPLIANCE_WAIVE_CLIFOUREYES=the sandbox has one operator"
  lbx_oneoff split restore --item-id "$item" --to /tmp --plaintext --ticket "OBS-$run" > "$work/restore.txt" 2>&1 \
    || { lb_fail "the plaintext restore"; tail -3 "$work/restore.txt"; }
  oc_set split SDH_COMPLIANCE_PROFILE SDH_COMPLIANCE_WAIVE_CLIFOUREYES
  OC_ROW="$(lb_db "SELECT chain_id, seq, severity FROM split_$x.sdh_audit_event WHERE severity = 'INFO'
    ORDER BY at DESC LIMIT 1")"
  lb_db "UPDATE split_$x.sdh_audit_event SET severity = 'WARN' WHERE chain_id = '${OC_ROW%%|*}'
    AND seq = $(cut -d'|' -f2 <<<"$OC_ROW")" >/dev/null
  lbx_oneoff split audit-verify > "$work/verify.txt" 2>&1 || true
  lb_db "UPDATE split_$x.sdh_audit_event SET severity = 'INFO' WHERE chain_id = '${OC_ROW%%|*}'
    AND seq = $(cut -d'|' -f2 <<<"$OC_ROW")" >/dev/null && OC_ROW=
  # A new warning waits up to 10 minutes for its pipeline's next message (alertmanager.yml, group_interval).
  oc_expect 14 page:SdhBreakGlass warn:SdhPlaintextRestored page:SdhAuditChanged
  oc_refusals
  if oc_step 2; then   # step 2's faults that take over an hour to show
    oc_expect 80 warn:SdhDataBoundariesDiffer warn:SdhDutiesStopped:landing-connector
  fi
}

oc_step_7() {
  say "7. No stage after landing while documents go on arriving"
  for s in split convert transform; do oc_hold "$s"; done
  t0=$SECONDS
  oc_expect 80 page:SdhPipelineStopped
  echo "     $(((SECONDS - t0) / 60)) minutes"
}

oc_steps() {
  local ids=() id doc list in_list t0 since s n; n="$(ns "$p")"
  since="$(date +%s)"
  oc_step 1 && oc_step_1
  oc_feed & OC_FEED=$!
  for s in 2 3 4 5 6 7; do
    if oc_step "$s"; then "oc_step_$s"; fi
  done
  if oc_step refusals; then say "Calls the control API refuses"; oc_refusals; fi
  say "8. The pipeline going again, and nothing of a patient in the telemetry"
  killtree "$OC_FEED"; OC_FEED=
  oc_restore
  oc_doc "$work/last.xml"; id="$(oc_push "$work/last.xml")"
  wait_for 900 oc_ended "'$id'" 1 && lb_ok "a document pushed after it all is in gold" || lb_fail "a last document isn't in gold"
  python3 -I "$ROOT/scripts/telemetry-search.py" patients "$since" "$ROOT"/connector-core/src/test/resources/ccda/*.xml \
    && lb_ok "no patient's detail in the telemetry" || lb_fail "a patient's detail, or nothing searched"
  oc_document_left
}
oc_document_left() {  # every document fed is through: none was lost to the faults
  local fed left; fed="$(grep -c . "$OC_OUT/fed")"
  oc_left() {
    left="$(sort -u "$OC_OUT/fed" | sed "s/.*/'&'/" | paste -sd, | { read -r l; lb_db "SELECT $fed - count(*)
      FROM transform_$x.stage_item WHERE done >= 1 AND item_id IN ($l)"; })"
    [[ "$left" == 0 ]]
  }
  wait_for 1200 oc_left && lb_ok "all $fed documents fed during the faults ended at transform" \
    || lb_fail "$left of $fed documents fed during the faults haven't ended at transform"
}

observability_check() {
  local p="$GATEWAY_PIPELINE" x run work status=0
  x="$(prefix "$p")"; run="$(date -u +%m%d%H%M%S)"
  [[ "${1:-}" == undo ]] || : "${SDH_ALERT_TOOLS:?a folder with loki, prometheus and alertmanager}"
  OC_OUT="${SDH_OBS_OUT:-$STATE/observability-$run}"; mkdir -p "$OC_OUT"
  OC_SAMPLE="$ROOT/connector-core/src/test/resources/ccda/alice-newman-uscdi-v3.xml"
  work="$(mktemp -d)"
  lockbox_helpers
  export SDH_PIPELINE="$p" SDH_POC_STATE="$STATE" SDH_ONEOFF_MEMORY=768Mi SDH_LOCKBOX_WAIT_MIN=10
  # shellcheck source=deploy/aws/k8s/pipeline/lockbox.sh
  source "$ROOT/deploy/aws/k8s/pipeline/lockbox.sh"
  lbx_kc() { kc "$@"; }
  lbx_put() { lb_put "$1" "$2"; }
  if [[ "${1:-}" == undo ]]; then oc_restore; rm -rf "$work"; return "$status"; fi
  say "Observability on pipeline $p, run $run, results in $OC_OUT"
  oc_forwards & local forwards=$!
  sleep 5
  python3 -I "$ROOT/scripts/alert-watch.py" "$SDH_ALERT_TOOLS" "$OC_OUT/alerts.jsonl" & local watch=$!
  trap 'exit 1' TERM INT
  trap 'oc_restore; kill $watch; killtree $forwards; unforward 19090 18333; trap - EXIT' EXIT
  lb_store_up || true
  oc_steps || status=1
  kill -0 "$watch" 2>/dev/null || lb_fail "the alert rules' programs stopped"
  trap - EXIT
  oc_restore >/dev/null
  kill "$watch"; killtree "$forwards"; unforward 19090 18333
  python3 -I -c 'import datetime, sys
beats = [datetime.datetime.fromisoformat(line.strip()) for line in open(sys.argv[1])]
gap = max([(b - a).total_seconds() for a, b in zip(beats, beats[1:])] or [0])   # a short run has one
print(f"  {len(beats)} heartbeats, at most {gap:.0f} seconds apart")
sys.exit(not beats or gap > 420)' "$OC_OUT/alerts.jsonl.heartbeats" || lb_fail "the heartbeat missed a beat"
  say "Every alert sent for pipeline $p, and how often"
  python3 -I -c 'import collections, json, sys
sent = collections.Counter((a["receiver"], a["alert"], a["stage"] or "") for a in map(json.loads, open(sys.argv[1]))
                           if a["status"] == "firing" and a["pipeline"] in (sys.argv[2], None))
for (receiver, alert, stage), n in sorted(sent.items()): print(f"  {receiver:9} {alert:34} {stage:18} {n}")' \
    "$OC_OUT/alerts.jsonl" "$p"
  rm -rf "$work"
  if ((status)); then say "observability-check FAILED"; else say "observability-check PASSED"; fi
  return "$status"
}
