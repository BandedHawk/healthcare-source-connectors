#!/usr/bin/env python3
"""Tries the reference security rules and alert delivery with real tools, locally (OBSERVABILITY.md §6.4 and 6.5).

Starts Loki, Prometheus and Alertmanager from the programs given, on loopback ports and in a temporary folder, and a
receiver that notes what it is sent. Then it sends Loki made-up audit events, as a stage's OTLP export has them: one
pipeline whose events should raise every rule, one just short of each. It checks that each alert reaches the receiver of
its severity and no other, that the quiet pipeline raises none, that a cause holds back what follows from it, that no
security alert is ever held back, and that the heartbeat arrives.

  alert-delivery-check.py BIN     a folder with loki, prometheus and alertmanager (tried: 3.7.8, 3.15.0, 0.35.1)

Waits are shortened in copies of the files: the rules' interval and Alertmanager's group waits. SdhNoAuditEvents waits
5 hours, so its expression is asked instead, before any event. About a minute. Run with python3 -I.
"""
import http.server
import json
import pathlib
import re
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

REFERENCE = pathlib.Path(__file__).resolve().parent.parent / "deploy" / "reference"
LOKI, PROMETHEUS, ALERTMANAGER, RECEIVER = (f"127.0.0.1:{port}" for port in (13199, 19199, 19193, 19198))
LOUD, QUIET = "loud", "quiet"

# Each rule's events: how many, the event and its fields; first those that raise it, then those just short of it.
EVENTS = {
    "SdhAuditChanged": ([(1, "admin.audit_verify", {"sdh.outcome": "changed"})],
                        [(1, "admin.audit_verify", {"sdh.outcome": "intact"}),
                         (1, "admin.accounting_verify", {"sdh.outcome": "intact"})]),
    "SdhMessageRejected": ([(1, "stage.message_rejected", {})], [(1, "stage.unreadable_version", {})]),
    "SdhStateTampered": ([(1, "intake.unreachable", {"sdh.error_code": "CHECKPOINT_TAMPERED"})],
                         [(1, "intake.unreachable", {"sdh.error_code": "SOURCE_UNREACHABLE"})]),
    "SdhBreakGlass": ([(1, "admin.break_glass", {})], [(1, "admin.failures", {})]),
    "SdhComplianceOff": ([(1, "compliance.off", {})], [(1, "compliance.waived", {})]),
    "SdhStartRefused": ([(1, "compliance.refused", {})], []),
    "SdhProcessesStopping": ([(3, "connector.fatal", {}), (2, "lease.lost", {})], [(4, "connector.fatal", {})]),
    "SdhLabelsLowered": ([(1, "labels.changed", {"sdh.outcome": "lowered"})],
                         [(1, "labels.changed", {"sdh.outcome": "raised"})]),
    "SdhSignInsRefused": ([(11, "control.unauthenticated", {})], [(10, "control.unauthenticated", {})]),
    "SdhCallsDenied": ([(6, "control.restore", {"sdh.decision": "denied", "sdh.operator": "one"})],
                       [(5, "control.restore", {"sdh.decision": "denied", "sdh.operator": "one"}),
                        (5, "control.failures", {"sdh.decision": "denied", "sdh.operator": "two"}),
                        (9, "control.failures", {"sdh.decision": "allowed", "sdh.operator": "one"})]),
    "SdhNetworkRefused": ([(1, "control.network_refused", {})], []),
    "SdhPlaintextRestored": ([(1, "admin.restore", {"sdh.outcome": "plaintext"})],
                             [(1, "admin.restore", {"sdh.outcome": "sealed"})]),
    "SdhRestrictionOverridden": ([(1, "restriction.overridden", {})], [(1, "restriction.accessed", {})]),
    "SdhPurgeFailed": ([(1, "data.purge_failed", {})], []),
    "SdhKeyChangeFailed": ([(1, "keys.rekey_failed", {})], [(1, "keys.rekeyed", {})]),
}

LOKI_CONFIG = """
auth_enabled: false
server: { http_listen_address: 127.0.0.1, http_listen_port: 13199, grpc_listen_address: 127.0.0.1,
          grpc_listen_port: 13198 }
common:
  instance_addr: 127.0.0.1
  path_prefix: WORK/loki
  storage: { filesystem: { chunks_directory: WORK/loki/chunks, rules_directory: WORK/rules } }
  replication_factor: 1
  ring: { kvstore: { store: inmemory } }
schema_config:
  configs:
    - { from: 2020-10-24, store: tsdb, object_store: filesystem, schema: v13, index: { prefix: index_, period: 24h } }
ruler: { alertmanager_url: "http://127.0.0.1:19193", rule_path: WORK/ruler, evaluation_interval: 5s, poll_interval: 5s }
ingester: { lifecycler: { min_ready_duration: 1s } }
frontend: { address: 127.0.0.1 }
query_scheduler: { use_scheduler_ring: false }
analytics: { reporting_enabled: false }
"""

failures = []


def check(good, what):
    """Prints one check's result, and keeps a failure for the exit code."""
    print(("  ok   " if good else "  FAIL ") + what)
    if not good:
        failures.append(what)


def call(url, body=None):
    """The JSON a URL answers, None if it answers none; body, if given, is posted as JSON."""
    request = urllib.request.Request(url, None if body is None else json.dumps(body).encode(),
                                     {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=10) as reply:
        text = reply.read()
    try:
        return json.loads(text)
    except ValueError:
        return None


def wait(seconds, ready):
    """Whether ready() came true within so many seconds; a refused connection is not yet."""
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            if ready():
                return True
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(0.5)
    return False


def logs(pipeline, events):
    """The OTLP body that carries a pipeline's events."""
    def text(key, value):
        return {"key": key, "value": {"stringValue": value}}
    now = time.time_ns()
    records = []
    for count, event, fields in events:
        for _ in range(count):
            now += 1
            records.append({"timeUnixNano": str(now), "eventName": "sdh.audit." + event,
                            "body": {"stringValue": event},
                            "attributes": [text(key, value) for key, value in fields.items()]})
    return {"resourceLogs": [{"resource": {"attributes": [
        text("service.name", "transform-stage"), text("service.namespace", pipeline)]},
        "scopeLogs": [{"scope": {"name": "sdh.audit"}, "logRecords": records}]}]}


def main():
    """Runs the checks; exits 1 if one fails."""
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    programs = pathlib.Path(sys.argv[1]).resolve()
    received = []

    class Receiver(http.server.BaseHTTPRequestHandler):
        """Notes each alert sent, by the path it came to."""

        def do_POST(self):
            """Takes one webhook call."""
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            received.extend((self.path.strip("/"), alert["labels"]) for alert in body["alerts"]
                            if alert["status"] == "firing")
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            """Keeps the calls out of the output."""

    server = http.server.ThreadingHTTPServer(("127.0.0.1", int(RECEIVER.split(":")[1])), Receiver)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    security = (REFERENCE / "loki-security-rules.yaml").read_text()
    delivery = (REFERENCE / "alertmanager.yml").read_text()
    severity = dict(re.findall(r"- alert: (\w+)\n(?:.*\n)*?\s+labels: \{ severity: (\w+) \}", security))

    with tempfile.TemporaryDirectory() as folder:
        work = pathlib.Path(folder)
        for name in ("page", "warn", "heartbeat"):
            (work / f"{name}-url").write_text(f"http://{RECEIVER}/{name}")
        delivery = delivery.replace("/etc/alertmanager/secrets", folder)
        (work / "alertmanager.yml").write_text(re.sub(r"(group_wait|group_interval): \w+", r"\1: 2s", delivery))
        (work / "rules" / "fake").mkdir(parents=True)
        (work / "rules" / "fake" / "security.yaml").write_text(security.replace("interval: 1m", "interval: 5s"))
        (work / "loki.yml").write_text(LOKI_CONFIG.replace("WORK", folder))
        (work / "prometheus-rules.yaml").write_text((REFERENCE / "prometheus-rules.yaml").read_text())
        (work / "prometheus.yml").write_text(
            "global: { evaluation_interval: 5s }\nrule_files: [prometheus-rules.yaml]\n"
            f"alerting: {{ alertmanagers: [ {{ static_configs: [ {{ targets: ['{ALERTMANAGER}'] }} ] }} ] }}\n")
        commands = [["loki", f"-config.file={work}/loki.yml"],
                    ["alertmanager", f"--config.file={work}/alertmanager.yml", f"--storage.path={work}/am",
                     f"--web.listen-address={ALERTMANAGER}", "--cluster.listen-address="],
                    ["prometheus", f"--config.file={work}/prometheus.yml", f"--storage.tsdb.path={work}/prometheus",
                     f"--web.listen-address={PROMETHEUS}"]]
        running = []
        try:
            for command in commands:
                log = open(work / f"{command[0]}.log", "w")
                running.append(subprocess.Popen([str(programs / command[0])] + command[1:], stdout=log, stderr=log,
                                                cwd=folder))
            up = [wait(60, lambda at=at: call(f"http://{at}") is None) for at in
                  (f"{LOKI}/ready", f"{ALERTMANAGER}/-/ready", f"{PROMETHEUS}/-/ready")]
            check(all(up), "Loki, Alertmanager and Prometheus start on the reference files")
            if not all(up):
                for command in commands:
                    print((work / f"{command[0]}.log").read_text()[-1500:])
                return

            silent = re.search(r"alert: SdhNoAuditEvents\n\s+expr: \|\n\s+(.*)\n", security).group(1)
            answer = call(f"http://{LOKI}/loki/api/v1/query?" + urllib.parse.urlencode({"query": silent}))
            check(len(answer["data"]["result"]) == 1, "SdhNoAuditEvents's condition holds while Loki has no event")

            # The metric alerts whose holding back is tried, as Prometheus would send them.
            call(f"http://{ALERTMANAGER}/api/v2/alerts", [
                {"labels": {"alertname": name, "service_namespace": LOUD, "job": job, "severity": level}}
                for name, job, level in (("SdhPipelineStopped", "", "page"), ("SdhNoProgress", "a", "page"),
                                         ("SdhBacklogGrowing", "b", "warn"), ("SdhAuditJournalBehind", "a", "page"))])
            call(f"http://{LOKI}/otlp/v1/logs", logs(LOUD, [e for loud, _ in EVENTS.values() for e in loud]))
            call(f"http://{LOKI}/otlp/v1/logs", logs(QUIET, [e for _, quiet in EVENTS.values() for e in quiet]))

            def sent(pipeline):
                return {(where, labels["alertname"]) for where, labels in list(received)
                        if labels.get("service_namespace") == pipeline}
            expected = {(severity[name], name) for name in EVENTS}
            wait(60, lambda: expected <= sent(LOUD) and any(w == "heartbeat" for w, _ in received))
            time.sleep(12)
            for name in EVENTS:
                check({w for w, n in sent(LOUD) if n == name} == {severity[name]},
                      f"{name} reaches {severity[name]}, and nowhere else")
            check(not sent(QUIET), "events just short of each rule raise nothing"
                  + "".join(sorted(f" {name}" for _, name in sent(QUIET))))
            answer = call(f"http://{LOKI}/loki/api/v1/query?" + urllib.parse.urlencode({"query": silent}))
            check(not answer["data"]["result"], "SdhNoAuditEvents's condition ends once events arrive")
            check(set(EVENTS) | {"SdhNoAuditEvents"} == set(severity), "every security rule was tried")
            keys = {key for _, labels in received if labels["alertname"] in EVENTS for key in labels}
            check(keys == {"alertname", "service_namespace", "severity"}, "a security alert names only its pipeline")
            names = {name for _, name in sent(LOUD)}
            check({"SdhPipelineStopped", "SdhAuditJournalBehind"} <= names, "a cause, and a page of its own, are sent")
            check(not {"SdhNoProgress", "SdhBacklogGrowing"} & names, "what follows from the cause is held back")
            check({w for w, labels in received if labels["alertname"] == "SdhWatchdog"} == {"heartbeat"},
                  "Prometheus's heartbeat reaches heartbeat, and nowhere else")
            loaded = [rule["health"] for group in call(f"http://{PROMETHEUS}/api/v1/rules")["data"]["groups"]
                      for rule in group["rules"]]
            check(loaded and set(loaded) == {"ok"}, f"Prometheus runs all {len(loaded)} metric rules without an error")
        finally:
            for process in running:
                process.terminate()
            for process in running:
                process.wait(30)
    print("FAILED" if failures else "PASSED")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
