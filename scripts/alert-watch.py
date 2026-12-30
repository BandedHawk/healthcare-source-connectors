#!/usr/bin/env python3
"""Runs the reference alert rules and delivery against a sandbox's telemetry, and notes every alert sent.

  alert-watch.py BIN OUT     BIN: a folder with loki, prometheus and alertmanager (as alert-delivery-check.py)

scripts/sandbox.sh observability-check runs it on this machine, beside the cluster, with forwards to the sandbox's
Prometheus (19090) and Loki's gRPC (19095). A Prometheus of its own evaluates prometheus-rules.yaml over the sandbox's
metrics, read remotely, and a Loki ruler loki-security-rules.yaml over its stored events. Both send to an Alertmanager
under alertmanager.yml, whose receivers are this script. The three files are used as they are, with their own times;
only the receivers' addresses are filled in. Each alert sent is a line of OUT: when, to which receiver, its status, name,
pipeline and stage. Stops on SIGTERM. Run with python3 -I.
"""
import datetime
import http.server
import json
import pathlib
import signal
import subprocess
import sys
import tempfile
import threading

REFERENCE = pathlib.Path(__file__).resolve().parent.parent / "deploy" / "reference"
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
ruler:
  alertmanager_url: http://127.0.0.1:19193
  rule_path: WORK/ruler
  evaluation: { mode: remote, query_frontend: { address: "127.0.0.1:19095" } }
frontend: { address: 127.0.0.1 }
query_scheduler: { use_scheduler_ring: false }
analytics: { reporting_enabled: false }
"""
PROMETHEUS_CONFIG = """
global: { evaluation_interval: 30s }
rule_files: [prometheus-rules.yaml]
alerting: { alertmanagers: [ { static_configs: [ { targets: ["127.0.0.1:19193"] } ] } ] }
remote_read: [ { url: "http://127.0.0.1:19090/api/v1/read", read_recent: true } ]
"""


def main():
    """Runs until it is told to stop."""
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    programs = pathlib.Path(sys.argv[1]).resolve()
    out = open(sys.argv[2], "a", buffering=1)
    beats = open(sys.argv[2] + ".heartbeats", "a", buffering=1)

    class Receiver(http.server.BaseHTTPRequestHandler):
        """Notes each alert sent, by the path it came to; of the heartbeat, the first (OUT.heartbeats has the time of each)."""

        def do_POST(self):
            """Takes one webhook call."""
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            now = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
            for alert in body["alerts"]:
                labels = alert["labels"]
                if labels["alertname"] == "SdhWatchdog":
                    beats.write(now + "\n")
                    if beats.tell() > len(now) + 1:
                        continue
                out.write(json.dumps({"at": now, "receiver": self.path.strip("/"), "status": alert["status"],
                                      "alert": labels["alertname"], "pipeline": labels.get("service_namespace"),
                                      "stage": (labels.get("job") or "").rpartition("/")[2] or None,
                                      "since": alert["startsAt"][:19]}) + "\n")
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            """Keeps the calls out of the output."""

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 19198), Receiver)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    with tempfile.TemporaryDirectory() as folder:
        work = pathlib.Path(folder)
        for name in ("page", "warn", "heartbeat"):
            (work / f"{name}-url").write_text(f"http://127.0.0.1:19198/{name}")
        (work / "alertmanager.yml").write_text(
            (REFERENCE / "alertmanager.yml").read_text().replace("/etc/alertmanager/secrets", folder))
        (work / "rules" / "fake").mkdir(parents=True)
        (work / "rules" / "fake" / "security.yaml").write_text((REFERENCE / "loki-security-rules.yaml").read_text())
        (work / "prometheus-rules.yaml").write_text((REFERENCE / "prometheus-rules.yaml").read_text())
        (work / "loki.yml").write_text(LOKI_CONFIG.replace("WORK", folder))
        (work / "prometheus.yml").write_text(PROMETHEUS_CONFIG)
        commands = [["loki", f"-config.file={work}/loki.yml"],
                    ["alertmanager", f"--config.file={work}/alertmanager.yml", f"--storage.path={work}/am",
                     "--web.listen-address=127.0.0.1:19193", "--cluster.listen-address="],
                    ["prometheus", f"--config.file={work}/prometheus.yml", f"--storage.tsdb.path={work}/prometheus",
                     "--web.listen-address=127.0.0.1:19199"]]
        running = []
        done = threading.Event()
        signal.signal(signal.SIGTERM, lambda *_: done.set())
        signal.signal(signal.SIGINT, lambda *_: done.set())
        try:
            for command in commands:
                log = open(f"{sys.argv[2]}.{command[0]}.log", "w")
                running.append(subprocess.Popen([str(programs / command[0])] + command[1:], stdout=log, stderr=log,
                                                cwd=folder))
            while not done.wait(5):
                for command, process in zip(commands, running):
                    if process.poll() is not None:
                        sys.exit(f"{command[0]} stopped: see {sys.argv[2]}.{command[0]}.log")
        finally:
            for process in running:
                process.terminate()
            for process in running:
                process.wait(60)


if __name__ == "__main__":
    main()
