#!/usr/bin/env python3
"""The sandbox's soak: a steady feed, a sampler, pod kills on a timer, and a verdict (docs/SOAK-TESTS.md §3).

scripts/sandbox.sh soak runs this (scripts/soak.sh sets the clocks first and puts them back after):

  soak.py run <run dir>       feeds, samples and kills as <run dir>/plan.json says, until its time is up
  soak.py settle <run dir>    waits for what was fed to end at transform, sampling on
  soak.py verdict <run dir>   judges the run: verdict.txt, and report.html with the plots; exits 1 if anything failed

The run directory, each file one JSON object a line and only ever added to, so a run that is cut short can be judged:

  plan.json      the rate, the hours, the pipeline and the clocks set for the run
  feed.jsonl     each push: when, and the item ID landing acknowledged, or that it failed
  samples.jsonl  every sample_seconds: the pods, their processes, Postgres, Kafka, the buckets and the stages' own
                 counts, asked of each directly; what couldn't be asked is named in "missing"
  events.jsonl   each pod or node this run took away
  checks.jsonl   what scripts/soak.sh checked at the end: the gold check and the audit journals

Every check in the verdict is PASS, FAIL or NOT JUDGED: a run too short to show a leak says so, never PASS. Names of
pods, tables and topics, item IDs and numbers only: nothing here reads a document's content.
"""
import collections
import concurrent.futures
import datetime
import html
import json
import os
import pathlib
import random
import re
import signal
import statistics
import subprocess
import sys
import threading
import time
import urllib.parse

# A run uses the copy of this file in its run directory: the repository is then named by the environment.
ROOT = pathlib.Path(os.environ.get("SDH_SOAK_ROOT") or pathlib.Path(__file__).resolve().parent.parent)
SAMPLES = ROOT / "connector-core" / "src" / "test" / "resources" / "ccda"
NAMES = sorted(p.name for p in SAMPLES.glob("*.xml"))
if not NAMES:
    sys.exit(f"no samples in {SAMPLES}: set SDH_SOAK_ROOT to the repository")
STAGES = ("landing", "split", "convert", "transform")
INFRA = ("postgres", "kafka", "seaweedfs", "vault", "lgtm", "otel-collector")
MIB = 1024 * 1024
# The samples that break a rule of US Core or C-CDA, which transform fails as it should: each time, and no others.
FAILING = ("epic-inpatient-ccd-deidentified.xml", "master-ccd.xml", "myra-jones-v2.xml", "myra-jones-v7.xml",
           "uscdi-v3-all-mappings.xml")


def now():
    return time.time()


def stamp(at):
    return datetime.datetime.fromtimestamp(at, datetime.timezone.utc).strftime("%F %T")


def read_lines(path):
    """The objects of a JSON-lines file. A line cut short, as by a host that stopped, is left out."""
    found = []
    if path.exists():
        for line in path.read_text().splitlines():
            try:
                found.append(json.loads(line))
            except ValueError:
                pass
    return found


# ---------------------------------------------------------------------------------------------------- the sandbox

class Sandbox:
    """The cluster, asked through minikube's own kubectl."""

    def __init__(self, plan):
        self.plan = plan
        self.profile = plan["profile"]
        self.pipeline = plan["pipeline"]
        self.x = self.pipeline.replace("-", "_")

    def run(self, args, timeout=60, text=None):
        done = subprocess.run(args, capture_output=True, text=True, timeout=timeout, input=text, check=False)
        if done.returncode:
            raise OSError(f"{args[0]} exited {done.returncode}: {done.stderr.strip()[-200:]}")
        return done.stdout

    def kc(self, *args, timeout=60, text=None):
        return self.run(["minikube", "-p", self.profile, "kubectl", "--", *args], timeout, text)

    def infra(self, pod, *args, timeout=60, text=None):
        return self.kc("-n", "sdh-infra", "exec", *(["-i"] if text else []), pod, "--", *args, timeout=timeout,
                       text=text)

    def sql(self, query, timeout=60):
        out = self.infra("postgres-0", "psql", "-U", "postgres", "-d", "sdh", "-At", "-F", "|", text=query,
                         timeout=timeout)
        return [line.split("|") for line in out.splitlines() if line]

    def prometheus(self, query):
        out = self.infra("lgtm-0", "curl", "-sS", "--fail",
                         "http://localhost:9090/api/v1/query?query=" + urllib.parse.quote(query))
        return json.loads(out)["data"]["result"]

    def app(self, name):
        """A Deployment's or StatefulSet's name as the report gives it."""
        return {"splitter": "split", f"transform-{self.pipeline}": "transform"}.get(name, name)

    # -- what a sample asks

    def pods(self):
        found = []
        for pod in json.loads(self.kc("get", "pods", "-A", "-l", "app", "-o", "json"))["items"]:
            space = pod["metadata"]["namespace"]
            if space not in ("sdh-infra", "sdh-fhir", "sdh-producers", f"sdh-{self.pipeline}"):
                continue
            if any(o["kind"] == "Job" for o in pod["metadata"].get("ownerReferences", [])):
                continue
            state = (pod["status"].get("containerStatuses") or [{}])[0]
            ended = state.get("lastState", {}).get("terminated", {})
            limits = pod["spec"]["containers"][0].get("resources", {}).get("limits", {})
            found.append({"app": self.app(pod["metadata"]["labels"]["app"]), "pod": pod["metadata"]["name"],
                          "uid": pod["metadata"]["uid"], "node": pod["spec"].get("nodeName"),
                          "ready": bool(state.get("ready")), "restarts": state.get("restartCount", 0),
                          "reason": ended.get("reason"), "started": pod["status"].get("startTime"),
                          "limit": quantity(limits.get("memory"))})
        return found

    def usage(self, nodes):
        """Each pod's working set and resident memory in bytes, by its UID, as its kubelet counts them."""
        found = {}
        for node in nodes:
            summary = json.loads(self.kc("get", "--raw", f"/api/v1/nodes/{node}/proxy/stats/summary"))
            for pod in summary["pods"]:
                memory = pod.get("memory", {})
                found[pod["podRef"]["uid"]] = [memory.get("workingSetBytes"), memory.get("rssBytes")]
        return found

    PROCESSES = (r'for d in /proc/[0-9]*; do [ "$(cat $d/comm 2>/dev/null)" = java ] || continue; '
                 r'echo "$(tr "\n" " " < $d/cgroup)|$(sed -n "s/^Threads:[^0-9]*//p" $d/status)'
                 r'|$(ls $d/fd | wc -l)|$(ls -l $d/fd | grep -c socket:)"; done')

    def processes(self, nodes):
        """Each Java pod's threads, open files and open sockets, by its UID, from its node's /proc."""
        found = {}
        for node in nodes:
            out = self.run(["minikube", "-p", self.profile, "ssh", "-n", node, "--",
                            f"sudo sh -c '{self.PROCESSES}'"])
            found.update(processes_of(out))
        return found

    def postgres(self):
        x, one = self.x, {}
        row = self.sql("SELECT pg_database_size('sdh'), (SELECT coalesce(sum(size), 0) FROM pg_ls_waldir()),"
                       " (SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend'),"
                       " (SELECT coalesce(max(extract(epoch FROM now() - xact_start)), 0)::int FROM pg_stat_activity"
                       "  WHERE backend_type = 'client backend')")[0]
        one["bytes"], one["wal"], one["connections"], one["oldest_transaction"] = map(int, row)
        one["users"] = {user: int(count) for user, count in self.sql(
            "SELECT usename, count(*) FROM pg_stat_activity WHERE backend_type = 'client backend' GROUP BY 1")}
        one["tables"] = {f"{schema}.{table}": [int(size), int(live), int(dead)] for schema, table, size, live, dead
                         in self.sql("SELECT schemaname, relname, pg_total_relation_size(relid), n_live_tup,"
                                     f" n_dead_tup FROM pg_stat_user_tables WHERE schemaname LIKE '%\\_{x}'"
                                     " OR schemaname = 'public' ORDER BY 3 DESC LIMIT 40")}
        return one

    def kafka(self):
        """Each broker's logs on its disk, in bytes."""
        return {f"kafka-{i}": int(self.infra(f"kafka-{i}", "du", "-sk", "/var/lib/kafka/data/logs").split()[0]) * 1024
                for i in range(3)}

    def buckets(self):
        out = self.infra("statefulset/seaweedfs", "sh", "-c",
                         "echo s3.bucket.list | weed shell -master=localhost:9333")
        return {name: int(size) for name, size in re.findall(r"^\s*(sdh-[\w-]+)\s+size:(\d+)", out, re.M)}

    def disk(self):
        """The first node's disk, which holds every shared volume: used and size, in bytes."""
        out = self.infra("postgres-0", "df", "-Pk", "/var/lib/postgresql").splitlines()[-1].split()
        return [int(out[2]) * 1024, int(out[1]) * 1024]

    def duties(self, seconds):
        """How often each duty ran since the last sample, by stage, duty and result."""
        found = {}
        for one in self.prometheus("sum by (service_name, sdh_duty, sdh_result) (increase(sdh_duties_runs_total"
                                   f'{{service_namespace="{self.pipeline}"}}[{int(seconds)}s]))'):
            key = one["metric"]
            found["/".join((stage_of(key.get("service_name", "")), key["sdh_duty"], key["sdh_result"].lower()))] = \
                round(float(one["value"][1]), 2)
        return found

    def commits(self, seconds):
        """Each stage's commits since the last sample: how many, and their mean time in milliseconds."""
        found = {}
        # Landing and split time a table's commit, convert and transform a batch's as one of its phases.
        for metric, phase in (("sdh_commit_duration", ""), ("sdh_stage_phase_duration", ', sdh_phase="commit"')):
            count, total = ({one["metric"].get("service_name", ""): float(one["value"][1]) for one in self.prometheus(
                f"sum by (service_name) (increase({metric}_seconds_{part}"
                f'{{service_namespace="{self.pipeline}"{phase}}}[{int(seconds)}s]))')} for part in ("count", "sum"))
            for name in count.keys() & total.keys():
                if count[name] >= 1:
                    found.setdefault(stage_of(name), [round(count[name], 1), round(1000 * total[name] / count[name], 1)])
        return found

    def items(self, since):
        """The items landed since the run's start, by how far they are: IDs are version 7, so ordered by time."""
        x = self.x
        row = self.sql(f"SELECT (SELECT count(*) FROM split_{x}.split_item WHERE item_id >= '{since}'),"
                       f" (SELECT count(*) FROM split_{x}.split_item WHERE item_id >= '{since}'"
                       "   AND ended_at IS NOT NULL),"
                       f" (SELECT count(*) FROM convert_{x}.stage_item WHERE item_id >= '{since}'"
                       "   AND done >= expected),"
                       f" (SELECT count(*) FROM transform_{x}.stage_item WHERE item_id >= '{since}'"
                       "   AND done >= expected),"
                       f" (SELECT coalesce(sum(failed), 0) FROM transform_{x}.stage_item"
                       f"   WHERE item_id >= '{since}')")[0]
        return dict(zip(("landed", "split", "converted", "transformed", "failed"), map(int, row)))

    def periods(self):
        return [{"period": period, "standing": standing, "unexplained": unexplained == "t", "failures": int(failures)}
                for period, standing, unexplained, failures in self.sql(
                    "SELECT period, standing, unexplained, open_failures FROM"
                    f" control_{self.x}.sdh_accounting_period ORDER BY period")]


def stage_of(service):
    """A stage by its service.name, which its telemetry carries: the split stage's is its module's name."""
    for word, stage in (("landing", "landing"), ("file-connector", "split"), ("split", "split"), ("convert", "convert"),
                        ("transform", "transform"), ("fhir", "transform")):
        if word in service:
            return stage
    return service


def quantity(text):
    """A Kubernetes amount of memory in bytes, or None."""
    match = re.fullmatch(r"(\d+)(Ki|Mi|Gi|)", text or "")
    return int(match[1]) * {"": 1, "Ki": 1024, "Mi": MIB, "Gi": 1024 * MIB}[match[2]] if match else None


def processes_of(out):
    """{pod UID: [threads, files, sockets]} of the lines Sandbox.PROCESSES prints."""
    found = {}
    for line in out.splitlines():
        cgroup, *counts = line.strip().rsplit("|", 3)
        uid = re.search(r"pod([0-9a-f]{8}([-_][0-9a-f]{4}){3}[-_][0-9a-f]{12})", cgroup)
        if uid and len(counts) == 3 and all(c.isdigit() for c in counts):
            found[uid[1].replace("_", "-")] = [int(c) for c in counts]
    return found


def expected_failures(number):
    """How many records of the feed's document of a number transform should fail: the feed takes the samples in turn."""
    return int(NAMES[number % len(NAMES)] in FAILING)


def landed_at(item):
    """When an item was landed, which its version 7 UUID says."""
    return int(item.replace("-", "")[:12], 16) / 1000


def first_id(at):
    """The lowest version 7 UUID of a time."""
    digits = f"{int(at * 1000):012x}"
    return f"{digits[:8]}-{digits[8:]}-7000-8000-000000000000"


# ---------------------------------------------------------------------------------------------------- the run

class Soak:
    """A run: its feed, its samples and its kills, each in a thread that goes on when one of its calls fails."""

    def __init__(self, folder):
        self.folder = pathlib.Path(folder)
        self.plan = json.loads((self.folder / "plan.json").read_text())
        self.box = Sandbox(self.plan)
        self.done = threading.Event()
        self.lock = threading.Lock()

    def write(self, name, value):
        with self.lock, open(self.folder / name, "a") as out:
            out.write(json.dumps(value) + "\n")
            out.flush()
            os.fsync(out.fileno())

    def sample(self, seconds):
        """One sample. What can't be asked is left out and named, so that one service down loses only its own."""
        began, missing, taken = now(), [], {}
        try:
            nodes = self.box.kc("get", "nodes", "-o", "jsonpath={.items[*].metadata.name}").split()
        except (OSError, subprocess.SubprocessError):
            nodes = []
        asks = {"pods": self.box.pods, "usage": lambda: self.box.usage(nodes),
                "processes": lambda: self.box.processes(nodes), "postgres": self.box.postgres,
                "kafka": self.box.kafka, "buckets": self.box.buckets, "disk": self.box.disk,
                "duties": lambda: self.box.duties(seconds), "commits": lambda: self.box.commits(seconds),
                "items": lambda: self.box.items(first_id(self.plan["started"])), "periods": self.box.periods}
        with concurrent.futures.ThreadPoolExecutor(3) as pool:
            for name, answer in [(name, pool.submit(ask)) for name, ask in asks.items()]:
                try:
                    taken[name] = answer.result()
                except (OSError, subprocess.SubprocessError, ValueError, KeyError, IndexError, TypeError) as wrong:
                    missing.append(name)
                    print(f"  {stamp(now())} sample without {name}: {str(wrong)[:200]}", flush=True)
        for pod in taken.get("pods", []):
            pod["memory"], pod["rss"] = taken.get("usage", {}).get(pod["uid"], [None, None])
            pod["threads"], pod["files"], pod["sockets"] = \
                taken.get("processes", {}).get(pod["uid"], [None, None, None])
        taken.pop("usage", None), taken.pop("processes", None)
        self.write("samples.jsonl", {"at": round(began, 1), "seconds": round(seconds, 1), "missing": missing, **taken})
        return taken

    def sampler(self):
        every, last = self.plan["sample_seconds"], now() - self.plan["sample_seconds"]
        while True:
            began = now()
            self.sample(max(60, began - last))
            last = began
            if self.done.wait(max(1, every - (now() - began))):
                return

    def push(self, first, count):
        """Pushes count documents, spread over a minute, each a sample made its own by a comment."""
        pipeline = self.plan["pipeline"]
        script = f"""
cd /tmp/soak 2>/dev/null && [ -f ready ] || exit 42
i={first}
while [ $i -lt {first + count} ]; do
  set -- *.xml; shift $((i % $#))
  sed "s#</ClinicalDocument>#<!-- soak {self.plan['run']} $i --></ClinicalDocument>#" "$1" \\
    | curl -sS --fail --max-time 50 --cacert /etc/producer/ca.crt --cert /etc/producer/tls.crt \\
      --key /etc/producer/tls.key -H "Content-Type: application/octet-stream" --data-binary @- \\
      "https://landing.sdh-{pipeline}.svc:8443/intakes/{pipeline}/items" 2>/dev/null || printf failed
  echo " #$i"
  i=$((i + 1)); sleep {max(0, 60 / count - 1):.2f}
done"""
        args = ["minikube", "-p", self.plan["profile"], "kubectl", "--", "-n", "sdh-producers", "exec", "-i",
                "deploy/producer", "--", "sh", "-c", script]
        done = subprocess.run(args, capture_output=True, text=True, timeout=60 * count + 120, check=False)
        return done.returncode, done.stdout

    def load(self):
        """The samples put in the producer's pod, which loses them when it is replaced."""
        tar = subprocess.run(["tar", "-c", "-C", str(SAMPLES), *NAMES],
                             capture_output=True, check=True).stdout
        subprocess.run(["minikube", "-p", self.plan["profile"], "kubectl", "--", "-n", "sdh-producers", "exec", "-i",
                        "deploy/producer", "--", "sh", "-c",
                        "mkdir -p /tmp/soak && tar -x -C /tmp/soak && touch /tmp/soak/ready"],
                       input=tar, capture_output=True, timeout=120, check=True)

    def feeder(self):
        """A steady rate: each minute's documents, again until landing has acknowledged each of them."""
        rate, number, waiting = self.plan["per_minute"], 0, collections.deque()
        due = now()
        while not self.done.is_set():
            waiting.extend(range(number, number + rate))
            number += rate
            tries = 0
            while waiting and not self.done.is_set() and tries < 3:
                tries += 1
                first = waiting[0]
                count = 1
                while count < min(rate, len(waiting)) and waiting[count] == first + count:
                    count += 1
                for _ in range(count):
                    waiting.popleft()
                acknowledged = set()
                try:
                    code, out = self.push(first, count)
                    if code == 42:
                        self.load()
                        code, out = self.push(first, count)
                    acknowledged = self.pushed(out)
                except (OSError, subprocess.SubprocessError) as wrong:
                    print(f"  {stamp(now())} feed: {str(wrong)[:200]}", flush=True)
                again = [n for n in range(first, first + count) if n not in acknowledged]
                if again:
                    self.write("feed.jsonl", {"at": round(now(), 1), "again": len(again)})
                    waiting.extend(again)
                    self.done.wait(10)
            due += 60
            self.done.wait(max(0, due - now()))
        self.write("feed.jsonl", {"at": round(now(), 1), "never": len(waiting)})

    def pushed(self, out):
        """The documents acknowledged, each written down with its item ID."""
        found = set()
        for body, number in re.findall(r"^(.*) #(\d+)$", out, re.M):
            item = re.search(r'"itemId"\s*:\s*"([0-9a-f-]{36})"', body)
            if item:
                found.add(int(number))
                self.write("feed.jsonl", {"at": round(now(), 1), "number": int(number), "item": item[1]})
        return found

    def killer(self):
        """Takes away a stage's pod every kill_minutes, each stage in turn, gently and by force in turn."""
        every, turn = self.plan["kill_minutes"] * 60, 0
        while every and not self.done.wait(every):
            stage, force = STAGES[turn % 4], turn // 4 % 2 == turn % 2
            turn += 1
            try:
                pods = [p for p in self.box.pods() if p["app"] == stage and p["ready"]]
                if not pods:
                    continue
                pod = random.choice(pods)
                space = "sdh-fhir" if stage == "transform" else f"sdh-{self.plan['pipeline']}"
                self.write("events.jsonl", {"at": round(now(), 1), "kind": "pod", "stage": stage, "force": force,
                                            "pod": pod["pod"], "uid": pod["uid"]})
                print(f"  {stamp(now())} {'killing' if force else 'stopping'} {pod['pod']}", flush=True)
                self.box.kc("-n", space, "delete", "pod", pod["pod"], "--wait=false",
                            *(["--grace-period=0", "--force"] if force else []))
            except (OSError, subprocess.SubprocessError) as wrong:
                print(f"  {stamp(now())} kill: {str(wrong)[:200]}", flush=True)

    def run(self):
        signal.signal(signal.SIGTERM, lambda *_: self.done.set())
        signal.signal(signal.SIGINT, lambda *_: self.done.set())
        ends = self.plan["started"] + self.plan["hours"] * 3600
        threads = [threading.Thread(target=t) for t in (self.feeder, self.sampler, self.killer)]
        for thread in threads:
            thread.start()
        while not self.done.wait(min(30, max(1, ends - now()))):
            if now() >= ends:
                self.done.set()
        for thread in threads:
            thread.join()
        self.write("events.jsonl", {"at": round(now(), 1), "kind": "fed"})

    def settle(self, minutes=60):
        """Until every item landed in the run has ended at transform, or the time is up: sampling goes on."""
        ends = now() + minutes * 60
        while True:
            began = now()
            items = self.sample(self.plan["sample_seconds"]).get("items")
            if items and items["transformed"] >= items["landed"]:
                break
            if now() > ends:
                print("  what was fed hasn't all ended", flush=True)
                break
            time.sleep(max(1, self.plan["sample_seconds"] - (now() - began)))
        fed = {one["item"]: one["number"] for one in read_lines(self.folder / "feed.jsonl") if "item" in one}
        acknowledged, failed = list(fed), {}
        for i in range(0, len(acknowledged), 1000):
            values = ",".join(f"('{item}'::uuid)" for item in acknowledged[i:i + 1000])
            failed.update((row[0], int(row[1])) for row in self.box.sql(
                f"SELECT v.id, i.failed FROM (VALUES {values}) v(id) JOIN transform_{self.box.x}.stage_item i"
                " ON i.item_id = v.id AND i.done >= i.expected"))
        left = [item for item in acknowledged if item not in failed]
        wrong = [item for item, count in failed.items() if count != expected_failures(fed[item])]
        self.write("checks.jsonl", {"check": "items", "acknowledged": len(acknowledged), "left": left[:50],
                                    "left_count": len(left), "wrong": wrong[:50], "wrong_count": len(wrong),
                                    "failed": sum(failed.values())})


# ---------------------------------------------------------------------------------------------------- the verdict

PASS, FAIL, UNJUDGED = "PASS", "FAIL", "NOT JUDGED"
# The hours a pod must run, past its warm-up, for its memory to be judged: less, and a heap filling for the first
# time or a collection just before the end looks like a leak, or hides one.
LEAST = 6


def slope(points):
    """The median of the slopes between points well apart (Theil-Sen), so that one spike moves nothing."""
    if len(points) > 300:
        points = points[::len(points) // 300 + 1]
    apart = (points[-1][0] - points[0][0]) / 4
    found = [(b[1] - a[1]) / (b[0] - a[0]) for i, a in enumerate(points) for b in points[i + 1:] if b[0] - a[0] > apart]
    return statistics.median(found) if found else 0


def steady(lives, least_hours, horizon_hours, allowed):
    """Whether a figure stays level: (result, its growth an hour), over the lives of the pods that have it.

    A life is one pod's (time, value) points past its warm-up. The figure climbs if, over the horizon, it would
    grow by more than is allowed; it is judged only by lives of least_hours or more.
    """
    long = [life for life in lives if len(life) >= 6 and life[-1][0] - life[0][0] >= least_hours * 3600]
    if not long:
        return UNJUDGED, None
    hourly = max((slope(life) * 3600 for life in long))
    return (FAIL if hourly * horizon_hours > allowed else PASS), hourly


class Verdict:
    """The checks of one run directory."""

    def __init__(self, folder):
        self.folder = pathlib.Path(folder)
        self.plan = json.loads((self.folder / "plan.json").read_text())
        self.samples = read_lines(self.folder / "samples.jsonl")
        self.events = read_lines(self.folder / "events.jsonl")
        self.feed = read_lines(self.folder / "feed.jsonl")
        self.checks = {one["check"]: one for one in read_lines(self.folder / "checks.jsonl")}
        self.found = []
        fed = [e["at"] for e in self.events if e["kind"] == "fed"]
        self.end = fed[-1] if fed else (self.samples[-1]["at"] if self.samples else self.plan["started"])
        self.hours = (self.end - self.plan["started"]) / 3600
        # The first hours, of the run and of each pod, are for caches and pools to fill: a quarter of a short run.
        self.warm = min(3.0, self.hours / 4)

    def say(self, result, what, why):
        self.found.append((result, what, why))

    def pods(self):
        """Each pod seen: {uid: [(time, its part of the sample)]}."""
        seen = collections.OrderedDict()
        for sample in self.samples:
            for pod in sample.get("pods", []):
                seen.setdefault(pod["uid"], []).append((sample["at"], pod))
        return seen

    def lives(self, app, figure):
        """An app's points of a figure, by pod, each past the run's warm-up and the pod's own."""
        found = []
        for seen in self.pods().values():
            start = max(self.plan["started"] + self.warm * 3600, seen[0][0] + self.warm * 3600)
            points = [(at, pod[figure]) for at, pod in seen
                      if pod["app"] == app and pod.get(figure) is not None and start <= at <= self.end]
            if points:
                found.append(points)
        return found

    def judge(self):
        self.ran()
        self.fed()
        self.lost()
        self.accounted()
        self.asked()
        self.restarts()
        self.level()
        self.database()
        self.duties()
        self.commits()
        return self.found

    def ran(self):
        planned = self.plan["hours"]
        self.say(PASS if self.hours >= planned * 0.99 else FAIL, "ran its time",
                 f"{self.hours:.1f} of {planned:g} hours")
        times = [s["at"] for s in self.samples if s["at"] <= self.end]
        wanted = self.hours * 3600 / self.plan["sample_seconds"]
        gap = max((b - a for a, b in zip(times, times[1:])), default=0)
        parts = collections.Counter(part for s in self.samples for part in s.get("missing", []))
        poor = [f"{part} missing from {n}" for part, n in parts.items() if n > 0.1 * len(self.samples)]
        good = len(times) >= 0.9 * wanted - 1 and gap <= 4 * self.plan["sample_seconds"] and not poor
        self.say(PASS if good else FAIL, "sampled throughout",
                 "; ".join([f"{len(times)} samples, at most {gap / 60:.0f} minutes apart"] + poor))

    def fed(self):
        got = sum("item" in one for one in self.feed)
        wanted = self.plan["per_minute"] * self.hours * 60
        never = sum(one.get("never", 0) for one in self.feed)
        # Two minutes' documents are let off: the last batch, and one a killed landing pod held up near the end.
        self.say(PASS if got >= 0.95 * wanted - 2 * self.plan["per_minute"] else FAIL, "fed at its rate",
                 f"{got} documents acknowledged, {wanted:.0f} planned; {sum(o.get('again', 0) for o in self.feed)}"
                 f" pushes made again, {never} never acknowledged")

    def lost(self):
        items = self.checks.get("items")
        if not items:
            self.say(FAIL, "nothing lost", "the items weren't checked at the end")
            return
        left = items["left_count"]
        self.say(FAIL if left or not items["acknowledged"] else PASS, "nothing lost",
                 f"{items['acknowledged'] - left} of {items['acknowledged']} acknowledged documents ended at transform"
                 + (f"; left: {', '.join(items['left'][:5])}" if left else ""))
        wrong = items["wrong_count"]
        self.say(FAIL if wrong else PASS, "each document's outcome as expected",
                 f"{items['failed']} records failed, of the samples that should"
                 + (f"; not as expected: {wrong}, such as {', '.join(items['wrong'][:5])}" if wrong else ""))
        last = next((s["items"] for s in reversed(self.samples) if s.get("items")), None)
        if last:
            level = last["landed"] == last["split"] == last["converted"] == last["transformed"]
            self.say(PASS if level else FAIL, "each stage ended what was landed",
                     f"landed {last['landed']}, split {last['split']}, converted {last['converted']},"
                     f" transformed {last['transformed']}")

    def accounted(self):
        clock = self.plan.get("accounting")
        periods = next((s["periods"] for s in reversed(self.samples) if s.get("periods") is not None), None)
        if not clock or periods is None:
            self.say(UNJUDGED if not clock else FAIL, "accounting balanced", "no accounting periods read")
            return
        length, wait = clock["length_seconds"], clock["deadline_seconds"] + clock["slack_seconds"]
        offset = clock["offset_seconds"]
        start = -(-(self.plan["started"] + offset) // length) * length - offset
        seen = max(s["at"] for s in self.samples if s.get("periods") is not None)
        known, late, wrong, closed = {p["period"]: p for p in periods}, [], [], 0
        failing = collections.Counter(int((landed_at(one["item"]) + offset) // length) for one in self.feed
                                      if "item" in one and expected_failures(one["number"]))
        # A push whose answer was lost may have landed its document all the same: again, it lands twice.
        spare = sum(one.get("again", 0) for one in self.feed)
        while start + length <= self.end:
            name = datetime.datetime.fromtimestamp(start, datetime.timezone.utc)
            name = name.strftime("%Y-%m-%dT%H:%M:%SZ")
            one = known.get(name)
            if one and one["standing"].startswith("CLOSED"):
                closed += 1
                wanted = failing[int((start + offset) // length)]
                if one["unexplained"] or not wanted <= one["failures"] <= wanted + spare:
                    wrong.append(name)
            elif start + length + wait < seen:
                late.append(name)
            start += length
        result = FAIL if late or wrong else PASS if closed else UNJUDGED
        self.say(result, "accounting balanced", f"{closed} periods closed" + "".join(
            f"; {len(each)} {what}: {', '.join(each[:3])}" for each, what in
            ((late, "not closed in time"), (wrong, "unexplained, or with other failures than were fed")) if each))

    def asked(self):
        for check, what in (("gold", "gold check"), ("audit", "audit journals verified")):
            one = self.checks.get(check)
            self.say(UNJUDGED if not one else PASS if one["ok"] else FAIL, what,
                     one["why"] if one else "not run")

    def restarts(self):
        killed = {e["uid"]: e for e in self.events if e["kind"] == "pod"}
        wrong, gone, taken = [], [], 0
        last = self.samples[-1]["at"] if self.samples else 0
        for uid, seen in self.pods().items():
            first, end = seen[0][1], seen[-1][1]
            # A pod that began during the run counts from none; one from before it, from its first sample.
            before = first["restarts"] if seen[0][0] <= self.samples[0]["at"] else 0
            if end["restarts"] > before:
                wrong.append(f"{end['pod']} {end['restarts'] - before} ({end['reason'] or 'no reason given'})")
            if seen[-1][0] < last:
                if uid in killed:
                    taken += 1
                elif end["app"] == "transform":
                    continue    # KEDA takes the second transform pod away once its backlog is gone
                else:
                    gone.append(end["pod"])
        self.say(FAIL if wrong or gone else PASS, "no restarts but the run's own",
                 "; ".join([f"{taken} pods taken away by the run"] + ["restarted: " + w for w in wrong]
                           + ["replaced: " + g for g in gone]))

    def level(self):
        """Memory, threads, open files and sockets, by app: climbing, or level."""
        for app in STAGES + INFRA:
            limit = max((pod["limit"] or 0 for seen in self.pods().values() for _, pod in seen if pod["app"] == app),
                        default=0)
            if not limit:
                continue
            peak = max((v for life in self.lives(app, "memory") for _, v in life), default=None)
            result, hourly = steady(self.lives(app, "memory"), LEAST, 72, 0.15 * limit)
            why = f"peak {peak / MIB:.0f} of {limit / MIB:.0f} MiB" if peak else "no memory read"
            self.say(result, f"memory level: {app}",
                     why + (f", {hourly / MIB:+.2f} MiB an hour" if hourly is not None
                            else f"; no pod ran {LEAST} hours past its warm-up"))
        for figure, allowed in (("threads", 50), ("files", 100), ("sockets", 50)):
            worst = [(steady(self.lives(app, figure), LEAST, 72, allowed), app) for app in STAGES]
            self.together(figure + " level", worst)

    def together(self, what, results):
        failed = [(app, hourly) for (result, hourly), app in results if result == FAIL]
        judged = [app for (result, _), app in results if result != UNJUDGED]
        self.say(FAIL if failed else PASS if len(judged) == len(results) else UNJUDGED, what,
                 "; ".join(f"{app} grows by {hourly:.1f} an hour" for app, hourly in failed)
                 or ("judged: " + (", ".join(judged) or "none") + "; the others' pods ran too short a time"
                     if len(judged) < len(results) else "every stage"))

    def series(self, pick):
        """(time, value) of each sample past the warm-up that has the value."""
        found = []
        for sample in self.samples:
            if self.plan["started"] + self.warm * 3600 <= sample["at"] <= self.end:
                try:
                    found.append((sample["at"], pick(sample)))
                except (KeyError, TypeError):
                    pass
        return found

    def database(self):
        connections = self.series(lambda s: s["postgres"]["connections"])
        result, hourly = steady([connections], LEAST, 72, 30)
        self.say(result, "database connections level", f"at most {max((v for _, v in connections), default=0)}"
                 + (f", {hourly:+.2f} an hour" if hourly is not None else "; too short a run"))
        wal = self.series(lambda s: s["postgres"]["wal"])
        top = max((v for _, v in wal), default=0)
        self.say(UNJUDGED if not wal else FAIL if top > 3 * 1024 * MIB else PASS, "write-ahead log bounded",
                 f"at most {top / MIB:.0f} MiB")
        oldest = max((v for _, v in self.series(lambda s: s["postgres"]["oldest_transaction"])), default=0)
        self.say(FAIL if oldest > 1800 else PASS if wal else UNJUDGED, "no transaction left open",
                 f"oldest seen {oldest} s")
        # Vacuum keeps up if a table's dead rows come back down: the least of the run's last third.
        third = [s for s in self.samples if s["at"] > self.end - self.hours * 1200 and s.get("postgres")]
        dead = collections.defaultdict(list)
        for sample in third:
            for table, (_, live, gone) in sample["postgres"]["tables"].items():
                dead[table].append(gone / max(1, live) if gone > 10_000 else 0)
        behind = [table for table, shares in dead.items() if len(shares) >= 3 and min(shares) > 0.5]
        self.say(FAIL if behind else PASS if len(third) >= 3 else UNJUDGED, "vacuum keeps up",
                 "; ".join(behind) or f"{len(dead)} tables")
        self.growth()

    def growth(self):
        """What a document costs in storage, early and late, and when the disk would be full."""
        def halves(pick):
            points = [(s["items"]["landed"], pick(s)) for s in self.samples if s["at"] <= self.end
                      and s["at"] >= self.plan["started"] + self.warm * 3600 and s.get("items") and pick(s) is not None]
            if len(points) < 8:
                return None
            middle = len(points) // 2
            return [(b[1] - a[1]) / max(1, b[0] - a[0]) for a, b in
                    ((points[0], points[middle]), (points[middle], points[-1]))]
        for what, pick in (("database", lambda s: (s.get("postgres") or {}).get("bytes")),
                           ("buckets", lambda s: sum(s["buckets"].values()) if s.get("buckets") else None)):
            both = halves(pick)
            if not both or self.hours < 12:
                self.say(UNJUDGED, f"growth a document steady: {what}",
                         f"{both[0] / 1024:.0f} then {both[1] / 1024:.0f} KiB a document; judged from 12 hours"
                         if both else "too few samples")
            else:
                self.say(FAIL if both[1] > 1.5 * max(both[0], 1024) else PASS, f"growth a document steady: {what}",
                         f"{both[0] / 1024:.0f} then {both[1] / 1024:.0f} KiB a document")

    def duties(self):
        total = collections.Counter()
        for sample in self.samples:
            if sample["at"] <= self.end + self.plan["sample_seconds"]:
                total.update(sample.get("duties") or {})
        for stage, duties in self.plan.get("duties", {}).items():
            short, said = [], []
            for duty, every in duties.items():
                ok, failed = total[f"{stage}/{duty}/ok"], total[f"{stage}/{duty}/failed"]
                wanted = self.hours * 3600 / every
                said.append(f"{duty} {ok:.0f} of about {wanted:.0f}" + (f", {failed:.0f} failed" if failed >= 1 else ""))
                if failed > max(2, 0.1 * ok):
                    short.append(FAIL)
                elif ok < max(1, 0.5 * wanted):
                    # A duty first runs an interval after its pod starts, so a kill can cost a short run all of them.
                    short.append(FAIL if wanted >= 6 else UNJUDGED)
            self.say(FAIL if FAIL in short else UNJUDGED if short else PASS, f"duties ran: {stage}", "; ".join(said))

    def commits(self):
        for stage in STAGES:
            points = [(at, v[1]) for at, v in self.series(lambda s, stage=stage: s["commits"][stage])]
            if len(points) < 12:
                self.say(UNJUDGED, f"commit time steady: {stage}", f"{len(points)} samples had commits")
                continue
            part = max(4, len(points) // 4)
            early = statistics.median(v for _, v in points[:part])
            late = statistics.median(v for _, v in points[-part:])
            self.say(FAIL if late > 1.5 * early + 50 else PASS, f"commit time steady: {stage}",
                     f"median {early:.0f} ms, then {late:.0f} ms")


# ---------------------------------------------------------------------------------------------------- the report

STYLE = """
:root{color-scheme:light;--page:#f7f7f7;--surface:#fff;--ink:#191919;--soft:#666;--grid:#e6e6e6;--s1:#257de0;
--s2:#f47230;--s3:#00b894;--s4:#f2a600;--s5:#ee7fac;--s6:#008a17}
@media(prefers-color-scheme:dark){:root{color-scheme:dark;--page:#111;--surface:#191919;--ink:#efefef;--soft:#9c9c9c;
--grid:#333;--s1:#338ced;--s2:#e76624;--s3:#00a888;--s4:#d28e05;--s5:#e24d8b;--s6:#0aac23}}
body{background:var(--page);color:var(--ink);font:15px/1.5 system-ui,sans-serif;margin:0 auto;max-width:1180px;
padding:24px}h1{font-size:24px;margin:0}h2{font-size:17px;margin:32px 0 8px}p{color:var(--soft);margin:4px 0 16px}
table{border-collapse:collapse;width:100%;background:var(--surface)}td,th{border-bottom:1px solid var(--grid);
padding:6px 10px;text-align:left;vertical-align:top}th{color:var(--soft);font-weight:500}td:first-child{white-space:nowrap}
.charts{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,460px),1fr));gap:16px}
figure{background:var(--surface);margin:0;padding:14px;position:relative}figcaption{font-weight:600}
.keys{color:var(--soft);font-size:13px;display:flex;flex-wrap:wrap;gap:4px 14px;min-height:20px}
.keys i{display:inline-block;width:14px;height:3px;border-radius:2px;margin-right:5px;vertical-align:middle}
svg{display:block;width:100%;height:auto;overflow:visible}svg text{fill:var(--soft);font-size:11px}
.tip{position:absolute;display:none;pointer-events:none;background:var(--surface);border:1px solid var(--grid);
padding:6px 9px;font-size:12px;white-space:pre;z-index:1;box-shadow:0 2px 8px #0003}
"""

SCRIPT = """
document.querySelectorAll('figure[data-lines]').forEach(f=>{const d=JSON.parse(f.dataset.lines),s=f.querySelector('svg'),
t=f.querySelector('.tip'),h=f.querySelector('.hair');s.addEventListener('pointermove',e=>{const r=s.getBoundingClientRect(),
x=(e.clientX-r.left)/r.width*520,hour=d.x0+(x-48)/(520-48-16)*(d.x1-d.x0);if(x<48||x>504){t.style.display='none';
h.setAttribute('visibility','hidden');return}h.setAttribute('x1',x);h.setAttribute('x2',x);h.setAttribute('visibility',
'visible');t.textContent=hour.toFixed(1)+' h'+d.lines.map(l=>{let b=null;l.p.forEach(p=>{if(!b||Math.abs(p[0]-hour)<
Math.abs(b[0]-hour))b=p});return b?'\\n'+l.n+'  '+b[1].toLocaleString():''}).join('');t.style.display='block';
t.style.left=Math.min(e.clientX-f.getBoundingClientRect().left+12,f.clientWidth-t.offsetWidth-4)+'px';
t.style.top='70px'});s.addEventListener('pointerleave',()=>{t.style.display='none';h.setAttribute('visibility','hidden')})});
"""


def chart(title, unit, lines, hours, kills=()):
    """A line chart in SVG: lines is {name: [(hour, value)]}, a break in one where a None stands."""
    lines = {name: points for name, points in lines.items() if any(v is not None for _, v in points)}
    if not lines:
        return ""
    width, height, left, right, top, bottom = 520, 210, 48, 16, 12, 24
    high = max(v for points in lines.values() for _, v in points if v is not None) or 1
    step = 10 ** len(str(int(high / 4))) / 10 if high >= 4 else 1
    step = next(step * m for m in (1, 2, 2.5, 5, 10, 20) if step * m * 4 >= high)
    top_value = step * 4
    across = max(hours, 0.1)

    def place(hour, value):
        return (left + hour / across * (width - left - right),
                height - bottom - value / top_value * (height - top - bottom))
    out = []
    for i in range(5):
        _, y = place(0, i * step)
        out.append(f'<line x1="{left}" x2="{width - right}" y1="{y:.1f}" y2="{y:.1f}" stroke="var(--grid)"/>'
                   f'<text x="{left - 6}" y="{y + 4:.1f}" text-anchor="end">{i * step:g}</text>')
        x, _ = place(across * i / 4, 0)
        out.append(f'<text x="{x:.1f}" y="{height - 6}" text-anchor="middle">{across * i / 4:.3g} h</text>')
    for hour in kills:
        x, _ = place(hour, 0)
        out.append(f'<line x1="{x:.1f}" x2="{x:.1f}" y1="{top}" y2="{height - bottom}" stroke="var(--soft)"'
                   ' stroke-dasharray="2 4" stroke-width="1" opacity=".5"/>')
    for i, points in enumerate(lines.values(), 1):
        path, pen = "", "M"
        for hour, value in points:
            if value is None:
                pen = "M"
                continue
            x, y = place(hour, value)
            path += f"{pen}{x:.1f},{y:.1f}"
            pen = "L"
        out.append(f'<path d="{path}" fill="none" stroke="var(--s{i})" stroke-width="2" stroke-linejoin="round"'
                   ' stroke-linecap="round"/>')
    out.append(f'<line class="hair" y1="{top}" y2="{height - bottom}" stroke="var(--soft)" visibility="hidden"/>')
    last = {name: next(v for _, v in reversed(points) if v is not None) for name, points in lines.items()}
    keys = "".join(f'<span><i style="background:var(--s{i})"></i>{html.escape(name)} {last[name]:,.4g}</span>'
                   for i, name in enumerate(lines, 1))
    data = html.escape(json.dumps({"x0": 0, "x1": across, "lines": [
        {"n": name, "p": [[round(h, 3), round(v, 2)] for h, v in points if v is not None]}
        for name, points in lines.items()]}))
    return (f'<figure data-lines="{data}"><figcaption>{html.escape(title)}, {html.escape(unit)}</figcaption>'
            f'<div class="keys">{keys}</div><svg viewBox="0 0 {width} {height}" role="img"'
            f' aria-label="{html.escape(title)}">{"".join(out)}</svg><div class="tip"></div></figure>')


def report(verdict):
    """report.html: the verdict, the clocks set for the run, and its figures over time."""
    plan, start = verdict.plan, verdict.plan["started"]
    hours = max((s["at"] - start) / 3600 for s in verdict.samples) if verdict.samples else verdict.hours

    def over(pick):
        points = []
        for sample in verdict.samples:
            try:
                value = pick(sample)
            except (KeyError, TypeError, IndexError):
                value = None
            points.append(((sample["at"] - start) / 3600, value))
        return points

    def pod(app, figure, scale=1.0):
        """An app's highest pod in each sample."""
        def pick(sample):
            values = [p[figure] for p in sample["pods"] if p["app"] == app and p.get(figure) is not None]
            return max(values) * scale if values else None
        return over(pick)

    def share(app):
        def pick(sample):
            values = [100 * p["memory"] / p["limit"] for p in sample["pods"]
                      if p["app"] == app and p.get("memory") and p.get("limit")]
            return max(values) if values else None
        return over(pick)
    kills = [(e["at"] - start) / 3600 for e in verdict.events if e["kind"] == "pod"]
    gib = 1024 * MIB
    charts = [
        chart("Memory of the stages", "% of the limit", {a: share(a) for a in STAGES}, hours, kills),
        chart("Memory of the services", "% of the limit", {a: share(a) for a in INFRA}, hours, kills),
        chart("Threads", "count", {a: pod(a, "threads") for a in STAGES}, hours, kills),
        chart("Open files", "count", {a: pod(a, "files") for a in STAGES}, hours, kills),
        chart("Open sockets", "count", {a: pod(a, "sockets") for a in STAGES}, hours, kills),
        chart("Database connections", "count", {"connections": over(lambda s: s["postgres"]["connections"])}, hours,
              kills),
        chart("Database", "MiB", {"tables": over(lambda s: s["postgres"]["bytes"] / MIB),
                                  "write-ahead log": over(lambda s: s["postgres"]["wal"] / MIB)}, hours, kills),
        chart("Kafka's disk", "MiB a broker", {f"kafka-{i}": over(lambda s, i=i: s["kafka"][f"kafka-{i}"] / MIB)
                                               for i in range(3)}, hours, kills),
        chart("Buckets", "GiB", {b: over(lambda s, b=b: s["buckets"][b] / gib) for b in
                                 ("sdh-bronze", "sdh-silver", "sdh-gold", "sdh-audit")}, hours, kills),
        chart("Mean commit time", "ms", {a: over(lambda s, a=a: s["commits"][a][1]) for a in STAGES}, hours, kills),
        chart("Documents landed, not yet transformed", "count",
              {"waiting": over(lambda s: s["items"]["landed"] - s["items"]["transformed"])}, hours, kills)]
    rows = "".join(f"<tr><td>{r}</td><td>{html.escape(w)}</td><td>{html.escape(y)}</td></tr>"
                   for r, w, y in sorted(verdict.found, key=lambda f: (FAIL, UNJUDGED, PASS).index(f[0])))
    clocks = "".join(f"<tr><td>{html.escape(s)}</td><td>{html.escape(k)}</td><td>{html.escape(str(v))}</td></tr>"
                     for s, each in plan.get("clocks", {}).items() for k, v in each.items())
    tables = next((s["postgres"]["tables"] for s in reversed(verdict.samples) if s.get("postgres")), {})
    sizes = "".join(f"<tr><td>{html.escape(t)}</td><td>{size / MIB:,.1f}</td><td>{live:,}</td><td>{dead:,}</td></tr>"
                    for t, (size, live, dead) in list(tables.items())[:15])
    return (f'<!DOCTYPE html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width">'
            f'<title>Soak {plan["run"]}</title><style>{STYLE}</style><h1>Soak {plan["run"]}: {overall(verdict.found)}'
            f'</h1><p>Pipeline {html.escape(plan["pipeline"])}, {plan["per_minute"]} documents a minute for'
            f' {verdict.hours:.1f} hours from {stamp(start)} UTC. Synthetic documents.</p>'
            f'<table><tr><th>Result<th>Check<th>What was seen</tr>{rows}</table><h2>Over time</h2><p>Dotted lines:'
            f' the run took a pod away. An app with several pods is shown by its highest; the figure beside each name'
            f' is the last.</p><div class="charts">{"".join(charts)}</div><h2>Clocks set for the run</h2>'
            f'<table><tr><th>Stage<th>Setting<th>Value</tr>{clocks}</table><h2>The largest tables at the end</h2>'
            f'<table><tr><th>Table<th>MiB<th>Rows<th>Dead rows</tr>{sizes}</table><script>{SCRIPT}</script></html>')


def overall(found):
    results = collections.Counter(result for result, _, _ in found)
    if results[FAIL]:
        return f"FAILED, {results[FAIL]} of {len(found)} checks"
    return "PASSED" + (f", {results[UNJUDGED]} of {len(found)} checks not judged" if results[UNJUDGED] else "")


def main():
    if len(sys.argv) != 3 or sys.argv[1] not in ("run", "settle", "verdict"):
        sys.exit(__doc__)
    command, folder = sys.argv[1:]
    if command == "run":
        Soak(folder).run()
    elif command == "settle":
        Soak(folder).settle()
    else:
        verdict = Verdict(folder)
        verdict.judge()
        text = "".join(f"  {result:10}  {what}: {why}\n" for result, what, why in verdict.found)
        text += f"soak {verdict.plan['run']}: {overall(verdict.found)}\n"
        (verdict.folder / "verdict.txt").write_text(text)
        (verdict.folder / "report.html").write_text(report(verdict))
        print(text, end="")
        sys.exit(any(result == FAIL for result, _, _ in verdict.found))


if __name__ == "__main__":
    main()
