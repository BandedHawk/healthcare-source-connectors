#!/usr/bin/env python3
"""Tests scripts/soak.py's verdict on made-up runs, each with one thing wrong, and what it reads from the sandbox.

  python3 -I scripts/soak_test.py
"""
import importlib.util
import json
import pathlib
import sys
import tempfile
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.dont_write_bytecode = True
spec = importlib.util.spec_from_file_location("soak", HERE / "soak.py")
soak = importlib.util.module_from_spec(spec)
spec.loader.exec_module(soak)
START = 1798675080 // 900 * 900 - 120 + 900   # an accounting period's start
MIB = 1024 * 1024
# The failures in a period of 90 documents, by where in the samples its first one is.
FAILURES = [sum(soak.expected_failures(i) for i in range(first, first + 90)) for first in range(12)]


class Run:
    """A sound run of 72 hours, a kill every 6, which a test then spoils."""

    def __init__(self, hours=72.0, kill_hours=6):
        self.hours = hours
        self.plan = {"run": "test", "profile": "none", "pipeline": "ccda-push", "started": START, "hours": hours,
                     "per_minute": 6, "kill_minutes": kill_hours * 60, "sample_seconds": 300,
                     "clocks": {"split": {"SDH_ACCOUNTING_LENGTH": "15m"}},
                     "duties": {"split": {"maintenance": 300, "reconcile": 300}},
                     "accounting": {"length_seconds": 900, "deadline_seconds": 1800, "slack_seconds": 600,
                                    "offset_seconds": 120}}
        self.feed = [{"at": START + i * 10, "number": i, "item": soak.first_id(START + i * 10)} for i in range(int(hours * 360))]
        self.events = [{"at": START + h * 3600, "kind": "pod", "stage": soak.STAGES[(h // kill_hours - 1) % 4],
                        "force": False} for h in range(kill_hours, int(hours), kill_hours)]
        self.checks = [{"check": "items", "acknowledged": len(self.feed), "left": [], "left_count": 0,
                        "wrong": [], "wrong_count": 0, "failed": 5 * len(self.feed) // 12},
                       {"check": "gold", "ok": True, "why": "passed"}, {"check": "audit", "ok": True, "why": "4 of 4"}]
        self.samples = [self.sample(START + t) for t in range(0, int(hours * 3600) + 3600, 300)]
        for event in self.events:
            event["uid"] = self.uid(event["stage"], event["at"])
        self.events.append({"at": START + hours * 3600, "kind": "fed"})

    def life(self, stage, at):
        """Which of a stage's pods runs at a time, and since when."""
        kills = [e["at"] for e in self.events if e["kind"] == "pod" and e["stage"] == stage and e["at"] < at]
        return len(kills), max(kills, default=START)

    def uid(self, app, at):
        return f"{app}-{self.life(app, at)[0]}" if app in soak.STAGES else app

    def sample(self, at):
        hours = (at - START) / 3600
        landed = int(min(hours, self.hours) * 360)
        pods = []
        for app in soak.STAGES + soak.INFRA:
            wobble = (int(at) // 300 * 7919 % 13) * MIB
            pods.append({"app": app, "pod": self.uid(app, at), "uid": self.uid(app, at), "node": "n", "ready": True,
                         "restarts": 0, "reason": None, "limit": 1024 * MIB, "memory": 600 * MIB + wobble,
                         "rss": 500 * MIB, "threads": 80, "files": 200, "sockets": 30})
        periods = []
        for start in range(START, int(at) - 900 - 600, 900):
            if start < START + self.hours * 3600:
                name = soak.datetime.datetime.fromtimestamp(start, soak.datetime.timezone.utc)
                first = (start - START) // 10
                periods.append({"period": name.strftime("%Y-%m-%dT%H:%M:%SZ"), "standing": "CLOSED_WITH_EXCEPTIONS",
                                "unexplained": False, "failures": FAILURES[first % 12]})
        return {"at": at, "seconds": 300, "missing": [], "pods": pods,
                "postgres": {"bytes": 200 * MIB + landed * 20_000, "wal": 900 * MIB, "connections": 60, "users": {},
                             "oldest_transaction": 2, "tables": {"split_ccda_push.split_item": [MIB, landed, 40]}},
                "kafka": {f"kafka-{i}": 50 * MIB + landed * 3000 for i in range(3)},
                "buckets": {"sdh-bronze": landed * 300_000, "sdh-gold": landed * 200_000}, "disk": [1, 2],
                "duties": {"split/maintenance/ok": 1, "split/reconcile/ok": 1, "split/maintenance/failed": 0},
                "commits": {stage: [5, 300] for stage in soak.STAGES}, "periods": periods,
                "items": {"landed": landed, "split": landed, "converted": landed, "transformed": landed, "failed": 0}}

    def judge(self):
        """The verdict: {what: result}, with the report written as well, so that it is tried on every run."""
        with tempfile.TemporaryDirectory() as folder:
            folder = pathlib.Path(folder)
            (folder / "plan.json").write_text(json.dumps(self.plan))
            for name in ("feed", "events", "checks", "samples"):
                (folder / f"{name}.jsonl").write_text("".join(json.dumps(o) + "\n" for o in getattr(self, name)))
            verdict = soak.Verdict(folder)
            verdict.judge()
            self.page = soak.report(verdict)
            self.why = {what: why for _, what, why in verdict.found}
            return {what: result for result, what, _ in verdict.found}

    def pods(self, app):
        return [(s["at"], p) for s in self.samples for p in s["pods"] if p["app"] == app]


class VerdictTest(unittest.TestCase):

    def only(self, run, *failed):
        """The run fails these checks, and no other."""
        self.assertEqual(sorted(failed), sorted(w for w, r in run.judge().items() if r == soak.FAIL), run.why)

    def test_a_sound_run_passes_every_check(self):
        run = Run()
        self.assertEqual({soak.PASS}, set(run.judge().values()), run.why)
        self.assertIn("Soak test: PASSED", run.page)

    def test_a_short_run_does_not_judge_memory(self):
        run = Run(hours=2.0)
        found = run.judge()
        self.assertEqual(soak.UNJUDGED, found["memory level: split"])
        self.assertEqual(soak.UNJUDGED, found["threads level"])
        self.assertNotIn(soak.FAIL, found.values())
        self.assertIn("not judged", run.page)

    def test_memory_that_climbs_in_one_stage(self):
        run = Run()
        for at, pod in run.pods("convert"):
            pod["memory"] += int((at - run.life("convert", at)[1]) / 3600 * 5 * MIB)
        self.only(run, "memory level: convert")

    def test_a_service_that_climbs(self):
        run = Run()
        for at, pod in run.pods("postgres"):
            pod["memory"] += int((at - START) / 3600 * 4 * MIB)
        self.only(run, "memory level: postgres")

    def test_memory_that_climbs_only_while_it_warms_up(self):
        run = Run()
        for at, pod in run.pods("convert"):
            pod["memory"] -= int(max(0, 3 - (at - run.life("convert", at)[1]) / 3600) * 100 * MIB)
        self.only(run)

    def test_threads_and_connections_that_climb(self):
        run = Run()
        for at, pod in run.pods("split"):
            pod["threads"] += int((at - run.life("split", at)[1]) / 3600 * 2)
        for sample in run.samples:
            sample["postgres"]["connections"] += int((sample["at"] - START) / 3600)
        self.only(run, "threads level", "database connections level")

    def test_a_restart_nobody_made(self):
        run = Run()
        for at, pod in run.pods("lgtm"):
            if at > START + 40 * 3600:
                pod["restarts"], pod["reason"] = 1, "OOMKilled"
        self.only(run, "no restarts but the run's own")
        self.assertIn("OOMKilled", run.why["no restarts but the run's own"])

    def test_a_pod_replaced_that_the_run_did_not_take(self):
        run = Run()
        run.events = [e for e in run.events if e.get("uid") != "split-0"]
        self.only(run, "no restarts but the run's own")

    def test_restarts_from_before_the_run_do_not_count(self):
        run = Run()
        for _, pod in run.pods("kafka"):
            pod["restarts"] = 3
        self.only(run)

    def test_a_lost_document(self):
        run = Run()
        run.checks[0].update(left=["item-7"], left_count=1)
        self.only(run, "nothing lost")

    def test_a_document_that_should_have_passed(self):
        run = Run()
        run.checks[0].update(wrong=["item-7"], wrong_count=1)
        self.only(run, "each document's outcome as expected")

    def test_a_period_with_a_failure_nobody_fed(self):
        run = Run()
        run.samples[-1]["periods"][10]["failures"] += 1
        self.only(run, "accounting balanced")

    def test_items_never_checked(self):
        run = Run()
        del run.checks[0]
        self.only(run, "nothing lost")

    def test_a_document_a_stage_did_not_end(self):
        run = Run()
        run.samples[-1]["items"]["converted"] -= 1
        self.only(run, "each stage ended what was landed")

    def test_a_period_not_closed(self):
        run = Run()
        missing = run.samples[0]["at"] + 40 * 900
        name = soak.stamp(missing).replace(" ", "T") + "Z"
        for sample in run.samples:
            sample["periods"] = [p for p in sample["periods"] if p["period"] != name]
        self.only(run, "accounting balanced")
        self.assertIn(name, run.why["accounting balanced"])

    def test_an_unexplained_period(self):
        run = Run()
        run.samples[-1]["periods"][10]["unexplained"] = True
        self.only(run, "accounting balanced")

    def test_a_duty_that_stops_and_one_that_fails(self):
        run = Run()
        for sample in run.samples[100:]:
            sample["duties"]["split/reconcile/ok"] = 0
        self.only(run, "duties ran: split")
        run = Run()
        for sample in run.samples:
            sample["duties"]["split/maintenance/failed"] = 0.2
        self.only(run, "duties ran: split")

    def test_a_duty_a_run_was_too_short_for(self):
        for hours, result in ((0.2, soak.UNJUDGED), (2.0, soak.FAIL)):
            run = Run(hours=hours)
            for sample in run.samples:
                sample["duties"]["split/maintenance/ok"] = 0
            self.assertEqual(result, run.judge()["duties ran: split"], run.why)

    def test_a_short_feed_a_kill_held_up(self):
        for behind, result in ((2, soak.PASS), (3, soak.FAIL)):
            run = Run(hours=0.2)
            run.feed = [f for f in run.feed if "item" in f][:int((0.2 * 60 - behind) * 6)]
            self.assertEqual(result, run.judge()["fed at its rate"], run.why)

    def test_commits_that_slow(self):
        run = Run()
        for i, sample in enumerate(run.samples):
            sample["commits"]["landing"][1] += i
        self.only(run, "commit time steady: landing")

    def test_storage_a_document_that_grows(self):
        run = Run()
        for i, sample in enumerate(run.samples):
            sample["postgres"]["bytes"] += i * i * 5000
        self.only(run, "growth a document steady: database")

    def test_dead_rows_never_vacuumed_and_a_transaction_left_open(self):
        run = Run()
        for sample in run.samples:
            sample["postgres"]["tables"]["public.sdh_lease"] = [MIB, 10, 50_000]
            sample["postgres"]["oldest_transaction"] = 4000
        self.only(run, "vacuum keeps up", "no transaction left open")

    def test_a_sampler_that_stopped_and_a_feed_that_fell_behind(self):
        run = Run()
        del run.samples[200:260]
        run.feed = run.feed[::2]
        run.feed.append({"at": START, "again": len(run.feed)})   # landed, their answers lost
        run.checks[0]["acknowledged"] = len(run.feed)
        self.only(run, "sampled throughout", "fed at its rate")

    def test_a_run_cut_short(self):
        run = Run(hours=20.0)
        run.plan["hours"] = 72.0
        self.assertEqual(soak.FAIL, run.judge()["ran its time"])

    def test_the_gold_check_and_the_journals(self):
        run = Run()
        run.checks[1]["ok"] = run.checks[2]["ok"] = False
        self.only(run, "gold check", "audit journals verified")
        run.checks = run.checks[:1]
        self.assertEqual(soak.UNJUDGED, run.judge()["gold check"])


class ReadingTest(unittest.TestCase):

    def test_processes_by_pod(self):
        out = ("0::/kubepods.slice/kubepods-pod0a1b2c3d_1111_2222_3333_0123456789ab.slice/x |81|240|33\r\n"
               "0::/system.slice/other.service |5|6|7\n")
        self.assertEqual({"0a1b2c3d-1111-2222-3333-0123456789ab": [81, 240, 33]}, soak.processes_of(out))

    def test_amounts_stages_and_ids(self):
        self.assertEqual(1536 * MIB, soak.quantity("1536Mi"))
        self.assertIsNone(soak.quantity(None))
        self.assertEqual("split", soak.stage_of("file-connector"))
        self.assertEqual("transform", soak.stage_of("transform-stage"))
        self.assertEqual(int(START * 1000), int(soak.first_id(START).replace("-", "")[:12], 16))
        self.assertEqual(START, soak.landed_at(soak.first_id(START)))

    def test_the_failing_samples_exist(self):
        names = {p.name for p in soak.SAMPLES.glob("*.xml")}
        self.assertLessEqual(set(soak.FAILING), names)

    def test_a_line_cut_short_is_left_out(self):
        with tempfile.TemporaryDirectory() as folder:
            path = pathlib.Path(folder) / "x.jsonl"
            path.write_text('{"a": 1}\n{"a": 2}\n{"a"')
            self.assertEqual([{"a": 1}, {"a": 2}], soak.read_lines(path))


if __name__ == "__main__":
    unittest.main()
