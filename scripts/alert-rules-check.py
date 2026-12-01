#!/usr/bin/env python3
"""Checks the reference alert rules and dashboard against a running Prometheus (OBSERVABILITY.md §6.3).

For each metric the rules and the dashboard name, whether the Prometheus has it for the pipeline, in the past hour;
then each rule's and each panel's
expression, whether it evaluates and how many series it gives; then each loaded rule's health and state, if the
rules are loaded. A metric missing here is one no stage has sent yet, or one under another name: the rules can't
fire on it. Run it while documents flow, since some series appear only once a stage has work.

  alert-rules-check.py URL [--rules FILE] [--dashboard FILE] [--pipeline NAME]

URL is the Prometheus's base, as http://localhost:9090. The rules and dashboard default to deploy/reference's.
--pipeline fills the dashboard's picker (default: every pipeline). Prints names, counts and states only, never a
label's value. Run with python3 -I.
"""
import argparse
import json
import pathlib
import re
import sys
import time
import urllib.parse
import urllib.request

REFERENCE = pathlib.Path(__file__).resolve().parent.parent / "deploy" / "reference"


def main():
    """Runs the checks; exits 1 if a rule's or panel's expression fails to evaluate."""
    parser = argparse.ArgumentParser(description="Checks the alert rules and dashboard against a Prometheus.")
    parser.add_argument("url")
    parser.add_argument("--rules", default=str(REFERENCE / "prometheus-rules.yaml"))
    parser.add_argument("--dashboard", default=str(REFERENCE / "grafana-dashboard.json"))
    parser.add_argument("--pipeline", default=".*")
    args = parser.parse_args()
    base = args.url.rstrip("/")

    def api(path, **params):
        url = base + path + ("?" + urllib.parse.urlencode(params) if params else "")
        with urllib.request.urlopen(url, timeout=30) as reply:
            return json.load(reply)

    rules = rule_expressions(pathlib.Path(args.rules).read_text())
    dashboard = json.loads(pathlib.Path(args.dashboard).read_text())
    panels = [(panel.get("title"), target["expr"].replace("$pipeline", args.pipeline))
              for panel in dashboard["panels"] for target in panel.get("targets", []) if target.get("expr")]

    labels = set(api("/api/v1/labels")["data"])
    used = set()
    for _, expression in rules + panels:
        for token in re.findall(r"\b((?:sdh|jvm)_[a-z0-9_]+|target_info)\b", expression):
            if token not in labels:
                used.add(token)
    selector = '{__name__=~"%s",service_namespace=~"%s"}' % ("|".join(sorted(used)), args.pipeline)
    names = {series["__name__"] for series in api("/api/v1/series", **{"match[]": selector},
                                                    start=str(time.time() - 3600))["data"]}
    print("== Metrics the rules and dashboard name, for the pipeline")
    for name in sorted(used):
        print(f"  {'present' if name in names else 'MISSING'}  {name}")

    failed = 0
    for heading, expressions in (("Rules", rules), ("Panels", panels)):
        print(f"== {heading}' expressions")
        for title, expression in expressions:
            try:
                result = api("/api/v1/query", query=expression)
                print(f"  {title}: {result['status']}, {len(result['data']['result'])} series")
            except Exception as error:  # noqa: BLE001 - reported, and counted
                failed += 1
                print(f"  {title}: ERROR {type(error).__name__}")

    loaded = [rule for group in api("/api/v1/rules")["data"]["groups"] for rule in group["rules"]
              if rule.get("type") == "alerting" and rule["name"].startswith("Sdh")]
    print("== Loaded rules")
    if not loaded:
        print("  none: load prometheus-rules.yaml with rule_files to see their states")
    for rule in loaded:
        print(f"  {rule['name']}: {rule['health']}, {rule['state']}, {len(rule.get('alerts', []))} alerts")
    sys.exit(1 if failed else 0)


def rule_expressions(text):
    """Each alert's name and expression, from the rules file's text (folded or single-line expr)."""
    found = []
    lines = text.splitlines()
    alert = None
    index = 0
    while index < len(lines):
        line = lines[index]
        named = re.match(r"\s*- alert: (\S+)", line)
        if named:
            alert = named.group(1)
        folded = re.match(r"(\s*)expr: >\s*$", line)
        if folded and alert:
            indent = len(folded.group(1))
            body = []
            index += 1
            while index < len(lines) and (not lines[index].strip()
                                          or len(lines[index]) - len(lines[index].lstrip()) > indent):
                body.append(lines[index].strip())
                index += 1
            found.append((alert, " ".join(body)))
            continue
        single = re.match(r"\s*expr: (.+)$", line)
        if single and alert:
            found.append((alert, single.group(1)))
        index += 1
    return found


if __name__ == "__main__":
    main()
