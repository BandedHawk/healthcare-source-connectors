#!/usr/bin/env python3
"""Looks at what a sandbox's stages sent as telemetry (OBSERVABILITY.md §1, §6.2): traces, and patients' details.

  telemetry-search.py traces ITEM...            each item's trace in Tempo: every stage's spans under the item's own ID
  telemetry-search.py patients SINCE DOC...     every patient detail in the C-CDA documents (names, identifiers, birth
                                                dates, addresses, telephone numbers), looked for in all that Loki,
                                                Tempo and Prometheus hold since SINCE (seconds since 1970)

Over forwards to the sandbox's Loki (13100), Tempo (13200) and Prometheus (19090). It never prints a detail, only its
kind and where it was found. Exits 1 if an item's trace isn't whole or a detail is found. Run with python3 -I.
"""
import collections
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree

LOKI, TEMPO, PROMETHEUS = "http://127.0.0.1:13100", "http://127.0.0.1:13200", "http://127.0.0.1:19090"
STAGES = {"landing-connector": "land.item", "file-connector": "ingest.item", "convert-stage": "convert.item",
          "transform-stage": "transform.item"}
V3 = "{urn:hl7-org:v3}"
# Placeholders for a name in a sample, which every text holds as the names of fields.
ORDINARY = {"name", "patient"}


def get(url, **query):
    """The JSON a URL answers."""
    for left in range(5, -1, -1):   # a port-forward drops a connection now and then, and starts again
        try:
            with urllib.request.urlopen(url + "?" + urllib.parse.urlencode(query), timeout=120) as reply:
                return json.load(reply)
        except (urllib.error.URLError, OSError) as failure:
            if isinstance(failure, urllib.error.HTTPError) or not left:
                raise
            time.sleep(5)


def spans(trace):
    """A trace's spans, each with its service: Tempo's JSON names their list by version."""
    for batch in trace.get("batches") or trace.get("resourceSpans") or trace.get("trace", {}).get("resourceSpans", []):
        service = next(a["value"]["stringValue"] for a in batch["resource"]["attributes"]
                       if a["key"] == "service.name")
        for scope in batch.get("scopeSpans", []):
            for span in scope["spans"]:
                yield service, span


def traces(items):
    """Checks each item's trace has each stage's root span; prints the first's on a time line."""
    failed = 0
    for number, item in enumerate(items):
        try:
            found = list(spans(get(f"{TEMPO}/api/traces/{item.replace('-', '')}")))
        except urllib.error.HTTPError as error:
            found = []
            print(f"  {item[:8]}: Tempo answers {error.code}")
        roots = {service for service, span in found if span["name"] == STAGES.get(service)}
        missing = sorted(set(STAGES) - roots)
        failed += bool(missing)
        print(f"  {'FAIL' if missing else 'ok  '} {item[:8]}: {len(found)} spans from {len(roots)} stages"
              + (f"; none from {', '.join(missing)}" if missing else ""))
        if number == 0 and found:
            start = min(int(span["startTimeUnixNano"]) for _, span in found)
            for service, span in sorted(found, key=lambda each: int(each[1]["startTimeUnixNano"])):
                begin = (int(span["startTimeUnixNano"]) - start) / 1e6
                length = (int(span["endTimeUnixNano"]) - int(span["startTimeUnixNano"])) / 1e6
                print(f"       {begin:9.0f} ms {length:8.1f} ms  {service:18} {span['name']}")
    return failed


def details(paths):
    """The patients' details in the documents, as {detail in lower case: its kind}."""
    found = {}

    def add(kind, value, least):
        value = " ".join((value or "").split()).lower()
        if len(value) >= least:
            found.setdefault(value, kind)
    for path in paths:
        for role in xml.etree.ElementTree.parse(path).getroot().iterfind(f"{V3}recordTarget/{V3}patientRole"):
            for each in role.iterfind(f"{V3}id"):
                add("identifier", each.get("extension"), 4)
            for tag in ("given", "family"):
                for each in role.iterfind(f"{V3}patient/{V3}name/{V3}{tag}"):
                    add("name", each.text, 4)
            for each in role.iterfind(f"{V3}patient/{V3}birthTime"):
                birth = (each.get("value") or "")[:8]
                add("birth date", birth, 8)
                if len(birth) == 8:
                    add("birth date", f"{birth[:4]}-{birth[4:6]}-{birth[6:]}", 10)
            for each in role.iterfind(f"{V3}addr/{V3}streetAddressLine"):
                add("address", each.text, 6)
            for each in role.iterfind(f"{V3}telecom"):
                add("telephone", re.sub(r"^\w+:", "", each.get("value") or ""), 7)
    return found


def everything(since):
    """All the text each store holds since a time: (store, what it is, its text)."""
    start, end = int(since * 1e9), time.time_ns()
    while True:
        streams = get(f"{LOKI}/loki/api/v1/query_range", query='{service_name=~".+"}', start=start, end=end,
                      limit=5000, direction="forward")["data"]["result"]
        entries = [(int(value[0]), json.dumps(stream["stream"]) + " " + json.dumps(value))
                   for stream in streams for value in stream["values"]]
        yield from (("Loki", "an audit event", text) for _, text in entries)
        if len(entries) < 5000:
            break
        start = max(at for at, _ in entries) + 1
    seen = set()
    step = 60   # short, as a small Tempo runs out of memory on more
    for begin in range(int(since), int(time.time()) + 1, step):
        for each in get(f"{TEMPO}/api/search", start=begin, end=begin + step, limit=1000, spss=1).get("traces", []):
            if each["traceID"] not in seen:
                seen.add(each["traceID"])
                yield "Tempo", "a trace", json.dumps(get(f"{TEMPO}/api/traces/{each['traceID']}"))
    for series in get(f"{PROMETHEUS}/api/v1/series", **{"match[]": '{__name__=~".+"}', "start": since})["data"]:
        yield "Prometheus", "a series", json.dumps(series)


def patients(since, paths):
    """Looks for every detail; returns how many texts hold one."""
    wanted = {value: kind for value, kind in details(paths).items() if value not in ORDINARY}
    print(f"  {len(wanted)} details of the patients in {len(paths)} documents: "
          + ", ".join(f"{n} {kind}" for kind, n in sorted(collections.Counter(wanted.values()).items()))
          + f"; not {' or '.join(sorted(ORDINARY))}, placeholders in a sample")
    pattern = re.compile(r"(?<![0-9a-z])(" + "|".join(sorted(map(re.escape, wanted), key=len, reverse=True))
                         + r")(?![0-9a-z])")
    sizes, hits = collections.Counter(), collections.Counter()
    for store, what, text in everything(since):
        sizes[store, what] += 1
        for each in set(pattern.findall(text.lower())):
            hits[store, wanted[each]] += 1
    for (store, what), count in sorted(sizes.items()):
        print(f"  {store}: {count} searched, each {what}")
    for store in ("Loki", "Tempo", "Prometheus"):
        if not any(each == store for each, _ in sizes):
            print(f"  FAIL {store} gave nothing to search")
            hits[store, "nothing searched"] += 1
    for (store, kind), count in sorted(hits.items()):
        print(f"  FAIL {store}: {count} hold a {kind}")
    if not hits:
        print("  ok   none of the details is in any of it")
    # The search itself, on a text that holds a detail.
    if wanted and not pattern.search('{"x": "' + next(iter(wanted)) + '"}'):
        print("  FAIL the search doesn't find a detail put before it")
        return 1
    return sum(hits.values())


if __name__ == "__main__":
    if len(sys.argv) < 3 or sys.argv[1] not in ("traces", "patients"):
        sys.exit(__doc__)
    sys.exit(1 if (traces(sys.argv[2:]) if sys.argv[1] == "traces"
                   else patients(float(sys.argv[2]), sys.argv[3:])) else 0)
