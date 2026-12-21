#!/usr/bin/env python3
"""Tries the access log (docs/ACCESS-LOG.md §10, AL3 to AL6) end to end on a transform stage's control API through
the sandbox's gateway (scripts/sandbox.sh gateway-up), with the pipeline's split and convert stages' control APIs
when given, the pipeline running with sdh.compliance.jurisdictions: ontario-phipa.

With tokens signed by the control harness's test issuer, each principal holding only the permissions its role
names, it:
  - asks a sample patient's log, sealed, and checks every row names the patient, and that each stage's own
    audit-find, asked for the items and records the rows name, gives the same events one for one (runs of the log
    itself, access_log.produced, among them: each names its run as its item, and the rows name the run);
  - asks the patient's log again, and finds the first run in it as a view (a view of a view);
  - asks a span's log with a ticket: held for a second person, refused to its requester's own approval, approved,
    fetched once from the held result, opened, and the patient found in it; a second fetch refused;
  - asks the review of the span, with a threshold of one person a day: one sealed summary, the privacy reader
    found viewing more than one person, and no patient in it;
  - checks no answer outside the sealed parts, and no audit event, holds the patient's identifier or name.

Synthetic data only: the sandbox's samples are synthetic or de-identified (connector-core/src/test/resources/ccda).
Needs the cryptography package, and scripts/debug-access-check.py beside it. Run with python3 -I.
"""
import argparse
import datetime
import hashlib
import importlib.util
import json
import os
import sys
import time
import uuid

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec

_spec = importlib.util.spec_from_file_location(
    "debug_access_check", os.path.join(os.path.dirname(os.path.abspath(__file__)), "debug-access-check.py"))
common = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(common)

REASON = "Sandbox rehearsal PRIV-1: the access log, AL3 to AL6"
# Alice Newman's identifier (alice-newman-uscdi-v3.xml), given as a value for any system, and what no answer
# outside a sealed part, and no event, may hold.
PATIENT = "111223333"
NEVER = ["111223333", "Alice", "Newman"]

failures = 0


def report(ok, what):
    global failures
    print(("  ok   " if ok else "  FAIL ") + what)
    if not ok:
        failures += 1


def leaks(text):
    return [word for word in NEVER if word in text]


def rows_of(private, payload):
    """A sealed answer's JSON lines, every part opened."""
    rows = []
    for part in common.sealed_parts(private, payload):
        rows.extend(json.loads(line) for line in part.decode().splitlines() if line.strip())
    return rows


def held_rows(private, payload):
    """A held result's JSON lines: its parts, numbered from one and without a trailer (the answer's length is its
    end), each opened."""
    lines = [json.loads(line) for line in payload.decode().splitlines() if line.strip()]
    if [line.get("part") for line in lines] != list(range(1, len(lines) + 1)):
        raise ValueError("the held parts aren't numbered one by one")
    rows = []
    for line in lines:
        part = common.open_jwe(private, line["jwe"])[1]
        rows.extend(json.loads(each) for each in part.decode().splitlines() if each.strip())
    return rows


def produced(row):
    """Whether a log row is a run of the log (the journal stores names under sdh.audit.)."""
    return str(row.get("event", "")).removeprefix("sdh.audit.") == "access_log.produced"


def names_patient(row):
    """Whether a log row's subject names the patient."""
    subject = row.get("subject")
    if not isinstance(subject, dict):
        return False
    return any(identifier.get("value") == PATIENT for person in subject.get("people", [])
               for identifier in person.get("identifiers", []))


def audit_found(api, bearer, private, fingerprint, span, identifiers):
    """A stage's audit-find for items and records, its events by (chain, seq); None if it failed."""
    found = set()
    for start in range(0, len(identifiers), 1000):
        status, payload = api.call("POST", "/audit/find", bearer, {
            "reason": REASON, "sealTo": fingerprint, "identifiers": identifiers[start:start + 1000], **span},
            key=False)
        if status != 200:
            print("     audit-find: " + payload[:300].decode(errors="replace"))
            return None
        for event in rows_of(private, payload):
            found.add((str(event.get("chain")), int(event.get("seq"))))
    return found


def held_result(api, bearer, operation):
    """Waits for an approved operation to finish; its held result's status and payload."""
    deadline = time.time() + 300
    while time.time() < deadline:
        status, record = api.json("GET", f"/operations/{operation}", bearer)
        state = str(record.get("state", "")).lower()
        if state in ("failed", "rejected", "expired"):
            return status, json.dumps(record).encode()
        if state in ("done", "succeeded", "completed"):
            break
        time.sleep(3)
    return api.call("GET", f"/operations/{operation}/result", bearer)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", required=True)
    parser.add_argument("--prefix", required=True, help="the gateway's route prefix for the stage")
    parser.add_argument("--ca", required=True)
    parser.add_argument("--key", required=True)
    parser.add_argument("--kid", required=True)
    parser.add_argument("--split-url", help="the same pipeline's split stage's control API")
    parser.add_argument("--convert-url", help="the same pipeline's convert stage's control API")
    parser.add_argument("--days", type=int, default=2, help="the span asked for, ending now")
    args = parser.parse_args()
    with open(args.key, "rb") as pem:
        issuer = serialization.load_pem_private_key(pem.read(), password=None)
    api = common.Api(args.url, args.prefix, args.ca)
    stages = [("transform", api)] + [(name, common.Api(url, "", args.ca)) for name, url in
                                     (("split", args.split_url), ("convert", args.convert_url)) if url]
    run = uuid.uuid4().hex[:8]

    def role(name, *roles):
        return lambda: common.token(issuer, args.kid, name + "-" + run, list(roles))

    keyadmin = role("kim", "keys.admin")
    priv = role("pia", "phi.export", "audit.read", "pipeline.view")
    sam = role("sam", "phi.export", "pipeline.view")
    now = datetime.datetime.now(datetime.timezone.utc)
    span = {"from": (now - datetime.timedelta(days=args.days)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "to": (now + datetime.timedelta(minutes=30)).strftime("%Y-%m-%dT%H:%M:%SZ")}

    print(">> A sealing key for the privacy reader, registered by a key admin at each stage")
    private = ec.generate_private_key(ec.SECP256R1())
    public = private.public_key().public_bytes(serialization.Encoding.PEM,
                                               serialization.PublicFormat.SubjectPublicKeyInfo).decode()
    fingerprint = hashlib.sha256(private.public_key().public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)).hexdigest()
    expires = (now + datetime.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    for name, stage_api in stages:
        # Operator keys are kept once a pipeline: a stage after the first answers that it has it (409).
        status, answer = stage_api.json("POST", "/operator-keys", keyadmin, {
            "reason": REASON, "principal": "pia-" + run, "publicKey": public, "expiresAt": expires})
        report(status in (200, 409) or answer.get("fingerprint") == fingerprint,
               f"pia-{run}'s key at {name} ({status})")

    print(">> A patient's log (AL3), against each stage's audit-find")
    status, payload = api.call("POST", "/access-log/patient", priv, {
        "reason": REASON, "sealTo": fingerprint, "identifiers": [PATIENT], **span}, key=False)
    report(status == 200, f"the patient's log ({status})")
    if status != 200:
        print("     answer: " + payload[:300].decode(errors="replace"))
        return 1
    report(not leaks(payload.decode(errors="replace").split('"jwe"')[0]), "  nothing outside the sealed parts")
    rows = rows_of(private, payload)
    report(len(rows) > 0, f"  {len(rows)} rows")
    report(all(names_patient(row) for row in rows), "  every row names the patient")
    kinds = sorted({row.get("kind") for row in rows})
    report("handled" in kinds, f"  kinds {kinds}")
    by_stage = {}
    for row in rows:
        by_stage.setdefault(row.get("stage"), set()).add((str(row.get("chain")), int(row.get("eventSeq"))))
    identifiers = sorted({str(record["item"]) for row in rows for record in row.get("records", [])}
                         | {str(record["record"]) for row in rows for record in row.get("records", [])
                            if record.get("record")})
    report(identifiers, f"  {len(identifiers)} items and records named")
    for name, stage_api in stages:
        found = audit_found(stage_api, priv, private, fingerprint, span, identifiers)
        if found is None:
            report(False, f"audit-find at {name}")
            continue
        logged = by_stage.get(name, set())
        # Earlier runs of the log name their run as their item, and the rows name it, so audit-find finds them too.
        runs = {(str(row.get("chain")), int(row.get("eventSeq"))) for row in rows
                if row.get("stage") == name and produced(row)}
        report(found == logged,
               f"{name}: the log's {len(logged)} events ({len(runs)} of them runs of the log) are audit-find's"
               f" {len(found)} one for one"
               + ("" if found == logged else
                  f" (only in the log {len(logged - found)}, only in audit-find {len(found - logged)})"))
    first_runs = {row.get("item") for row in rows if produced(row)}

    print(">> The patient's log again: the first run is a view in it (AL4)")
    # The journal writes in batches: the first run's event may take a few seconds to be read back.
    deadline = time.time() + 60
    while True:
        status, payload = api.call("POST", "/access-log/patient", priv, {
            "reason": REASON, "sealTo": fingerprint, "identifiers": [PATIENT], **span}, key=False)
        again = rows_of(private, payload) if status == 200 else []
        views = [row for row in again if produced(row)
                 and row.get("kind") == "viewed" and row.get("item") not in first_runs]
        if views or status != 200 or time.time() > deadline:
            break
        time.sleep(5)
    viewers = sorted({person["id"] for view in views for person in view.get("persons", [])
                      if person.get("type") == "operator"})
    report(status == 200 and len(views) >= 1, f"a new view of the log, by {viewers} ({status})")

    print(">> A span's log (AL4): four eyes, held, fetched once")
    status, record = api.json("POST", "/access-log/span", priv, {
        "reason": REASON, "sealTo": fingerprint, "ticket": "PRIV-1", **span})
    operation = record.get("id")
    report(status == 202 and operation, f"asked, awaiting approval ({status})")
    status, _ = api.json("POST", f"/operations/{operation}/approve", priv, {"reason": REASON})
    report(status in (403, 409), f"  its requester can't approve it ({status})")
    status, _ = api.json("POST", f"/operations/{operation}/approve", sam, {"reason": REASON})
    report(status in (200, 202), f"  approved by a second person ({status})")
    status, payload = held_result(api, priv, operation)
    try:
        span_rows = held_rows(private, payload)
        report(status == 200 and any(names_patient(row) for row in span_rows),
               f"  fetched and opened: {len(span_rows)} rows, the patient among them ({status})")
    except Exception as failure:
        report(False, f"  the held result ({status}): {failure.__class__.__name__}: {payload[:300]!r}")
    status, _ = api.call("GET", f"/operations/{operation}/result", priv)
    report(status in (404, 410), f"  a second fetch refused ({status})")

    print(">> The review of the span (AL6)")
    status, payload = api.call("POST", "/access-log/review", priv, {
        "reason": REASON, "sealTo": fingerprint, "threshold": 1, "purposes": "TREAT", **span}, key=False)
    report(status == 200, f"the review ({status})")
    if status == 200:
        parts = common.sealed_parts(private, payload)
        report(len(parts) == 1, f"  one sealed part ({len(parts)})")
        summary = json.loads(parts[0])
        report(summary.get("views", 0) >= 3, f"  {summary.get('views')} views counted")
        wide = [one.get("principal") for one in summary.get("wideViewing", [])]
        report(any(str(each).startswith("pia-" + run) for each in wide),
               f"  the privacy reader found viewing more than one person a day ({len(wide)} found)")
        report(not leaks(json.dumps(summary)), "  no patient in the summary")

    print(">> No event holds the patient")
    for name, stage_api in stages:
        status, payload = stage_api.call("POST", "/audit/find", priv, {
            "reason": REASON, "sealTo": fingerprint, "identifiers": identifiers[:1000], **span}, key=False)
        text = "".join(part.decode(errors="replace") for part in common.sealed_parts(private, payload)) \
            if status == 200 else ""
        report(status == 200 and not leaks(text), f"{name}: the events name no patient ({status})")
    print(("FAILED: %d failed" % failures) if failures else "PASSED: 0 failed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
