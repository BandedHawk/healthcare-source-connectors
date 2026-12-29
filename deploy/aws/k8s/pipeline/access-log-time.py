#!/usr/bin/env python3
"""Times the access log at size (docs/AWS-SESSION-PLAN.md, item 7), through the transform stage's control API.

    access-log-time.py <url> <client certificates' directory> <identifier file> <from> <to> <span from> <span to>

A patient's log without and with the audit archive, then a span's under four eyes, each timed and opened. Prints
times, sizes and counts of rows by kind and stage: never an identifier or a row. Used by lockbox.sh access-log.
"""

import collections
import datetime
import hashlib
import http.client
import importlib.util
import json
import os
import ssl
import sys
import time
import urllib.parse
import uuid

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec

REASON = "PoC session: the access log at size"
ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), *[".."] * 4)
_spec = importlib.util.spec_from_file_location("check", os.path.join(ROOT, "scripts", "access-log-check.py"))
check = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(check)


def main():
    url, certificates, identifier, start, end, span_start, span_end = sys.argv[1:8]
    host = urllib.parse.urlparse(url)
    with open(identifier, encoding="utf-8") as file:
        patient = file.read().strip()

    def call(who, method, path, body=None):
        context = ssl.create_default_context(cafile=os.path.join(certificates, "ca.crt"))
        context.load_cert_chain(os.path.join(certificates, who + ".crt"), os.path.join(certificates, who + ".key"))
        connection = http.client.HTTPSConnection(host.hostname, host.port, timeout=1200, context=context)
        try:
            connection.request(method, "/api/v1" + path, body=None if body is None else json.dumps(body),
                               headers={"Content-Type": "application/json", "Idempotency-Key": str(uuid.uuid4())})
            response = connection.getresponse()
            return response.status, response.read()
        finally:
            connection.close()

    def shown(what, status, payload, seconds, opened):
        if status != 200:
            print(f"  {what}: refused ({status}) after {seconds:.1f} s: {payload[:300].decode(errors='replace')}")
            return False
        rows = opened(private, payload)
        kinds = dict(collections.Counter(row.get("kind") for row in rows))
        stages = dict(collections.Counter(row.get("stage") for row in rows))
        print(f"  {what}: {seconds:.1f} s, {len(rows)} rows, {len(payload) / 1024:.0f} KiB sealed; {kinds}; {stages}")
        return bool(rows)

    private = ec.generate_private_key(ec.SECP256R1())
    public = private.public_key()
    fingerprint = hashlib.sha256(public.public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)).hexdigest()
    expires = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    status, answer = call("reviewer", "POST", "/operator-keys", {
        "reason": REASON, "principal": "cn=poc-asker,o=sdh poc", "expiresAt": expires,
        "publicKey": public.public_bytes(serialization.Encoding.PEM,
                                         serialization.PublicFormat.SubjectPublicKeyInfo).decode()})
    if status != 200:
        raise SystemExit(f"the sealing key was refused ({status}): {answer[:300]!r}")
    good = True
    for archive in (False, True):
        began = time.time()
        status, payload = call("asker", "POST", "/access-log/patient", {
            "reason": REASON, "sealTo": fingerprint, "identifiers": [patient], "from": start, "to": end,
            **({"archive": True} if archive else {})})
        good &= shown("a patient's log" + (", with the archive" if archive else ""), status, payload,
                      time.time() - began, check.rows_of)
    status, payload = call("asker", "POST", "/access-log/span", {
        "reason": REASON, "sealTo": fingerprint, "ticket": "POC-SPAN", "from": span_start, "to": span_end})
    if status != 202:
        raise SystemExit(f"the span was refused ({status}): {payload[:300]!r}")
    operation = json.loads(payload)["id"]
    began = time.time()
    status, payload = call("reviewer", "POST", f"/operations/{operation}/approve", {"reason": REASON})
    if status not in (200, 202):
        raise SystemExit(f"the span's approval was refused ({status}): {payload[:300]!r}")
    state = ""
    while state not in ("done", "succeeded", "completed", "failed", "rejected", "expired"):
        if time.time() - began > 1200:
            raise SystemExit("the span's log didn't end in 20 minutes")
        time.sleep(1)
        record = json.loads(call("asker", "GET", f"/operations/{operation}")[1])
        state = str(record.get("state", "")).lower()
    seconds = time.time() - began
    status, payload = call("asker", "GET", f"/operations/{operation}/result")
    good &= shown(f"a span's log ({state})", status, payload, seconds, check.held_rows)
    sys.exit(0 if good else 1)


if __name__ == "__main__":
    main()
