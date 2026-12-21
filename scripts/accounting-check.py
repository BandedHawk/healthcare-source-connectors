#!/usr/bin/env python3
"""Pipeline accounting on the sandbox's whole pipeline, transform and gold included (PIPELINE-ACCOUNTING.md).

The control harness's accounting scenario runs on the harness pipeline, which has no transform stage. This checks
what only a whole pipeline shows, on the demo pipeline the sandbox's gateway serves (scripts/sandbox.sh
accounting-check, which pushes documents first and runs this through the gateway):

  1. Today's period, counted by every stage after the check's documents landed: landing, split, convert, transform
     and gold each count it, each count's own sum holds, and no stage against the next differs (BALANCED, or OPEN
     while something is still in progress).
  2. Point F, delivery: the buyer's loader, stood in for by scripts/fhir-loader.py with a client certificate on the
     transform stage's mtls control API, lists gold's records and reports them, one rejected. The transform
     stage's count of `delivered` then holds the rejected record as failed and open; the same receipts sent again
     change nothing; the record accepted on a retry clears it. The loader's certificate can do nothing else, and
     a token without `accounting.deliver` can't list gold.
  3. Periods past their deadline: none UNEXPLAINED, and at least one closed with gold counted, signed and stored.
  4. A drill at the transform stage on a closed period with gold, leaving out one of its items: CAUGHT.

Record IDs and item IDs only; it reads no content. Exits 1 if any check fails.
"""

import argparse
import base64
import datetime
import http.client
import json
import os
import socket
import ssl
import subprocess
import sys
import time
import urllib.parse
import uuid

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature

ISSUER = "https://sdh-test-issuer.invalid"
AUDIENCE = "sdh-control"
REASON = "sandbox accounting-check"
STAGES = ("landing", "split", "convert", "transform", "gold")
failures = 0


def report(ok, what):
    global failures
    print(("  ok   " if ok else "  FAIL ") + what)
    if not ok:
        failures += 1


def b64(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def token(key, kid, subject, roles):
    """An ES256 token from the test issuer: 5 minutes, MFA in amr."""
    now = int(time.time())
    header = {"alg": "ES256", "typ": "JWT", "kid": kid}
    claims = {"iss": ISSUER, "aud": AUDIENCE, "sub": subject, "groups": roles, "amr": ["pwd", "mfa"],
              "iat": now, "nbf": now, "exp": now + 300, "jti": str(uuid.uuid4())}
    signing = (b64(json.dumps(header).encode()) + "." + b64(json.dumps(claims).encode())).encode()
    r, s = decode_dss_signature(key.sign(signing, ec.ECDSA(hashes.SHA256())))
    return signing.decode() + "." + b64(r.to_bytes(32, "big") + s.to_bytes(32, "big"))


class Api:
    """Calls the transform stage's control API through the gateway, with a token minted per call."""

    def __init__(self, url, prefix, ca):
        parsed = urllib.parse.urlparse(url)
        self.host, self.port, self.prefix = parsed.hostname, parsed.port, prefix
        self.context = ssl.create_default_context(cafile=ca)

    def call(self, method, path, bearer, body=None):
        connection = http.client.HTTPSConnection(self.host, self.port, context=self.context, timeout=300)
        headers = {"Authorization": "Bearer " + bearer()}
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
            headers["Idempotency-Key"] = "accounting-check-" + str(uuid.uuid4())
        try:
            connection.request(method, self.prefix + "/api/v1" + path, body=data, headers=headers)
            response = connection.getresponse()
            payload = response.read()
        finally:
            connection.close()
        try:
            parsed = json.loads(payload) if payload else {}
        except ValueError:
            parsed = {"raw": payload.decode(errors="replace")}
        if isinstance(parsed, dict) and isinstance(parsed.get("result"), dict):
            parsed = parsed["result"]
        return response.status, parsed


def instant(text):
    return datetime.datetime.fromisoformat(str(text).replace("Z", "+00:00"))


def counts_of(verdict):
    return {count["stage"]: count for count in verdict.get("counts", [])}


def loader(args, *extra):
    """Runs the loader stand-in; its JSON summary, or None and the reason if it failed."""
    command = [sys.executable, "-I", os.path.join(os.path.dirname(os.path.abspath(__file__)), "fhir-loader.py"),
               "--url", args.mtls_url, "--name", args.mtls_name, "--server-ca", args.ca,
               "--cert", args.loader_cert, "--key", args.loader_key, *extra]
    done = subprocess.run(command, capture_output=True, text=True, timeout=600)
    if done.returncode != 0:
        return None, (done.stderr or done.stdout).strip()[:300]
    return json.loads(done.stdout), None


def raw_mtls(args, method, path, cert, key, body=None):
    """A call to the mtls control API with a client certificate; its status."""
    parsed = urllib.parse.urlparse(args.mtls_url)
    context = ssl.create_default_context(cafile=args.ca)
    context.load_cert_chain(cert, key)
    connection = http.client.HTTPConnection(args.mtls_name, parsed.port, timeout=60)
    raw = socket.create_connection((parsed.hostname, parsed.port), timeout=60)
    connection.sock = context.wrap_socket(raw, server_hostname=args.mtls_name)
    headers = {}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers = {"Content-Type": "application/json", "Idempotency-Key": str(uuid.uuid4())}
    try:
        connection.request(method, "/api/v1" + path, body=data, headers=headers)
        response = connection.getresponse()
        response.read()
        return response.status
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--url", required=True, help="the gateway, https://localhost:<port>")
    parser.add_argument("--prefix", required=True, help="the transform stage's route on it")
    parser.add_argument("--ca", required=True, help="the sandbox CA")
    parser.add_argument("--key", required=True, help="the test issuer's private key")
    parser.add_argument("--kid", required=True, help="its key ID")
    parser.add_argument("--mtls-url", required=True, help="the gateway's passthrough listener, https://node:port")
    parser.add_argument("--mtls-name", required=True, help="the transform stage's mtls control API's name")
    parser.add_argument("--loader-cert", required=True, help="the loader's client certificate")
    parser.add_argument("--loader-key", required=True, help="its key")
    parser.add_argument("--landed", required=True, help="when the check's documents had landed, ISO-8601")
    parser.add_argument("--wait", type=int, default=1200, help="seconds to wait for every stage to count")
    args = parser.parse_args()

    with open(args.key, "rb") as source:
        private = serialization.load_pem_private_key(source.read(), password=None)
    api = Api(args.url, args.prefix, args.ca)
    viewer = lambda: token(private, args.kid, "vera-viewer", ["pipeline.view"])
    operator = lambda: token(private, args.kid, "olga-operator", ["pipeline.view", "pipeline.operate"])
    landed = instant(args.landed)
    period = landed.strftime("%Y-%m-%dT00:00:00Z")

    print(f">> Today's period, {period}, counted by every stage after the check's documents landed")
    # The transform stage counts its point and gold's now; the others count on their schedule (15 minutes).
    status, answer = api.call("POST", "/accounting/counts", operator, {"reason": REASON, "period": period})
    report(status == 200, f"the transform stage counted its point and gold's ({status})")
    deadline = time.time() + args.wait
    while True:
        status, verdict = api.call("GET", "/accounting?period=" + urllib.parse.quote(period), viewer)
        counts = counts_of(verdict) if status == 200 else {}
        late = [s for s in STAGES if s not in counts or instant(counts[s]["countedAt"]) < landed]
        if not late or time.time() > deadline:
            break
        print(f"       waiting for {', '.join(late)} to count")
        time.sleep(60)
    report(not late, "every stage counted the period after the documents landed"
           + (f" (not yet: {', '.join(late)})" if late else ""))
    for stage in STAGES:
        count = counts.get(stage)
        if count:
            report(count.get("sumHolds") is True and count.get("unbalanced") == 0,
                   f"{stage}: in {count['in']} = passed {count['passed']} + refused {count['refused']}"
                   f" + failed {count['failedOpen'] + count['failedDeclined'] + count['failedSuperseded']}"
                   f" + open {count['inProgress'] + count['late'] + count['stuck']}")
    differing = [f"{link['from']}→{link['to']}" for link in verdict.get("links", []) if link.get("differingBuckets")]
    report(verdict.get("state") in ("BALANCED", "OPEN") and not differing,
           f"the period is {verdict.get('state')}, no stage against the next differs"
           + (f" (differ: {', '.join(differing)}; reasons {verdict.get('reasons')})" if differing
              or verdict.get("state") not in ("BALANCED", "OPEN") else ""))
    gold_count = counts.get("gold", {}).get("passed", 0) if counts.get("gold") else 0

    print(">> Point F: the buyer's loader reports delivery, with a client certificate on the mtls control API")
    status = api.call("GET", f"/accounting/periods/{urllib.parse.quote(period)}/gold", viewer)[0]
    report(status == 403, f"a token without accounting.deliver can't list gold ({status})")
    status = raw_mtls(args, "POST", "/accounting/counts", args.loader_cert, args.loader_key,
                      {"reason": REASON, "period": period})
    report(status == 403, f"the loader's certificate can't count ({status})")
    status = raw_mtls(args, "GET", "/status", args.loader_cert, args.loader_key)
    report(status == 403, f"the loader's certificate can't read the stage's status ({status})")
    listed, why = loader(args, "--period", period, "--reject", "1")
    report(listed is not None and listed["records"] > 0,
           f"gold listed {listed['listed']} records of {listed['items']} items, {listed['records']} record IDs;"
           f" each reported once, 1 rejected (422)"
           if listed else f"the loader failed: {why}")
    if listed and listed["records"] > 0:
        rejected = listed["rejectedIds"]

        def delivered():
            api.call("POST", "/accounting/counts", operator, {"reason": REASON, "period": period})
            return counts_of(api.call("GET", "/accounting?period=" + urllib.parse.quote(period), viewer)[1]) \
                .get("delivered")

        count = delivered()
        # Point F counts each gold record, which takes its ID's receipt: a rejected ID gold holds twice is two
        # records failed (PIPELINE-ACCOUNTING.md §15.2).
        rejected_records = listed["rejectedRecords"]
        report(count is not None and count["in"] == listed["listed"] and count["failedOpen"] == rejected_records
               and count["passed"] == listed["listed"] - rejected_records and count["undeclared"] == 0
               and count.get("sumHolds") is True,
               f"delivered counted: in {count and count['in']}, passed {count and count['passed']},"
               f" failed open {count and count['failedOpen']}, not reported {count and count['undeclared']}")
        report(listed["listed"] == gold_count or gold_count == 0,
               f"the loader was given every record gold counted ({listed['listed']} of {gold_count})")
        again, why = loader(args, "--period", period, "--reject", "1")
        report(again is not None and again["changed"] == 0 and again["unchanged"] == listed["records"],
               f"the same receipts sent again change nothing ({again and again['changed']} changed)"
               if again else f"the loader failed: {why}")
        retried, why = loader(args, "--period", period, "--accept", *rejected)
        report(retried is not None and retried["changed"] == 1,
               f"the rejected record, accepted on a retry, replaces its receipt ({retried and retried['changed']})"
               if retried else f"the loader failed: {why}")
        count = delivered()
        report(count is not None and count["failedOpen"] == 0 and count["passed"] == listed["listed"],
               f"delivered then: passed {count and count['passed']}, failed open {count and count['failedOpen']}")

    print(">> Periods past their deadline (24 h after they end)")
    status, listed_periods = api.call("GET", "/accounting/periods?limit=366", viewer)
    report(status == 200, f"the periods listed ({status})")
    cutoff = landed - datetime.timedelta(days=2)
    past = [p for p in listed_periods.get("periods", []) if instant(p["period"]) <= cutoff]
    unexplained = [p["period"] for p in past if p.get("state") == "UNEXPLAINED"]
    report(not unexplained, f"{len(past)} past periods, none UNEXPLAINED" + (f" ({unexplained})" if unexplained else ""))
    for p in past:
        if not str(p.get("standing", "")).startswith("CLOSED"):
            print(f"       note: {p['period']} is {p.get('standing')} ({p.get('state')}): {p.get('reasons')}")
    closed_with_gold = None
    for p in past:
        if not str(p.get("standing", "")).startswith("CLOSED"):
            continue
        status, full = api.call("GET", "/accounting/periods/" + urllib.parse.quote(p["period"]), viewer)
        if status == 200 and "gold" in counts_of(full) and counts_of(full)["gold"]["passed"] > 0:
            closed_with_gold = (p["period"], full)
            break
    def took_in(period):
        status, full = api.call("GET", "/accounting/periods/" + urllib.parse.quote(period["period"]), viewer)
        return status == 200 and counts_of(full).get("landing", {}).get("in", 0) > 0

    if not any(took_in(p) for p in past):
        # The stages count only periods within their deadline, so a past period holding items exists only if the
        # sandbox ran and counted on an earlier day; an empty one closes with nothing to drill. The harness's
        # accounting scenario closes and drills 1-minute periods.
        print("  --   untried: no period with items ended 2 days before this run's documents; the harness's"
              " accounting scenario closes one")
        print(f"accounting-check: {'all passed' if failures == 0 else f'{failures} failed'}")
        sys.exit(1 if failures else 0)
    report(closed_with_gold is not None,
           f"{closed_with_gold[0]} closed ({closed_with_gold[1].get('standing')}) with gold counted"
           f" ({counts_of(closed_with_gold[1])['gold']['passed']} records), its report at"
           f" {closed_with_gold[1].get('reportLocation')}" if closed_with_gold
           else "no past period closed with gold counted")

    print(">> A drill at the transform stage, on a closed period with gold")
    if closed_with_gold:
        item = first_item(args, closed_with_gold[0])
        status, drill = api.call("POST", f"/accounting/periods/{urllib.parse.quote(closed_with_gold[0])}/drill",
                                 operator, {"reason": REASON, "itemId": item, "ticket": "SANDBOX-DRILL-1"}) \
            if item else (None, {})
        report(status == 200 and drill.get("outcome") == "CAUGHT",
               f"the drill leaving out {item} at transform: {drill.get('outcome')} ({status})")
    else:
        report(False, "no closed period with gold to drill")

    print(f"accounting-check: {'all passed' if failures == 0 else f'{failures} failed'}")
    sys.exit(1 if failures else 0)


def first_item(args, period):
    """An item of the period's gold, read with the loader's identity."""
    parsed = urllib.parse.urlparse(args.mtls_url)
    context = ssl.create_default_context(cafile=args.ca)
    context.load_cert_chain(args.loader_cert, args.loader_key)
    connection = http.client.HTTPConnection(args.mtls_name, parsed.port, timeout=60)
    connection.sock = context.wrap_socket(socket.create_connection((parsed.hostname, parsed.port), timeout=60),
                                          server_hostname=args.mtls_name)
    try:
        connection.request("GET", f"/api/v1/accounting/periods/{urllib.parse.quote(period)}/gold?limit=1")
        body = json.loads(connection.getresponse().read())
    finally:
        connection.close()
    body = body.get("result", body)
    records = body.get("records", [])
    return records[0]["itemId"] if records else None


if __name__ == "__main__":
    main()
