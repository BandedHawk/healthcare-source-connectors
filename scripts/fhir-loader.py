#!/usr/bin/env python3
"""A stand-in for the buyer's FHIR loader, reporting delivery receipts (PIPELINE-ACCOUNTING.md §15, point F).

The buyer's loader reads gold's records of an accounting period from the transform stage's control API, loads them
into the buyer's FHIR server, and reports what the server did with each. This stand-in loads nothing: it reads the
period's records, page by page, and reports each record ID once, as accepted (HTTP 201), or the first --reject of
them as rejected (HTTP 422), the way a loader would. Gold may list a record ID more than once (the same document
sent twice makes the same records); it is one resource to load and one receipt. It logs in as the loader does, with a client certificate on the stage's mtls
control API, whose subject holds `accounting.deliver` and nothing else (HIPAA-OPERATIONS.md §3.5).

    fhir-loader.py --url https://<host>:<port> [--name <TLS name>] --server-ca ca.crt --cert loader.crt \\
        --key loader.key --period 2026-12-19T00:00:00Z [--reject 1] [--accept <record ID> ...] [--list-only]

--name is the name the server's certificate holds, when it is reached by another address (the sandbox gateway's
node port). --accept reports only the records named, as accepted, which a loader does after a rejected record is
loaded on a retry. --list-only lists the records and reports nothing. It prints one JSON object: how many records
gold listed (listed) and how many record IDs they hold (records), how many it reported each way, what the stage changed and left as it was, the record IDs it
reported as rejected, and how many of gold's records hold them (rejectedRecords): the stage counts delivery a gold
record at a time, each taking its ID's receipt. Record IDs are keyed hashes, never content. It exits 1 if a call fails.

Used by scripts/sandbox.sh accounting-check; on the AWS PoC, with a certificate the PoC's loader client CA signed.
"""

import argparse
import http.client
import json
import socket
import ssl
import sys
import urllib.parse
import uuid

PAGE = 1000
BATCH = 10000
REASON = "fhir-loader stand-in: delivery receipts"


class Api:
    """Calls the stage's mtls control API with the loader's certificate."""

    def __init__(self, url, name, server_ca, cert, key, prefix=""):
        parsed = urllib.parse.urlparse(url)
        self.host = parsed.hostname
        self.port = parsed.port or 443
        self.name = name or self.host
        self.prefix = prefix + parsed.path.rstrip("/")
        self.context = ssl.create_default_context(cafile=server_ca)
        self.context.load_cert_chain(cert, key)

    def call(self, method, path, body=None):
        """The answer as (status, parsed JSON or raw body)."""
        headers = {"Accept": "application/json"}
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
            headers["Idempotency-Key"] = str(uuid.uuid4())
        connection = http.client.HTTPConnection(self.name, self.port, timeout=120)
        try:
            raw = socket.create_connection((self.host, self.port), timeout=120)
            connection.sock = self.context.wrap_socket(raw, server_hostname=self.name)
            connection.request(method, self.prefix + "/api/v1" + path, body=data, headers=headers)
            response = connection.getresponse()
            payload = response.read()
            try:
                return response.status, json.loads(payload)
            except ValueError:
                return response.status, payload
        finally:
            connection.close()


def answer(result):
    """The answer's result: a call kept as an operation answers with it under `result`."""
    if isinstance(result, dict) and isinstance(result.get("result"), dict):
        return result["result"]
    return result


def gold(api, period, zone, length):
    """The period's gold records, every page."""
    records, after = [], None
    while True:
        query = {"limit": str(PAGE)}
        if after:
            query["after"] = after
        if zone:
            query["zone"] = zone
        if length:
            query["length"] = length
        status, body = api.call("GET", f"/accounting/periods/{urllib.parse.quote(period)}/gold?"
                                + urllib.parse.urlencode(query))
        if status != 200:
            raise SystemExit(f"Listing gold's records was refused ({status}): {str(body)[:300]}")
        page = answer(body)
        records.extend(page.get("records", []))
        after = page.get("next")
        if not after:
            return records


def report(api, period, receipts, zone, length):
    """Reports the receipts, BATCH at a time; the stage's changed and unchanged counts, summed."""
    changed = unchanged = 0
    for start in range(0, len(receipts), BATCH):
        body = {"reason": REASON, "receipts": receipts[start:start + BATCH]}
        if zone:
            body["zone"] = zone
        if length:
            body["length"] = length
        status, taken = api.call("POST", f"/accounting/periods/{urllib.parse.quote(period)}/delivered", body)
        if status != 200:
            raise SystemExit(f"Reporting receipts was refused ({status}): {str(taken)[:300]}")
        taken = answer(taken)
        changed += taken.get("changed", 0)
        unchanged += taken.get("unchanged", 0)
    return changed, unchanged


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--url", required=True, help="the stage's mtls control API, https://host:port[/prefix]")
    parser.add_argument("--name", help="the name its certificate holds, if reached by another address")
    parser.add_argument("--server-ca", required=True, help="the CA its certificate is checked against")
    parser.add_argument("--cert", required=True, help="the loader's client certificate")
    parser.add_argument("--key", required=True, help="its private key")
    parser.add_argument("--period", required=True, help="the period's start, such as 2026-12-19T00:00:00Z")
    parser.add_argument("--zone", help="the periods' time zone, if not UTC")
    parser.add_argument("--length", help="the periods' length, if not 1d")
    parser.add_argument("--reject", type=int, default=0, help="report the first this many records as rejected")
    parser.add_argument("--accept", nargs="*", default=None, help="report only these record IDs, as accepted")
    parser.add_argument("--list-only", action="store_true", help="list gold's records and report nothing")
    args = parser.parse_args()
    api = Api(args.url, args.name, args.server_ca, args.cert, args.key)
    records = gold(api, args.period, args.zone, args.length)
    # A record ID gold made more than once (the same document sent twice makes the same records) is one
    # resource to load and one to report: a second receipt of it would replace the first.
    ids = list(dict.fromkeys(record["recordId"] for record in records))
    summary = {"period": args.period, "records": len(ids), "listed": len(records),
               "items": len({r["itemId"] for r in records}),
               "accepted": 0, "rejected": 0, "changed": 0, "unchanged": 0, "rejectedIds": []}
    if args.list_only:
        print(json.dumps(summary))
        return
    if args.accept is not None:
        unknown = [each for each in args.accept if each not in ids]
        if unknown:
            raise SystemExit(f"{len(unknown)} of the record IDs to accept aren't gold's in {args.period}")
        receipts = [{"recordId": each, "outcome": "accepted", "status": 201} for each in args.accept]
    else:
        receipts = [{"recordId": each, "outcome": "rejected" if i < args.reject else "accepted",
                     "status": 422 if i < args.reject else 201} for i, each in enumerate(ids)]
    if receipts:
        summary["changed"], summary["unchanged"] = report(api, args.period, receipts, args.zone, args.length)
    summary["accepted"] = sum(1 for r in receipts if r["outcome"] == "accepted")
    summary["rejected"] = sum(1 for r in receipts if r["outcome"] == "rejected")
    summary["rejectedIds"] = [r["recordId"] for r in receipts if r["outcome"] == "rejected"]
    # Each gold record of a rejected ID is rejected with it: the stage counts point F a gold record at a time.
    summary["rejectedRecords"] = sum(1 for r in records if r["recordId"] in set(summary["rejectedIds"]))
    print(json.dumps(summary))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ssl.SSLError, http.client.HTTPException) as failure:
        print(f"The control API couldn't be reached: {type(failure).__name__}: {failure}", file=sys.stderr)
        sys.exit(1)
