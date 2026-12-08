#!/usr/bin/env python3
"""Tries debug access, DA1 to DA5 (docs/DEBUG-ACCESS.md §13), on a transform stage's control API through the
sandbox's gateway (scripts/sandbox.sh gateway-up), as a buyer's rehearsal would (SUPPORT-AND-DEBUG-ROLES.md §8).

With tokens signed by the control harness's test issuer, each principal holding only the permissions its role
names, it:
  - registers a sealing key for the debugger (by a key admin, never by the debugger);
  - reads a failed record's shape and an item's read coverage, sealed, opens them and checks no sample's name or
    identifier is in either;
  - sums both over a span, and finds the records naming a sample patient and holding a resource;
  - refuses all of it without data.shape;
  - runs a debug case: opened, refused to its opener's approval, approved, a grant asked for, approved, revoked
    and attested, a verifier's grant, closed with its summary;
  - reads the audit journal for each step's event, and checks no event holds a sample's name or identifier.

Synthetic data only: the sandbox's samples are synthetic or de-identified (connector-core/src/test/resources/ccda).
Needs the cryptography package. Run with python3 -I.
"""
import argparse
import base64
import datetime
import hashlib
import http.client
import json
import ssl
import struct
import sys
import time
import uuid
import zlib

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.keywrap import aes_key_unwrap

ISSUER = "https://sdh-test-issuer.invalid"
AUDIENCE = "sdh-control"
REASON = "Sandbox rehearsal OPS-1: debug access DA1 to DA5"
# A sample patient's identifier (myra-jones-*.xml) and what none of the answers or events may hold.
PATIENT = "urn:oid:1.3.6.1.4.1.22812.3.2009316.3|160920144139807"
NEVER = ["160920144139807", "Myra", "Jones", "Newman", "111223333"]

failures = 0


def report(ok, what):
    global failures
    print(("  ok   " if ok else "  FAIL ") + what)
    if not ok:
        failures += 1


def b64(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def unb64(text):
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def token(key, kid, subject, roles):
    """An ES256 token from the test issuer: 5 minutes, MFA in amr."""
    now = int(time.time())
    header = {"alg": "ES256", "typ": "JWT", "kid": kid}
    claims = {"iss": ISSUER, "aud": AUDIENCE, "sub": subject, "groups": roles, "amr": ["pwd", "mfa"],
              "iat": now, "nbf": now, "exp": now + 300, "jti": str(uuid.uuid4())}
    signing = (b64(json.dumps(header).encode()) + "." + b64(json.dumps(claims).encode())).encode()
    r, s = decode_dss_signature(key.sign(signing, ec.ECDSA(hashes.SHA256())))
    return signing.decode() + "." + b64(r.to_bytes(32, "big") + s.to_bytes(32, "big"))


def concat_kdf(z, alg, apu, apv, bits):
    """JWA §4.6.2's Concat KDF, one SHA-256 round (256 bits)."""
    def part(data):
        return struct.pack(">I", len(data)) + data
    info = part(alg.encode()) + part(apu) + part(apv) + struct.pack(">I", bits)
    return hashlib.sha256(struct.pack(">I", 1) + z + info).digest()[: bits // 8]


def open_jwe(private, compact):
    """Opens an ECDH-ES+A256KW, A256GCM compact JWE, as the product seals one (ExportSealer)."""
    protected, wrapped, iv, ciphertext, tag = compact.split(".")
    header = json.loads(unb64(protected))
    if header.get("alg") != "ECDH-ES+A256KW" or header.get("enc") != "A256GCM":
        raise ValueError("unexpected algorithms " + str(header))
    epk = header["epk"]
    peer = ec.EllipticCurvePublicNumbers(int.from_bytes(unb64(epk["x"]), "big"),
                                         int.from_bytes(unb64(epk["y"]), "big"), ec.SECP256R1()).public_key()
    z = private.exchange(ec.ECDH(), peer)
    kek = concat_kdf(z, "ECDH-ES+A256KW", unb64(header.get("apu", "")), unb64(header.get("apv", "")), 256)
    cek = aes_key_unwrap(kek, unb64(wrapped))
    plain = AESGCM(cek).decrypt(unb64(iv), unb64(ciphertext) + unb64(tag), protected.encode("ascii"))
    if header.get("zip") == "DEF":
        plain = zlib.decompress(plain, -15)
    return header, plain


class Api:
    """Calls the stage's control API through the gateway, checking its certificate against the sandbox CA."""

    def __init__(self, url, prefix, ca):
        host_port = url.split("://", 1)[1]
        self.host, port = host_port.rsplit(":", 1)
        self.port = int(port)
        self.prefix = prefix
        self.context = ssl.create_default_context(cafile=ca)

    def call(self, method, path, bearer, body=None, key=True):
        connection = http.client.HTTPSConnection(self.host, self.port, context=self.context, timeout=600)
        headers = {"Authorization": "Bearer " + bearer}
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
            if key:
                headers["Idempotency-Key"] = "rehearsal-" + str(uuid.uuid4())
        connection.request(method, self.prefix + "/api/v1" + path, body=data, headers=headers)
        response = connection.getresponse()
        payload = response.read()
        connection.close()
        return response.status, payload

    def json(self, method, path, bearer, body=None):
        status, payload = self.call(method, path, bearer, body)
        try:
            return status, json.loads(payload) if payload else {}
        except ValueError:
            return status, {"raw": payload.decode(errors="replace")}


def unsealed(private, payload):
    """A sealed answer's parts opened and joined, and its trailer; raises if it isn't whole."""
    lines = [json.loads(line) for line in payload.decode().splitlines() if line.strip()]
    parts = [line for line in lines if "jwe" in line]
    trailer = lines[-1]
    if not trailer.get("end"):
        raise ValueError("no trailer: " + json.dumps(trailer)[:200])
    digest = hashlib.sha256("".join(part["jwe"] for part in parts).encode("ascii")).hexdigest()
    if trailer.get("parts") != len(parts) or trailer.get("sha256") != digest:
        raise ValueError("the trailer doesn't match the parts")
    return b"".join(open_jwe(private, part["jwe"])[1] for part in parts), trailer


def leaks(text):
    return [word for word in NEVER if word in text]


def find_failures(value, found):
    """Every object with an item ID and a seq, anywhere in an answer."""
    if isinstance(value, dict):
        item = value.get("itemId") or value.get("item_id") or value.get("item")
        if item and "seq" in value:
            found.append((str(item), value["seq"]))
        for each in value.values():
            find_failures(each, found)
    elif isinstance(value, list):
        for each in value:
            find_failures(each, found)
    return found


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", required=True)
    parser.add_argument("--prefix", required=True, help="the gateway's route prefix for the stage")
    parser.add_argument("--ca", required=True)
    parser.add_argument("--key", required=True)
    parser.add_argument("--kid", required=True)
    parser.add_argument("--days", type=int, default=2, help="the span summed, ending now")
    args = parser.parse_args()
    with open(args.key, "rb") as pem:
        issuer = serialization.load_pem_private_key(pem.read(), password=None)
    api = Api(args.url, args.prefix, args.ca)
    run = uuid.uuid4().hex[:8]

    def who(name, *roles):
        return token(issuer, args.kid, name + "-" + run, list(roles))

    viewer = who("vic", "pipeline.view")
    keyadmin = who("kim", "keys.admin")
    # Both hold both debug permissions, so the refusals below are separation of duties, not a missing permission.
    dana = who("dana", "data.shape", "debug.request", "debug.approve", "phi.debug", "pipeline.view")
    sam = who("sam", "debug.approve", "debug.request", "pipeline.view")
    vera = who("vera", "debug.request", "phi.debug", "pipeline.view")
    nobody = who("ned", "pipeline.view")
    auditor = who("ada", "audit.read")
    started = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(seconds=5)
    span = {"from": (started - datetime.timedelta(days=args.days)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "to": (started + datetime.timedelta(minutes=30)).strftime("%Y-%m-%dT%H:%M:%SZ")}

    print(">> A sealing key for the debugger, registered by a key admin")
    private = ec.generate_private_key(ec.SECP256R1())
    public = private.public_key().public_bytes(serialization.Encoding.PEM,
                                               serialization.PublicFormat.SubjectPublicKeyInfo).decode()
    der = private.public_key().public_bytes(serialization.Encoding.DER,
                                            serialization.PublicFormat.SubjectPublicKeyInfo)
    fingerprint = hashlib.sha256(der).hexdigest()
    expires = (started + datetime.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    status, answer = api.json("POST", "/operator-keys", keyadmin, {
        "reason": REASON, "principal": "dana-" + run, "publicKey": public, "expiresAt": expires})
    report(status == 200 and answer.get("fingerprint") == fingerprint, f"key registered ({status})")

    print(">> Tier 0 on one failed record (DA1) and one item (DA2)")
    status, listed = api.json("GET", "/failures?all=true", viewer)
    found = find_failures(listed, [])
    report(status == 200 and found, f"open failures listed: {len(found)} ({status})")
    if not found:
        print("     answer: " + json.dumps(listed)[:300])
        return 1
    item, seq = found[0]
    status, payload = api.call("POST", f"/failures/{item}/{seq}/shape", dana,
                               {"reason": REASON, "sealTo": fingerprint}, key=False)
    try:
        view, _ = unsealed(private, payload)
        shape = json.loads(view)
        report(status == 200 and shape.get("tier") == 0,
               f"shape of {item}/{seq}: tier {shape.get('tier')}, {len(view)} bytes, sealed")
        report(not leaks(view.decode(errors="replace")), "  no sample name or identifier in the shape")
    except Exception as failure:
        report(False, f"shape ({status}): {failure.__class__.__name__}: {payload[:300]!r}")
    status, payload = api.call("POST", f"/items/{item}/coverage", dana,
                               {"reason": REASON, "sealTo": fingerprint}, key=False)
    try:
        view, _ = unsealed(private, payload)
        coverage = json.loads(view)
        report(status == 200, f"coverage of {item}: {len(view)} bytes, sealed; keys {sorted(coverage)[:8]}")
        report(not leaks(view.decode(errors="replace")), "  no sample name or identifier in the coverage")
    except Exception as failure:
        report(False, f"coverage ({status}): {failure.__class__.__name__}: {payload[:300]!r}")
    status, payload = api.call("POST", f"/failures/{item}/{seq}/shape", nobody,
                               {"reason": REASON, "sealTo": fingerprint}, key=False)
    report(status == 403, f"shape refused without data.shape ({status})")

    print(">> Tier 0 summed over a span (DA3), small counts left out")
    for path, what in (("/failures/shape", "failures' shapes"), ("/items/coverage", "items' coverage")):
        status, payload = api.call("POST", path, dana, dict(span, reason=REASON, sealTo=fingerprint), key=False)
        if status == 200:
            try:
                view, _ = unsealed(private, payload)
                summed = json.loads(view)
                suppressed = summed.get("suppressed", {})
                report(summed.get("views", 0) >= 11,
                       f"{what} summed: {summed.get('views')} views, restricted left out"
                       f" {summed.get('restrictedLeftOut')}, sections {len(summed.get('sections', {}))},"
                       f" suppressed {sum(suppressed.values()) if suppressed else 0}")
                report(not leaks(view.decode(errors="replace")), "  no sample name or identifier in the sum")
                small = [entry for entries in summed.get("sections", {}).values() for entry in entries
                         if entry.get("views", 11) < 11]
                report(not small, f"  no entry seen in fewer than 11 views ({len(small)})")
            except Exception as failure:
                report(False, f"{what} ({status}): {failure.__class__.__name__}: {payload[:300]!r}")
        else:
            body = payload.decode(errors="replace")
            report(False, f"{what} summed ({status}): {body[:300]}")

    print(">> Finding the items behind a fault (DA3)")
    status, payload = api.call("POST", "/items/find", dana,
                               dict(span, reason=REASON, sealTo=fingerprint, identifiers=[PATIENT]), key=False)
    records = []
    try:
        view, _ = unsealed(private, payload)
        records = json.loads(view).get("records", [])
        report(status == 200 and records, f"a sample patient's records: {len(records)}")
        report(not leaks(view.decode(errors="replace")), "  the answer holds no identifier")
    except Exception as failure:
        report(False, f"find by patient ({status}): {failure.__class__.__name__}: {payload[:300]!r}")
    if records:
        resource = "Bundle/" + str(records[0].get("record"))
        status, payload = api.call("POST", "/items/find", dana,
                                   dict(span, reason=REASON, sealTo=fingerprint, resource=resource), key=False)
        try:
            view, _ = unsealed(private, payload)
            by_resource = json.loads(view).get("records", [])
            print(f"     by resource {resource}: {len(by_resource)} records (informative: whether a gold"
                  " record's ID is its Bundle's id is the set's choice)")
        except Exception as failure:
            report(False, f"find by resource ({status}): {failure.__class__.__name__}: {payload[:300]!r}")

    print(">> A debug case (DA5)")
    items = sorted({f for f, _ in found})[:5]
    status, case = api.json("POST", "/debug-cases", dana, {
        "reason": REASON, "ticket": "OPS-1", "stages": ["transform"], "items": items})
    report(status == 200 and case.get("state") == "awaiting-approval", f"opened over {len(items)} items ({status})")
    case_id = case.get("id")
    if not case_id:
        print("     answer: " + json.dumps(case)[:300])
        return 1
    status, answer = api.json("POST", f"/debug-cases/{case_id}/approve", dana, {"reason": REASON})
    report(status == 403 and answer.get("title") == "not-for-yourself", f"its opener can't approve it ({status} {answer.get('title')})")
    status, answer = api.json("POST", f"/debug-cases/{case_id}/approve", sam, {"reason": REASON})
    report(status == 200 and answer.get("state") == "open",
           f"approved by the security official; review due {answer.get('reviewDue')}")
    status, grant = api.json("POST", f"/debug-cases/{case_id}/grants", dana,
                             {"reason": REASON, "tier": 2, "phase": "diagnose", "hours": 2})
    report(status == 200, f"a tier 2 diagnose grant asked for ({status})")
    grant_id = grant.get("id")
    status, answer = api.json("POST", f"/debug-cases/{case_id}/grants", sam,
                              {"reason": REASON, "tier": 1, "phase": "diagnose"})
    report(status == 403 and answer.get("title") == "separation-of-duties",
           f"an approver can't hold a grant ({status} {answer.get('title')})")
    status, answer = api.json("POST", f"/debug-cases/{case_id}/grants/{grant_id}/approve", dana,
                              {"reason": REASON})
    report(status == 403 and answer.get("title") in ("not-for-yourself", "separation-of-duties"),
           f"nobody approves their own grant ({status} {answer.get('title')})")
    status, answer = api.json("POST", f"/debug-cases/{case_id}/grants/{grant_id}/approve", sam,
                              {"reason": REASON})
    report(status == 200 and answer.get("state") == "active", f"grant active until {answer.get('until')}")
    status, answer = api.json("POST", f"/debug-cases/{case_id}/grants", dana,
                              {"reason": REASON, "tier": 1, "phase": "verify"})
    report(status == 403 and answer.get("title") == "separate-verifier", f"the diagnoser can't also verify ({status} {answer.get('title')})")
    status, answer = api.json("POST", f"/debug-cases/{case_id}/grants/{grant_id}/revoke", sam,
                              {"reason": REASON})
    report(status == 200 and answer.get("state") == "revoked", f"grant revoked ({status})")
    status, answer = api.json("POST", f"/debug-cases/{case_id}/grants/{grant_id}/attest", sam,
                              {"reason": REASON})
    report(status == 200 and answer.get("attestedBy") == "sam-" + run, f"grant attested ({status})")
    status, verify = api.json("POST", f"/debug-cases/{case_id}/grants", vera,
                              {"reason": REASON, "tier": 1, "phase": "verify", "hours": 1})
    status2, answer = api.json("POST", f"/debug-cases/{case_id}/grants/{verify.get('id')}/approve", sam,
                               {"reason": REASON})
    report(status == 200 and status2 == 200, f"a verifier's grant asked for and approved ({status}, {status2})")
    status, answer = api.json("POST", f"/debug-cases/{case_id}/close", sam, {"reason": REASON})
    summary = answer.get("summary", {})
    report(status == 200 and answer.get("state") == "closed" and len(summary.get("grants", [])) == 2,
           f"closed with its summary: {len(summary.get('grants', []))} grants ({status})")
    status, shown = api.json("GET", f"/debug-cases/{case_id}", viewer)
    report(status == 200 and shown.get("state") == "closed"
           and all(g.get("state") == "revoked" for g in shown.get("grants", [])),
           f"a viewer reads it closed, every grant revoked ({status})")

    print(">> The audit journal")
    time.sleep(5)
    until = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=1)) \
        .strftime("%Y-%m-%dT%H:%M:%SZ")
    status, payload = api.call(
        "GET", f"/audit/events?from={started.strftime('%Y-%m-%dT%H:%M:%SZ')}&to={until}", auditor)
    events = [json.loads(line) for line in payload.decode().splitlines() if line.strip()]
    names = {}
    for event in events:
        name = event.get("event") or event.get("name") or ""
        names[name] = names.get(name, 0) + 1
    report(status == 200 and events, f"{len(events)} events read ({status})")
    for name in ("control.operator_key_register", "control.shape", "control.coverage", "control.find_items",
                 "control.debug_case_open", "control.debug_case_approve", "control.debug_grant_request",
                 "control.debug_grant_approve", "control.debug_grant_revoke", "control.debug_grant_attest",
                 "control.debug_case_close"):
        full = "sdh.audit." + name
        report(names.get(full, 0) > 0, f"{full}: {names.get(full, 0)}")
    report(not leaks(payload.decode(errors="replace")), "no event holds a sample name or identifier")
    print(f"{'PASSED' if failures == 0 else 'FAILED'}: {failures} failed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
