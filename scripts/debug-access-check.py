#!/usr/bin/env python3
"""Tries debug access, DA1 to DA6 (docs/DEBUG-ACCESS.md §13), on a transform stage's control API through the
sandbox's gateway (scripts/sandbox.sh gateway-up), and on its pipeline's split and convert stages' control APIs
when given, as a buyer's rehearsal would (SUPPORT-AND-DEBUG-ROLES.md §8).

With tokens signed by the control harness's test issuer, each principal holding only the permissions its role
names, it:
  - registers a sealing key for the debugger (by a key admin, never by the debugger);
  - reads a failed record's shape and an item's read coverage, sealed, opens them and checks no sample's name or
    identifier is in either;
  - sums both over a span, and finds the records naming a sample patient and holding a resource;
  - refuses all of it without data.shape;
  - runs a debug case: opened, refused to its opener's approval, approved, a grant asked for, approved, revoked
    and attested, a verifier's grant, closed with its summary;
  - replays a failed item under tier 2 grants (DA7), and, given an item of two documents (--multi-item), replays
    both its records and one alone, a fix that makes the failed one map, and a set stopped at its time limit, and
    checks the calls kept before each issue past the first 1,000 (DEBUG-ACCESS.md §13.18);
  - given the sandbox's set signer (--set-signer), maps that item at tier 0 with a fix signed but not deployed,
    and is refused a set signed by a stranger, a signature with no set and a set over a span (§13.18);
  - reads the audit journal for each step's event, and checks no event holds a sample's name or identifier.

Synthetic data only: the sandbox's samples are synthetic or de-identified (connector-core/src/test/resources/ccda).
Needs the cryptography package. Run with python3 -I.
"""
import argparse
import base64
import datetime
import hashlib
import http.client
import io
import json
import ssl
import struct
import subprocess
import sys
import tarfile
import tempfile
import threading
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
REASON = "Sandbox rehearsal OPS-1: debug access DA1 to DA6"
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
        # A role given as a callable is a token minted now: a token lasts 5 minutes, and the check outlasts it.
        headers = {"Authorization": "Bearer " + (bearer() if callable(bearer) else bearer)}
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


def sealed_parts(private, payload):
    """A sealed answer's parts, each opened on its own, checked against its trailer."""
    lines = [json.loads(line) for line in payload.decode().splitlines() if line.strip()]
    parts = [line["jwe"] for line in lines if "jwe" in line]
    trailer = lines[-1] if lines else {}
    if not trailer.get("end"):
        raise ValueError("no trailer: " + json.dumps(trailer)[:200])
    digest = hashlib.sha256("".join(parts).encode("ascii")).hexdigest()
    if trailer.get("parts") != len(parts) or trailer.get("sha256") != digest:
        raise ValueError("the trailer doesn't match the parts")
    return [open_jwe(private, part)[1] for part in parts]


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


def lineage(stage_api, bearer, item, tier, case_id, seal, seq=None):
    """A lineage call; its status, and the problem's JSON when refused."""
    body = {"reason": REASON, "sealTo": seal, "caseId": case_id, "tier": tier}
    if seq is not None:
        body["seq"] = seq
    status, payload = stage_api.call("POST", f"/items/{item}/lineage", bearer, body, key=False)
    if status == 200:
        return status, payload
    try:
        return status, json.loads(payload)
    except ValueError:
        return status, {"raw": payload.decode(errors="replace")[:300]}


def lineage_section(api, stages, private, fingerprint, public, keyadmin, dana, sam, item, seq, records, found):
    """DA6: a case over the failed item and a sample patient's item, naming every stage given; each item's forms
    at each stage, tiers 1 and 2; the refusals; every read in the case's summary. False when it can't go on."""
    names = [name for name, _ in stages]
    patient_item = next((str(r["item"]) for r in records if r.get("item") and str(r["item"]) != item), None)
    covered = [item] + ([patient_item] if patient_item else [])
    status, case = api.json("POST", "/debug-cases", dana, {
        "reason": REASON, "ticket": "OPS-2", "stages": names, "items": covered})
    case_id = case.get("id")
    report(status == 200 and case_id, f"a case over {len(covered)} items at {', '.join(names)} ({status})")
    if not case_id:
        print("     answer: " + json.dumps(case)[:300])
        return False
    status, _ = api.json("POST", f"/debug-cases/{case_id}/approve", sam, {"reason": REASON})
    report(status == 200, f"approved ({status})")
    status, answer = lineage(api, dana, item, 1, case_id, fingerprint)
    report(status == 403 and answer.get("title") == "no-active-grant",
           f"refused before a grant ({status} {answer.get('title')})")
    status, grant = api.json("POST", f"/debug-cases/{case_id}/grants", dana,
                             {"reason": REASON, "tier": 2, "phase": "diagnose", "hours": 1})
    grant_id = grant.get("id")
    status2, _ = api.json("POST", f"/debug-cases/{case_id}/grants/{grant_id}/approve", sam, {"reason": REASON})
    report(status == 200 and status2 == 200, f"a tier 2 grant asked for and approved ({status}, {status2})")
    # Each stage's case and grant: the one above where the stage's control API knows it; else, since a case is kept
    # where the stage keeps it, a case of the stage's own, so its forms are still read.
    under = {}
    own = []
    for name, stage_api in stages:
        if stage_api is api:
            under[name] = (case_id, grant_id)
            continue
        status, _ = stage_api.json("GET", f"/debug-cases/{case_id}", dana)
        report(status == 200, f"the case is known at {name} too ({status})")
        if status == 200:
            under[name] = (case_id, grant_id)
            continue
        expires = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=1)) \
            .strftime("%Y-%m-%dT%H:%M:%SZ")
        status, _ = stage_api.json("POST", "/operator-keys", keyadmin, {
            "reason": REASON, "principal": dana_name(dana), "publicKey": public, "expiresAt": expires})
        status1, stage_case = stage_api.json("POST", "/debug-cases", dana, {
            "reason": REASON, "ticket": "OPS-2", "stages": [name], "items": covered})
        status2, _ = stage_api.json("POST", f"/debug-cases/{stage_case.get('id')}/approve", sam, {"reason": REASON})
        status3, stage_grant = stage_api.json("POST", f"/debug-cases/{stage_case.get('id')}/grants", dana,
                                              {"reason": REASON, "tier": 2, "phase": "diagnose", "hours": 1})
        status4, _ = stage_api.json("POST", f"/debug-cases/{stage_case.get('id')}/grants/{stage_grant.get('id')}"
                                    "/approve", sam, {"reason": REASON})
        report((status, status1, status2, status3, status4) == (200,) * 5,
               f"  so a key, a case and a tier 2 grant of {name}'s own ({status}, {status1}, {status2}, {status3},"
               f" {status4})")
        under[name] = (stage_case.get("id"), stage_grant.get("id"))
        own.append((name, stage_api))
    read = {name: 0 for name, _ in stages}
    for each in covered:
        which = "the failed item" if each == item else "the sample patient's item"
        for name, stage_api in stages:
            for tier in (1, 2):
                case_id_here, grant_here = under[name]
                status, payload = lineage(stage_api, dana, each, tier, case_id_here, fingerprint)
                if status != 200:
                    report(False, f"{which} at {name}, tier {tier} ({status}): {json.dumps(payload)[:300]}")
                    continue
                try:
                    opened = sealed_parts(private, payload)
                except Exception as failure:
                    report(False, f"{which} at {name}, tier {tier}: {failure.__class__.__name__}: {failure}")
                    continue
                index = json.loads(opened[-1])
                forms = [json.loads(part) for part in opened[:-1]]
                read[name] += len(forms)
                kinds = {}
                for form in forms:
                    kinds[form.get("kind")] = kinds.get(form.get("kind"), 0) + 1
                report(index.get("stage") == name and index.get("tier") == tier and forms
                       and len(index.get("forms", [])) == len(forms) and index.get("grantId") == grant_here,
                       f"{which} at {name}, tier {tier}: {len(forms)} forms {kinds},"
                       f" {len(index.get('failures', []))} failures listed")
                if tier == 1:
                    text = "".join(form.get("content", "") for form in forms)
                    views = {}
                    for form in forms:
                        views[form.get("view")] = views.get(form.get("view"), 0) + 1
                    shown = sum(form.get("shown", 0) for form in forms)
                    masked = sum(form.get("masked", 0) for form in forms)
                    found_words = leaks(text) + leaks(json.dumps(index))
                    report(not found_words and masked > 0,
                           f"  views {views}, {shown} values shown, {masked} masked; no sample name or identifier"
                           + (f" (found {found_words})" if found_words else ""))
                else:
                    sizes = [len(base64.b64decode(form.get("content", ""))) for form in forms]
                    whole = all(form.get("encoding") == "base64" for form in forms) and all(
                        form.get("bytes") in (None, size) for form, size in zip(forms, sizes))
                    held = leaks("".join(base64.b64decode(form.get("content", "")).decode("utf-8", "replace")
                                         for form in forms))
                    report(whole, f"  {sum(sizes)} bytes as stored, each its stated length"
                           + (f"; holds {held}, as stored" if held else ""))
    status, payload = lineage(api, dana, item, 1, case_id, fingerprint, seq=seq)
    if status == 200:
        forms = [json.loads(part) for part in sealed_parts(private, payload)[:-1]]
        read["transform"] += len(forms)
        report(forms and all(form.get("seq") == seq for form in forms),
               f"one record (seq {seq}) at transform: {len(forms)} forms, all of it")
    else:
        report(False, f"one record at transform ({status}): {json.dumps(payload)[:300]}")
    other = next((f for f, _ in found if f not in covered), None)
    if other:
        status, answer = lineage(api, dana, other, 1, case_id, fingerprint)
        report(status == 403 and answer.get("title") == "no-active-grant",
               f"an item the case doesn't cover refused ({status} {answer.get('title')})")
    api.json("POST", f"/debug-cases/{case_id}/grants/{grant_id}/revoke", sam, {"reason": REASON})
    status, answer = api.json("POST", f"/debug-cases/{case_id}/close", sam, {"reason": REASON})
    report(status != 200, f"not closed with the grant's reads unattested ({status} {answer.get('title')})")
    api.json("POST", f"/debug-cases/{case_id}/grants/{grant_id}/attest", sam, {"reason": REASON})
    status, answer = api.json("POST", f"/debug-cases/{case_id}/close", sam, {"reason": REASON})
    listed = sum(len(g.get("readList", [])) for g in answer.get("summary", {}).get("grants", []))
    shared = sum(read[name] for name in read if under[name][0] == case_id)
    report(status == 200 and listed == shared, f"closed; its summary lists {listed} reads of the {shared} forms read")
    for name, stage_api in own:
        here, grant_here = under[name]
        stage_api.json("POST", f"/debug-cases/{here}/grants/{grant_here}/revoke", sam, {"reason": REASON})
        stage_api.json("POST", f"/debug-cases/{here}/grants/{grant_here}/attest", sam, {"reason": REASON})
        status, answer = stage_api.json("POST", f"/debug-cases/{here}/close", sam, {"reason": REASON})
        listed = sum(len(g.get("readList", [])) for g in answer.get("summary", {}).get("grants", []))
        report(status == 200 and listed == read[name],
               f"{name}'s own case closed; its summary lists {listed} reads of the {read[name]} forms read")
    return True


def replay(api, bearer, item, case_id, seal, fix=None):
    """A replay call; its status, and the problem's JSON when refused."""
    body = {"reason": REASON, "sealTo": seal, "caseId": case_id}
    if fix is not None:
        body["set"] = base64.b64encode(fix).decode("ascii")
    status, payload = api.call("POST", f"/items/{item}/replay", bearer, body, key=False)
    if status == 200:
        return status, payload
    try:
        return status, json.loads(payload)
    except ValueError:
        return status, {"raw": payload.decode(errors="replace")[:300]}


def replay_section(api, private, fingerprint, dana, sam, item, fix):
    """DA7: a case over the failed item at transform; the replay refused under tier 1, given under tier 2 with
    each record's outcome, issues, rules and values, refused with an unsigned set under a diagnose grant, given
    with it under a fix check's; every read in the case's summary."""
    status, case = api.json("POST", "/debug-cases", dana, {
        "reason": REASON, "ticket": "OPS-3", "stages": ["transform"], "items": [item]})
    case_id = case.get("id")
    status2, _ = api.json("POST", f"/debug-cases/{case_id}/approve", sam, {"reason": REASON})
    report(status == 200 and status2 == 200, f"a case over the failed item at transform ({status}, {status2})")
    grants = {}
    for tier, phase in ((1, "diagnose"), (2, "diagnose"), (2, "fix-check")):
        status, grant = api.json("POST", f"/debug-cases/{case_id}/grants", dana,
                                 {"reason": REASON, "tier": tier, "phase": phase, "hours": 1})
        status2, _ = api.json("POST", f"/debug-cases/{case_id}/grants/{grant.get('id')}/approve", sam,
                              {"reason": REASON})
        report(status == 200 and status2 == 200, f"a tier {tier} {phase} grant ({status}, {status2})")
        grants[(tier, phase)] = grant.get("id")
        if tier == 1:
            status, answer = replay(api, dana, item, case_id, fingerprint)
            report(status == 403 and answer.get("title") == "no-active-grant",
                   f"the replay refused under tier 1 ({status} {answer.get('title')})")
            api.json("POST", f"/debug-cases/{case_id}/grants/{grant.get('id')}/revoke", sam, {"reason": REASON})
        if phase == "diagnose" and tier == 2:
            status, answer = replay(api, dana, item, case_id, fingerprint, fix=fix)
            report(status == 403 and answer.get("title") == "no-active-grant",
                   f"an unsigned set refused under a diagnose grant ({status} {answer.get('title')})")
            status, payload = replay(api, dana, item, case_id, fingerprint)
            if status != 200:
                report(False, f"the replay ({status}): {json.dumps(payload)[:300]}")
                return False
            opened = sealed_parts(private, payload)
            index = json.loads(opened[-1])
            traces = [json.loads(part) for part in opened[:-1]]
            outcomes = {}
            for trace in traces:
                outcome = trace.get("stage", {}).get("outcome")
                outcomes[outcome] = outcomes.get(outcome, 0) + 1
            issues = sum(len(t.get("report", {}).get("issues", [])) for t in traces)
            calls = sum(t.get("calls", {}).get("total", 0) for t in traces)
            read = sum(len(t.get("read", [])) for t in traces)
            unread = sum(len(t.get("unread", [])) for t in traces)
            report(traces and index.get("own") is True and len(index.get("setDigest", "")) == 64
                   and len(index.get("records", [])) == len(traces),
                   f"replayed with the stage's set {index.get('set')} ({index.get('setDigest', '')[:12]}):"
                   f" {len(traces)} records, stage outcomes {outcomes}")
            report(calls > 0 and read > 0,
                   f"  {calls} rules fired, {issues} issues, {read} values read and {unread} never read")
            report(any(o != "mapped" for o in outcomes),
                   "  the failed record fails again as the stage runs it")
            own_digest = index.get("setDigest")
            # One grant waiting or active per person in a case: the diagnosis ends before the fix check.
            api.json("POST", f"/debug-cases/{case_id}/grants/{grant.get('id')}/revoke", sam, {"reason": REASON})
    status, payload = replay(api, dana, item, case_id, fingerprint, fix=fix)
    if status != 200:
        report(False, f"the replay with an unsigned set ({status}): {json.dumps(payload)[:300]}")
        return False
    opened = sealed_parts(private, payload)
    index = json.loads(opened[-1])
    report(index.get("own") is False and index.get("phase") == "fix-check"
           and index.get("setDigest") == own_digest,
           f"an unsigned set replayed under a fix check's grant: {len(opened) - 1} records, its digest"
           f" {index.get('setDigest', '')[:12]} (the deployed set's, given as the fix)")
    # One replay at a time in a pod: two asked for together, the one that comes second is refused.
    answers = []
    threads = [threading.Thread(target=lambda: answers.append(replay(api, dana, item, case_id, fingerprint,
                                                                     fix=fix)))
               for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    statuses = sorted(status for status, _ in answers)
    titles = [answer.get("title") for status, answer in answers if status != 200]
    report(statuses == [200, 409] and titles == ["replay-refused"],
           f"two replays at once: one given, one refused ({statuses} {titles})")
    for key in ((2, "diagnose"), (2, "fix-check")):
        grant_id = grants[key]
        api.json("POST", f"/debug-cases/{case_id}/grants/{grant_id}/revoke", sam, {"reason": REASON})
        api.json("POST", f"/debug-cases/{case_id}/grants/{grant_id}/attest", sam, {"reason": REASON})
    status, answer = api.json("POST", f"/debug-cases/{case_id}/close", sam, {"reason": REASON})
    reads = [r for g in answer.get("summary", {}).get("grants", []) for r in g.get("readList", [])]
    replays = sum(1 for r in reads if r.get("operation") == "replay")
    report(status == 200 and replays > 0, f"closed; its summary lists {replays} replay reads ({status})")
    return True


def changed_set(archive, path, change):
    """The set's .tar.gz with one file changed by `change` (its text in, new text out)."""
    out = io.BytesIO()
    with tarfile.open(fileobj=io.BytesIO(archive), mode="r:gz") as source, \
            tarfile.open(fileobj=out, mode="w:gz") as target:
        changed = False
        for member in source.getmembers():
            data = source.extractfile(member).read() if member.isfile() else None
            if member.name == path:
                data = change(data.decode()).encode()
                member.size = len(data)
                changed = True
            target.addfile(member, io.BytesIO(data) if data is not None else None)
    if not changed:
        raise ValueError(f"{path} isn't in the set")
    return out.getvalue()


# The fix: a care team member with no role (myra-jones-v7's one error) becomes a warning, not an error, under the
# same rule ID (CARETEAM-2, whose catalogue entry allows both).
CARE_TEAM_ERROR = ('common::Required("CARETEAM-2", fn, common::PerformerFunctionCode(performer),'
                   ' common::Where("Care team member'
                   ' act", act, "performer/functionCode"), "US Core CareTeam.participant.role 1..1",'
                   ' "data-absent-reason used", common::AbsentPrimitive("UNK"))')
CARE_TEAM_WARNING = ('check::ruleWarning("CARETEAM-2", common::Where("Care team member act", act,'
                     ' "performer/functionCode"),'
                     ' "missing (US Core CareTeam.participant.role 1..1); data-absent-reason used",'
                     ' common::AbsentPrimitive("UNK"))')


def fixed(text):
    """primary/careteam.wstl with the fix."""
    if CARE_TEAM_ERROR not in text:
        raise ValueError("the care team check isn't as expected")
    return text.replace(CARE_TEAM_ERROR, CARE_TEAM_WARNING)


def slowed(text):
    """main.wstl with a loop of 900 million steps first: far past the replay's 60 seconds, in little memory."""
    return text + ("\n// A loop far past the replay's time limit.\n"
                   "var slow: reduce(range(30000), 0, SlowRow($acc))\n"
                   "def SlowRow(n) reduce(range(30000), n, $acc + 1)\n")


def traces_of(private, payload):
    """A replay's traces and its index, opened."""
    opened = sealed_parts(private, payload)
    return [json.loads(part) for part in opened[:-1]], json.loads(opened[-1])


def stored(convert, bearer, item, records, wait=600):
    """Waits for the convert stage to have stored every record of an item: its status, or None if it didn't."""
    deadline = time.time() + wait
    status, answer = None, None
    while time.time() < deadline:
        status, answer = convert.json("GET", f"/items/{item}/status", bearer() if callable(bearer) else bearer)
        found = []
        find_key(answer, "expected", found)
        if status == 200 and found and found[0].get("expected") == records \
                and (found[0].get("done") or 0) + (found[0].get("failed") or 0) >= records:
            return found[0]
        time.sleep(5)
    # The item's status holds counts and states, no value.
    print(f"  the item's last status at convert ({status}): {json.dumps(answer)[:600]}")
    return None


def find_key(value, key, found):
    """Every object under a value holding a key."""
    if isinstance(value, dict):
        if key in value:
            found.append(value)
        for each in value.values():
            find_key(each, key, found)
    elif isinstance(value, list):
        for each in value:
            find_key(each, key, found)


def more_replays_section(api, convert, private, fingerprint, dana, sam, viewer, item, archive):
    """The replays §13.10 left untried: an item of two records (myra-jones-v7, which fails, then
    alice-newman, which maps), replayed whole and one record alone; a fix that makes the failed record map; a set
    stopped at its time limit, the pod serving a replay again after it."""
    # dana, sam and viewer give a fresh token each call: the section outlasts a token's 5 minutes.
    progress = stored(convert, viewer, item, 2)
    report(progress is not None, f"the two-document item {item[:8]} stored by convert: {progress}")
    if progress is None:
        return False
    status, case = api.json("POST", "/debug-cases", dana(), {
        "reason": REASON, "ticket": "OPS-4", "stages": ["transform"], "items": [item]})
    case_id = case.get("id")
    status2, _ = api.json("POST", f"/debug-cases/{case_id}/approve", sam(), {"reason": REASON})
    report(status == 200 and status2 == 200, f"a case over it at transform ({status}, {status2})")

    def grant(phase):
        status, answer = api.json("POST", f"/debug-cases/{case_id}/grants", dana(),
                                  {"reason": REASON, "tier": 2, "phase": phase, "hours": 1})
        status2, _ = api.json("POST", f"/debug-cases/{case_id}/grants/{answer.get('id')}/approve", sam(),
                              {"reason": REASON})
        report(status == 200 and status2 == 200, f"a tier 2 {phase} grant ({status}, {status2})")
        return answer.get("id")

    def end(grant_id):
        api.json("POST", f"/debug-cases/{case_id}/grants/{grant_id}/revoke", sam(), {"reason": REASON})
        api.json("POST", f"/debug-cases/{case_id}/grants/{grant_id}/attest", sam(), {"reason": REASON})

    def replayed(fix=None, seq=None):
        body = {"reason": REASON, "sealTo": fingerprint, "caseId": case_id}
        if fix is not None:
            body["set"] = base64.b64encode(fix).decode("ascii")
        if seq is not None:
            body["seq"] = seq
        started = time.time()
        status, payload = api.call("POST", f"/items/{item}/replay", dana(), body, key=False)
        took = time.time() - started
        if status != 200:
            report(False, f"the replay ({status}, {took:.0f} s): {payload[:300]!r}")
            return None, None, took
        traces, index = traces_of(private, payload)
        return traces, index, took

    diagnose = grant("diagnose")
    traces, index, took = replayed()
    if traces is None:
        return False
    outcomes = [t.get("stage", {}).get("outcome") for t in traces]
    seqs = [t.get("seq") for t in traces]
    report(len(traces) == 2 and [r.get("seq") for r in index.get("records", [])] == seqs
           and sorted(outcomes) == ["TRANSFORM_CHECK_FAILED", "mapped"],
           f"the whole item replayed: {len(traces)} records, seqs {seqs}, stage outcomes {outcomes} ({took:.0f} s)")
    failed_seq = next((t.get("seq") for t in traces if t.get("stage", {}).get("outcome") != "mapped"), None)
    # The calls kept (DEBUG-ACCESS.md §13.18): the first 1,000, and the 100 before each call raising an issue.
    calls = next((t.get("calls", {}) for t in traces if t.get("seq") == failed_seq), {})
    kept = calls.get("calls", [])
    numbers = {c.get("n") for c in kept}
    issues = [c for c in kept if c.get("issue")]
    late = [c for c in issues if c.get("n", 0) > 1000]
    report(calls.get("total", 0) > len(kept) and late and all(c["n"] - 99 in numbers for c in late)
           and all(c.get("function", "").endswith(("::warning", "::error", "::ruleWarning", "::ruleError"))
                   for c in issues),
           f"the failed record's calls: {len(kept)} kept of {calls.get('total')}, {len(issues)} raising an issue,"
           f" {len(late)} past the first 1,000, each with the 99 calls before it")
    mapped_seq = next((t.get("seq") for t in traces if t.get("stage", {}).get("outcome") == "mapped"), None)
    one, index, took = replayed(seq=mapped_seq)
    report(one is not None and len(one) == 1 and one[0].get("seq") == mapped_seq and index.get("seq") == mapped_seq,
           f"one record alone (seq {mapped_seq}): {len(one or [])} trace ({took:.0f} s)")
    end(diagnose)

    fix_check = grant("fix-check")
    fix = changed_set(archive, "primary/careteam.wstl", fixed)
    traces, index, took = replayed(fix=fix, seq=failed_seq)
    if traces is None:
        return False
    stage = traces[0].get("stage", {}) if traces else {}
    issues = traces[0].get("report", {}).get("issues", []) if traces else []
    warned = [i for i in issues if "CareTeam.participant.role" in json.dumps(i)]
    report(index.get("own") is False and stage.get("outcome") == "mapped"
           and traces[0].get("report", {}).get("outcome") == "mapped" and warned
           and all(i.get("severity") != "error" for i in warned),
           f"a fix that makes the failed record map: stage outcome {stage.get('outcome')}, the care team's role a"
           f" {warned[0].get('severity') if warned else 'missing'} now ({took:.0f} s)")
    slow = changed_set(archive, "main.wstl", slowed)
    traces, index, took = replayed(fix=slow, seq=mapped_seq)
    if traces is None:
        return False
    stage = traces[0].get("stage", {}).get("outcome") if traces else None
    in_report = traces[0].get("report", {}).get("outcome") if traces else None
    report(stage == "stopped" and in_report == "stopped" and 110 <= took <= 240,
           f"a set past its time limit stopped in each mode: stage {stage}, report {in_report} ({took:.0f} s,"
           f" two modes of 60 s)")
    traces, index, took = replayed(seq=mapped_seq)
    report(traces is not None and traces[0].get("stage", {}).get("outcome") == "mapped",
           f"the pod replays again after it: {traces[0].get('stage', {}).get('outcome') if traces else None}"
           f" ({took:.0f} s)")
    end(fix_check)
    status, answer = api.json("POST", f"/debug-cases/{case_id}/close", sam(), {"reason": REASON})
    reads = [r for g in answer.get("summary", {}).get("grants", []) for r in g.get("readList", [])]
    report(status == 200 and sum(1 for r in reads if r.get("operation") == "replay") >= 6,
           f"closed; its summary lists {len(reads)} reads ({status})")
    return True


def statement_signed(archive, jar, key):
    """A set's signature, base64, as a reviewer makes one: the line set-digest prints, signed with SHA-256."""
    with tempfile.TemporaryDirectory() as folder:
        path = f"{folder}/set.tar.gz"
        with open(path, "wb") as handle:
            handle.write(archive)
        statement = subprocess.run(["java", "-jar", jar, "set-digest", path], check=True, capture_output=True,
                                   timeout=120).stdout
    return base64.b64encode(key.sign(statement, ec.ECDSA(hashes.SHA256()))).decode("ascii"), statement.decode()


def candidate_section(api, private, fingerprint, dana, item, archive, signer, jar):
    """Coverage at tier 0 with a fix signed by the stage's signer, not deployed (DEBUG-ACCESS.md §13.18): the
    two-document item's failed record maps with it, and the report names the set; refused for a set a stranger
    signed, a signature with no set, and a set over a span."""
    def coverage(body, path=f"/items/{item}/coverage"):
        return api.call("POST", path, dana(), dict({"reason": REASON, "sealTo": fingerprint}, **body), key=False)

    status, payload = coverage({})
    try:
        own = json.loads(unsealed(private, payload)[0])
    except Exception as failure:
        report(False, f"coverage with the stage's set ({status}): {failure.__class__.__name__}: {payload[:300]!r}")
        return False
    outcomes = sorted(r.get("outcome") for r in own.get("records", []))
    report(status == 200 and len(outcomes) == 2 and "mapped" in outcomes and outcomes != ["mapped", "mapped"],
           f"coverage with the stage's set: outcomes {outcomes}")
    fix = changed_set(archive, "primary/careteam.wstl", fixed)
    with open(signer, "rb") as pem:
        key = serialization.load_pem_private_key(pem.read(), password=None)
    signature, statement = statement_signed(fix, jar, key)
    encoded = base64.b64encode(fix).decode("ascii")
    started = time.time()
    status, payload = coverage({"set": encoded, "signature": signature})
    took = time.time() - started
    try:
        signed = json.loads(unsealed(private, payload)[0])
    except Exception as failure:
        report(False, f"coverage with the signed fix ({status}): {failure.__class__.__name__}: {payload[:300]!r}")
        return False
    outcomes = sorted(r.get("outcome") for r in signed.get("records", []))
    report(status == 200 and outcomes == ["mapped", "mapped"] and signed.get("version") != own.get("version")
           and statement[:12] in (signed.get("version") or ""),
           f"coverage with a fix signed, not deployed: outcomes {outcomes}, version names it"
           f" ({statement[:12]}; {took:.0f} s)")
    report(not leaks(json.dumps(signed)), "  no sample name or identifier in it")
    stranger, _ = statement_signed(fix, jar, ec.generate_private_key(ec.SECP256R1()))
    status, payload = coverage({"set": encoded, "signature": stranger})
    report(status == 422 and b"set-not-signed" in payload, f"a set a stranger signed refused ({status})")
    status, payload = coverage({"signature": signature})
    report(status == 400, f"a signature with no set refused ({status})")
    now = datetime.datetime.now(datetime.timezone.utc)
    status, payload = coverage({"set": encoded, "signature": signature,
                                "from": (now - datetime.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                                "to": now.strftime("%Y-%m-%dT%H:%M:%SZ")}, path="/items/coverage")
    report(status == 400, f"a set over a span refused ({status})")
    return True


def streamed_lineage(stage_api, bearer, item, case_id, seal, on_first_part):
    """A tier 2 lineage call read part by part; on_first_part is called once the first part arrives. Gives the
    status, the parts read, and whether the answer ended with its trailer."""
    connection = http.client.HTTPSConnection(stage_api.host, stage_api.port, context=stage_api.context, timeout=600)
    body = json.dumps({"reason": REASON, "sealTo": seal, "caseId": case_id, "tier": 2}).encode()
    connection.request("POST", stage_api.prefix + "/api/v1" + f"/items/{item}/lineage", body=body,
                       headers={"Authorization": "Bearer " + bearer, "Content-Type": "application/json"})
    response = connection.getresponse()
    parts, ended, called = 0, False, False
    if response.status == 200:
        while True:
            line = response.readline()
            if not line:
                break
            if not line.strip():
                continue
            entry = json.loads(line)
            if "jwe" in entry:
                parts += 1
                if not called:
                    called = True
                    on_first_part()
            elif entry.get("end"):
                ended = True
    connection.close()
    return response.status, parts, ended


def edge_section(api, split, convert, private, fingerprint, dana, sam, viewer, auditor, restricted, big):
    """The lineage cases §13.7 left untried: a record with a restrictive security label (refused at tier 0, read
    at tier 1 under a grant and marked so); an item past 1,000 forms (refused whole at split, read by record); a
    grant revoked while a call reads (the call stops; the summary lists what was read). dana, sam and viewer give
    a fresh token each call."""
    ok = True
    for item, records, what in ((restricted, 1, "the restricted item"), (big, 1000, "the item of 1,000")):
        progress = stored(convert, viewer, item, records)
        report(progress is not None, f"{what} {item[:8]} stored by convert: {progress}")
        ok = ok and progress is not None
    if not ok:
        return False

    asked = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(seconds=5)
    status, payload = api.call("POST", f"/items/{restricted}/coverage", dana(),
                               {"reason": REASON, "sealTo": fingerprint}, key=False)
    # The API answers a refusal with its class only; why is in the audit event (sdh.outcome).
    time.sleep(3)
    until = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=1)
    _, events = api.call("GET", f"/audit/events?from={asked.strftime('%Y-%m-%dT%H:%M:%SZ')}"
                         f"&to={until.strftime('%Y-%m-%dT%H:%M:%SZ')}", auditor())
    why = [line for line in events.decode(errors="replace").splitlines()
           if "control.coverage" in line and restricted in line and "restricted" in line.replace(restricted, "")]
    report(status == 409 and b'"refused"' in payload and why,
           f"tier 0 coverage of the restricted item refused ({status}), audited as restricted ({len(why)} event)")

    status, case = api.json("POST", "/debug-cases", dana(), {
        "reason": REASON, "ticket": "OPS-5", "stages": ["split", "convert"], "items": [restricted, big]})
    case_id = case.get("id")
    status2, _ = api.json("POST", f"/debug-cases/{case_id}/approve", sam(), {"reason": REASON})
    report(status == 200 and status2 == 200, f"a case over both at split and convert ({status}, {status2})")

    def grant(tier):
        status, answer = api.json("POST", f"/debug-cases/{case_id}/grants", dana(),
                                  {"reason": REASON, "tier": tier, "phase": "diagnose", "hours": 1})
        status2, _ = api.json("POST", f"/debug-cases/{case_id}/grants/{answer.get('id')}/approve", sam(),
                              {"reason": REASON})
        report(status == 200 and status2 == 200, f"a tier {tier} diagnose grant ({status}, {status2})")
        return answer.get("id")

    def end(grant_id, revoke=True):
        if revoke:
            api.json("POST", f"/debug-cases/{case_id}/grants/{grant_id}/revoke", sam(), {"reason": REASON})
        api.json("POST", f"/debug-cases/{case_id}/grants/{grant_id}/attest", sam(), {"reason": REASON})

    tier1 = grant(1)
    status, payload = lineage(convert, dana(), restricted, 1, case_id, fingerprint)
    try:
        parts = sealed_parts(private, payload) if status == 200 else []
        index = json.loads(parts[-1]) if parts else {}
        forms = index.get("forms", [])
        report(status == 200 and forms and all(f.get("restricted") is True for f in forms),
               f"the restricted item at tier 1 at convert: {len(forms)} forms, each marked restricted ({status})")
        report(not leaks(b"".join(parts).decode(errors="replace")), "  no sample name or identifier at tier 1")
    except Exception as failure:
        report(False, f"lineage of the restricted item ({status}): {failure.__class__.__name__}")
    status, answer = lineage(split, dana(), big, 1, case_id, fingerprint)
    report(status == 400 and "1000 forms" in json.dumps(answer),
           f"the item of 1,000 refused whole at split, past 1,000 forms with the landed item ({status})")
    status, payload = lineage(split, dana(), big, 1, case_id, fingerprint, seq=7)
    try:
        parts = sealed_parts(private, payload) if status == 200 else []
        forms = json.loads(parts[-1]).get("forms", []) if parts else []
        report(status == 200 and len(forms) == 1 and forms[0].get("seq") == 7,
               f"  one record of it, seq 7, at split: {len(forms)} form ({status})")
    except Exception as failure:
        report(False, f"lineage of one record ({status}): {failure.__class__.__name__}")
    end(tier1)

    tier2 = grant(2)
    revoked = {}

    def revoke():
        revoked["status"], _ = api.json("POST", f"/debug-cases/{case_id}/grants/{tier2}/revoke", sam(),
                                        {"reason": REASON})

    started = time.time()
    status, parts, ended = streamed_lineage(convert, dana(), big, case_id, fingerprint, revoke)
    took = time.time() - started
    report(status == 200 and revoked.get("status") == 200 and 0 < parts < 1000 and not ended,
           f"a grant revoked mid-call: the call stopped after {parts} of 1,000 forms, no trailer"
           f" (revoke {revoked.get('status')}, {took:.1f} s)")
    status, answer = lineage(convert, dana(), big, 2, case_id, fingerprint, seq=0)
    report(status == 403, f"  and the next call is refused ({status})")
    end(tier2, revoke=False)
    status, answer = api.json("POST", f"/debug-cases/{case_id}/close", sam(), {"reason": REASON})
    grants = answer.get("summary", {}).get("grants", [])
    reads = [r for g in grants if g.get("id") == tier2 for r in g.get("readList", [])]
    report(status == 200 and 0 < len(reads) < 1000,
           f"closed; its summary lists {len(reads)} reads under the revoked grant, as far as the call got ({status})")
    return True


def export_form_check(api, private, fingerprint, dana, sign_off, failed=None):
    """Tier 0x with a sign-off set at the stage: a failure's shape in its export form, carrying the reference."""
    status, listed = api.json("GET", "/failures?all=true", dana)
    found = [failed] if failed else find_failures(listed, [])
    if not found:
        report(False, f"no open failure to shape ({status})")
        return
    item, seq = found[0]
    status, payload = api.call("POST", f"/failures/{item}/{seq}/shape", dana,
                               {"reason": REASON, "sealTo": fingerprint, "exportForm": True}, key=False)
    try:
        view, _ = unsealed(private, payload)
        form = json.loads(view)
        report(status == 200 and form.get("tier") == "0x" and form.get("signOff") == sign_off
               and item not in view.decode(errors="replace"),
               f"tier 0x of {item[:8]}/{seq} with the stage's sign-off {form.get('signOff')}, no item ID ({status})")
        report(not leaks(view.decode(errors="replace")), "  no sample name or identifier in the export form")
    except Exception as failure:
        report(False, f"export form ({status}): {failure.__class__.__name__}: {payload[:300]!r}")


def dana_name(bearer):
    """The subject a token, or a role minting one, names."""
    bearer = bearer() if callable(bearer) else bearer
    return json.loads(unb64(bearer.split(".")[1]))["sub"]


def producer_report_section(api, producer, operator, viewer, item, seq, span):
    """The producer's failure report at the transform stage (STAGES.md §15.9, 4e): the failure declined for the
    producer, then listed in the report with every issue the set raises in report mode, sealed to the producer's
    key; refused without pipeline.operate; the failure reopened after, as it was."""
    # Instants, not dates: a date is its start in UTC, so a span ending on today's date would leave today out.
    query = f"/failures/report?from={span['from']}&to={span['to']}"
    status, answer = api.json("POST", f"/failures/{item}/{seq}/decline", operator,
                              {"reason": REASON, "category": "producer"})
    report(status == 200, f"{item}/{seq} declined for the producer ({status})")
    try:
        status, answer = api.json("GET", query, viewer)
        report(status == 403, f"the report refused without pipeline.operate ({status})")
        status, answer = api.json("GET", query, operator)
        report(status == 200 and answer.get("stage") == "transform" and answer.get("report"),
               f"the report made: {answer.get('documents')} documents, {answer.get('issues')} issues ({status})")
        clear = json.dumps({k: v for k, v in answer.items() if k != "report"})
        report(item not in clear and not leaks(clear), "  its answer names no document or identifier")
        _, signed = open_jwe(producer, answer["report"])
        header, payload, _ = signed.decode("ascii").split(".")
        report(json.loads(unb64(header)).get("alg", "").startswith("ES"), "  signed with the stage's key")
        opened = json.loads(unb64(payload))
        mine = [d for d in opened.get("failures", []) if d.get("ref") == f"{item}:{seq}"]
        report(opened.get("type") == "sdh-failure-report" and len(mine) == 1,
               f"  opened with the producer's key: {item}:{seq} listed")
        if mine:
            document = mine[0]
            issues = document.get("issues", [])
            report(document.get("issuesFrom") == "report-mode" and issues
                   and all(i.get("rule") and i.get("line") for i in issues),
                   f"  {len(issues)} issues from the set in report mode, each with a rule and a line")
            report(document.get("rule") and document.get("errorAt"),
                   f"  the failing rule {document.get('rule')} at {document.get('errorAt')}")
            print(f"     its own identity: {'read' if document.get('documentIdentity') else 'none read'}"
                  f"; format {document.get('format')}")
    except Exception as failure:
        report(False, f"the producer's report: {failure.__class__.__name__}: {failure}")
    finally:
        status, _ = api.json("POST", f"/failures/{item}/{seq}/reopen", operator, {"reason": REASON})
        report(status == 200, f"{item}/{seq} reopened, as it was ({status})")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", required=True)
    parser.add_argument("--prefix", required=True, help="the gateway's route prefix for the stage")
    parser.add_argument("--ca", required=True)
    parser.add_argument("--key", required=True)
    parser.add_argument("--kid", required=True)
    parser.add_argument("--days", type=int, default=2, help="the span summed, ending now")
    parser.add_argument("--split-url", help="the same pipeline's split stage's control API, for lineage")
    parser.add_argument("--convert-url", help="the same pipeline's convert stage's control API, for lineage")
    parser.add_argument("--set", required=True, help="a WSTL set's .tar.gz, given to the replay as a fix")
    parser.add_argument("--set-signer", help="the stages' set signer's private key (PEM), to sign a fix for coverage")
    parser.add_argument("--transformer-jar", help="the transformer's jar, for set-digest")
    parser.add_argument("--restricted-item", help="an item of one C-CDA document labelled restricted (R)")
    parser.add_argument("--big-item", help="an item of 1,000 small C-CDA documents")
    parser.add_argument("--failed", help="the failure to start from, <item>/<seq>; else the newest open one")
    parser.add_argument("--export-sign-off", help="only try tier 0x, with the stage's sign-off set to this")
    parser.add_argument("--producer-key", help="the producer's private key (PEM), which the transform stage seals"
                        " the producer's failure report to")
    parser.add_argument("--multi-item", help="an item of two C-CDA documents, myra-jones-v7 then alice-newman,"
                        " for the replays §13.10 left untried")
    args = parser.parse_args()
    with open(args.key, "rb") as pem:
        issuer = serialization.load_pem_private_key(pem.read(), password=None)
    api = Api(args.url, args.prefix, args.ca)
    # The stages lineage is read at, in the pipeline's order.
    stages = [(name, Api(url, "", args.ca)) for name, url in (("split", args.split_url),
                                                              ("convert", args.convert_url)) if url]
    stages.append(("transform", api))
    run = uuid.uuid4().hex[:8]

    def who(name, *roles):
        return token(issuer, args.kid, name + "-" + run, list(roles))

    def role(name, *roles):
        """A role whose token is minted at each call."""
        return lambda: who(name, *roles)

    viewer = role("vic", "pipeline.view")
    keyadmin = role("kim", "keys.admin")
    # Both hold both debug permissions, so the refusals below are separation of duties, not a missing permission.
    dana = role("dana", "data.shape", "debug.request", "debug.approve", "phi.debug", "pipeline.view")
    sam = role("sam", "debug.approve", "debug.request", "pipeline.view")
    vera = role("vera", "debug.request", "phi.debug", "pipeline.view")
    nobody = role("ned", "pipeline.view")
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
    vera_private = ec.generate_private_key(ec.SECP256R1())
    vera_der = vera_private.public_key().public_bytes(serialization.Encoding.DER,
                                                      serialization.PublicFormat.SubjectPublicKeyInfo)
    vera_fingerprint = hashlib.sha256(vera_der).hexdigest()
    status, answer = api.json("POST", "/operator-keys", keyadmin, {
        "reason": REASON, "principal": "vera-" + run, "expiresAt": expires,
        "publicKey": vera_private.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo).decode()})
    report(status == 200 and answer.get("fingerprint") == vera_fingerprint,
           f"the verifier's key registered ({status})")

    chosen = None
    if args.failed:
        item_text, seq_text = args.failed.split("/")
        chosen = (item_text, int(seq_text))
    if args.export_sign_off:
        print(">> Tier 0x with the privacy official's sign-off set at the stage (DA4)")
        export_form_check(api, private, fingerprint, dana, args.export_sign_off, chosen)
        print(("FAILED: %d failed" % failures) if failures else "PASSED: 0 failed")
        return 1 if failures else 0

    print(">> Tier 0 on one failed record (DA1) and one item (DA2)")
    status, listed = api.json("GET", "/failures?all=true", viewer)
    found = find_failures(listed, [])
    report(status == 200 and found, f"open failures listed: {len(found)} ({status})")
    if not found:
        print("     answer: " + json.dumps(listed)[:300])
        return 1
    # The failure given, when given: the newest 50 may all be one large item's.
    item, seq = chosen or found[0]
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
    # Tier 0x (DA4): refused where the stage has no sign-off of the export form, stamped where it has one.
    status, payload = api.call("POST", f"/failures/{item}/{seq}/shape", dana,
                               {"reason": REASON, "sealTo": fingerprint, "exportForm": True}, key=False)
    if status == 200:
        try:
            view, _ = unsealed(private, payload)
            form = json.loads(view)
            report(form.get("tier") == "0x" and form.get("signOff"),
                   f"tier 0x export form of {item}/{seq}, with the stage's sign-off reference")
            report(not leaks(view.decode(errors="replace")), "  no sample name or identifier in the export form")
        except Exception as failure:
            report(False, f"export form: {failure.__class__.__name__}: {payload[:300]!r}")
    else:
        report(status == 403 and b"export-form-not-signed-off" in payload,
               f"tier 0x refused: no privacy official's sign-off set at the stage ({status})")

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
    # DA6's refusals under a live grant: a stage the case doesn't name, and a tier above the grant's.
    for name, stage_api in stages:
        if name == "transform":
            continue
        status, answer = lineage(stage_api, vera, items[0], 1, case_id, vera_fingerprint)
        report(status == 403 and answer.get("title") == "no-active-grant",
               f"lineage at {name}, which the case doesn't name, refused ({status} {answer.get('title')})")
    status, answer = lineage(api, vera, items[0], 2, case_id, vera_fingerprint)
    report(status == 403 and answer.get("title") == "no-active-grant",
           f"lineage at tier 2 under a tier 1 grant refused ({status} {answer.get('title')})")
    status, payload = api.call("POST", f"/items/{items[0]}/lineage", vera,
                               {"reason": REASON, "sealTo": vera_fingerprint, "caseId": case_id, "tier": 1},
                               key=False)
    try:
        parts = sealed_parts(vera_private, payload)
        report(status == 200 and parts, f"the verifier's tier 1 lineage at transform: {len(parts) - 1} forms")
    except Exception as failure:
        report(False, f"the verifier's lineage ({status}): {failure.__class__.__name__}: {payload[:300]!r}")
    status, answer = api.json("POST", f"/debug-cases/{case_id}/close", sam, {"reason": REASON})
    if status != 200:
        # The verifier's grant read (DA6, above): revoked and attested before the case closes.
        api.json("POST", f"/debug-cases/{case_id}/grants/{verify.get('id')}/revoke", sam, {"reason": REASON})
        api.json("POST", f"/debug-cases/{case_id}/grants/{verify.get('id')}/attest", sam, {"reason": REASON})
        status, answer = api.json("POST", f"/debug-cases/{case_id}/close", sam, {"reason": REASON})
    summary = answer.get("summary", {})
    report(status == 200 and answer.get("state") == "closed" and len(summary.get("grants", [])) == 2,
           f"closed with its summary: {len(summary.get('grants', []))} grants ({status})")
    status, shown = api.json("GET", f"/debug-cases/{case_id}", viewer)
    report(status == 200 and shown.get("state") == "closed"
           and all(g.get("state") == "revoked" for g in shown.get("grants", [])),
           f"a viewer reads it closed, every grant revoked ({status})")

    print(">> An item's lineage under a debug grant (DA6)")
    if not lineage_section(api, stages, private, fingerprint, public, keyadmin, dana, sam, item, seq, records,
                           found):
        return 1

    print(">> An item's replay under a debug grant (DA7)")
    with open(args.set, "rb") as handle:
        fix = handle.read()
    if not replay_section(api, private, fingerprint, dana, sam, item, fix):
        return 1
    if args.multi_item:
        print(">> Replays of more than one record, a fix that changes the outcome, the time limit (§13.14)")
        convert = dict(stages).get("convert")
        if convert is None or not more_replays_section(
                api, convert, private, fingerprint,
                lambda: who("dana", "data.shape", "debug.request", "debug.approve", "phi.debug", "pipeline.view"),
                lambda: who("sam", "debug.approve", "debug.request", "pipeline.view"),
                lambda: who("vic", "pipeline.view"), args.multi_item, fix):
            return 1
        if args.set_signer and args.transformer_jar:
            print(">> Coverage with a fix signed but not deployed (§13.18)")
            if not candidate_section(
                    api, private, fingerprint,
                    lambda: who("dana", "data.shape", "debug.request", "debug.approve", "phi.debug",
                                "pipeline.view"), args.multi_item, fix, args.set_signer, args.transformer_jar):
                return 1
    if args.restricted_item and args.big_item:
        print(">> Lineage's untried cases: a restricted record, past 1,000 forms, a grant ending mid-call (§13.16)")
        split, convert = dict(stages).get("split"), dict(stages).get("convert")
        if split is None or convert is None or not edge_section(
                api, split, convert, private, fingerprint,
                lambda: who("dana", "data.shape", "debug.request", "debug.approve", "phi.debug", "pipeline.view"),
                lambda: who("sam", "debug.approve", "debug.request", "pipeline.view"),
                lambda: who("vic", "pipeline.view"), lambda: who("ada", "audit.read"),
                args.restricted_item, args.big_item):
            return 1

    if args.producer_key:
        print(">> The producer's failure report (STAGES.md §15.9, 4e)")
        with open(args.producer_key, "rb") as pem:
            producer = serialization.load_pem_private_key(pem.read(), password=None)
        producer_report_section(api, producer, role("olga", "pipeline.operate", "pipeline.view"), viewer,
                                item, seq, span)

    print(">> The audit journal")
    time.sleep(5)
    until = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=1)) \
        .strftime("%Y-%m-%dT%H:%M:%SZ")
    status, payload = api.call(
        "GET", f"/audit/events?from={started.strftime('%Y-%m-%dT%H:%M:%SZ')}&to={until}",
        # Minted here: a token lasts 5 minutes, and the replays before this outlast it.
        who("ada", "audit.read"))
    events = [json.loads(line) for line in payload.decode().splitlines() if line.strip()]
    names = {}
    for event in events:
        name = event.get("event") or event.get("name") or ""
        names[name] = names.get(name, 0) + 1
    report(status == 200 and events, f"{len(events)} events read ({status})")
    for name in ("control.operator_key_register", "control.shape", "control.coverage", "control.find_items",
                 "control.debug_case_open", "control.debug_case_approve", "control.debug_grant_request",
                 "control.debug_grant_approve", "control.debug_grant_revoke", "control.debug_grant_attest",
                 "control.debug_case_close", "control.lineage", "control.replay"):
        full = "sdh.audit." + name
        report(names.get(full, 0) > 0, f"{full}: {names.get(full, 0)}")
    if args.producer_key:
        # Through the control API, as every operation there is: control.<operation> (admin.producer_report from the
        # command line).
        full = "sdh.audit.control.producer_report"
        report(names.get(full, 0) > 0, f"{full}: {names.get(full, 0)}")
    if args.multi_item and args.set_signer and args.transformer_jar:
        candidates = [e for e in events if (e.get("event") or e.get("name")) == "sdh.audit.control.coverage"
                      and "candidate" in json.dumps(e)]
        report(candidates and all("set_digest" in json.dumps(e) and "set_signer" in json.dumps(e)
                                  for e in candidates),
               f"coverage with a signed set audited with its digest and signer: {len(candidates)}")
    report(not leaks(payload.decode(errors="replace")), "no event holds a sample name or identifier")
    print(f"{'PASSED' if failures == 0 else 'FAILED'}: {failures} failed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
