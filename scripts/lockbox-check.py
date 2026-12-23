"""The control-API half of the sandbox's lockbox check (LOCKBOX.md §9, LB8; SOAK-TESTS.md §5; scripts/sandbox.sh
lockbox-check), and the files it feeds the pipeline. Synthetic data only. Prints item IDs (shortened), counts, codes
and outcomes: never a value of a record, a patient's identifier or a Consent.

  documents --base <C-CDA> --out <dir> --run <id> A B C ...
      one document per person, the base with its patient's identifier made the run's own for each, and that
      identifier, as a FHIR identifier (system|value), in <dir>/<name>.id beside <dir>/<name>.xml.
  feed --out <file> [--full] <restriction>=<identifier file>[:inactive] ...
      a Bundle of lockbox Consents, as the custodian's consent system sends one (LOCKBOX.md §6.2): each denies
      disclosure of all the person's records, on PHIPA, and is named <restriction> (system|value); :inactive
      withdraws it. --full makes it a full set (searchset).
  operator --url ... --items <JSON> --people <JSON>
      with the gateway up: the transform stage's register through its control API, and the operator views at split,
      convert and transform. See operator() for what it checks.
  restore --url ... --expect <JSON>
      with the gateway up and the workers held: restore-check, restore-repair (four eyes), restore-check again, on
      the transform stage, after the register was put back to an earlier time (LOCKBOX.md §6.11).

Needs the cryptography package; reuses scripts/debug-access-check.py's helpers. Run with python3 -I.
"""
import argparse
import base64
import datetime
import hashlib
import importlib.util
import json
import pathlib
import re
import sys
import time
import uuid

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature

HERE = pathlib.Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location("dac", HERE / "debug-access-check.py")
dac = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(dac)

REASON = "Sandbox rehearsal OPS-8: the lockbox, LB8"
BASIS = "https://www.smiledigitalhealth.com/fhir/sdh/CodeSystem/restriction-basis"
SCOPE = "http://terminology.hl7.org/CodeSystem/consentscope"
ACTION = "http://terminology.hl7.org/CodeSystem/consentaction"
report = dac.report


# --- Files fed to the pipeline -----------------------------------------------------------------------------------

def documents(args):
    """One document per person, each with an identifier of the run's own."""
    base = pathlib.Path(args.base).read_text()
    role = re.search(r"<patientRole[^>]*>", base)
    ident = re.compile(r'<id\s+([^>]*?)extension="[^"]*"([^>]*)/>')
    found = ident.search(base, role.end()) if role else None
    root = re.search(r'root="([^"]+)"', found.group(0)) if found else None
    if not found or not root:
        print("lockbox-check: the base document has no patient identifier with a root and an extension")
        return 1
    out = pathlib.Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    for name in args.names:
        value = f"LBX-{args.run}-{name}"
        changed = base[:found.start()] + f'<id {found.group(1)}extension="{value}"{found.group(2)}/>' \
            + base[found.end():]
        # The document's own id too, so each is a document of its own, with records of its own.
        changed = re.sub(r'(<ClinicalDocument[^>]*>.*?<id\s[^>]*?extension=")[^"]*(")',
                         lambda m: m.group(1) + f"lbx-{args.run}-{name}" + m.group(2), changed, count=1,
                         flags=re.S)
        (out / f"{name}.xml").write_text(changed)
        (out / f"{name}.id").write_text(f"urn:oid:{root.group(1)}|{value}")
    print(f"lockbox-check: {len(args.names)} document(s), one person each")
    return 0


def consent(restriction, identifier, active=True):
    """A lockbox Consent: the person denies disclosure of all their records, on PHIPA."""
    system, value = identifier.split("|", 1)
    r_system, r_value = restriction.split("|", 1)
    return {
        "resourceType": "Consent",
        "contained": [{"resourceType": "Patient", "id": "p", "identifier": [{"system": system, "value": value}]}],
        "identifier": [{"system": r_system, "value": r_value}],
        "status": "active" if active else "inactive",
        "scope": {"coding": [{"system": SCOPE, "code": "patient-privacy"}]},
        "category": [{"coding": [{"system": "http://loinc.org", "code": "59284-0"}]}],
        "patient": {"reference": "#p"},
        "policyRule": {"coding": [{"system": BASIS, "code": "ontario-phipa"}]},
        "provision": {"type": "deny", "action": [{"coding": [{"system": ACTION, "code": "disclose"}]}]},
    }


def feed(args):
    """A Bundle of Consents for the consent feed."""
    entries = []
    for each in args.consents:
        restriction, rest = each.split("=", 1)
        path, _, state = rest.partition(":")
        identifier = pathlib.Path(path).read_text().strip()
        entries.append({"resource": consent(restriction, identifier, state != "inactive")})
    bundle = {"resourceType": "Bundle", "type": "searchset" if args.full else "collection", "entry": entries}
    pathlib.Path(args.out).write_text(json.dumps(bundle))
    print(f"lockbox-check: a feed file of {len(entries)} Consent(s)")
    return 0


# --- The control API ---------------------------------------------------------------------------------------------

def token(key, kid, subject, roles):
    """A test issuer's token, as debug-access-check's, signed in just now (auth_time): an override on consent or an
    emergency needs it (LOCKBOX.md §6.6)."""
    now = int(time.time())
    header = {"alg": "ES256", "typ": "JWT", "kid": kid}
    claims = {"iss": dac.ISSUER, "aud": dac.AUDIENCE, "sub": subject, "groups": roles, "amr": ["pwd", "mfa"],
              "auth_time": now, "iat": now, "nbf": now, "exp": now + 300, "jti": str(uuid.uuid4())}
    signing = (dac.b64(json.dumps(header).encode()) + "." + dac.b64(json.dumps(claims).encode())).encode()
    r, s = decode_dss_signature(key.sign(signing, ec.ECDSA(hashes.SHA256())))
    return signing.decode() + "." + dac.b64(r.to_bytes(32, "big") + s.to_bytes(32, "big"))


def apis(args):
    """The transform stage's control API (through the gateway) and split's and convert's."""
    api = dac.Api(args.url, args.prefix, args.ca)
    return api, [("split", dac.Api(args.split_url, "", args.ca)), ("convert", dac.Api(args.convert_url, "", args.ca)),
                 ("transform", api)]


def roles(args):
    """A function minting a role's token for a principal of the run's own."""
    with open(args.key, "rb") as pem:
        issuer = serialization.load_pem_private_key(pem.read(), password=None)
    run = uuid.uuid4().hex[:8]

    def role(name, *granted):
        return lambda: token(issuer, args.kid, name + "-" + run, list(granted))
    return role, run


def refused(status, payload):
    """Whether a view was refused: 409, "refused". The API names only the refusal's class; why (sdh.outcome
    lockboxed) is in the stage's audit event, which the audit journal step counts."""
    text = json.dumps(payload) if not isinstance(payload, (bytes, bytearray)) else payload.decode(errors="replace")
    return status == 409 and '"refused"' in text


def view(stage_api, bearer, item, case_id, fingerprint):
    """An item's tier 1 lineage at a stage: its status and answer."""
    status, payload = dac.lineage(stage_api, bearer, item, 1, case_id, fingerprint)
    return status, payload


def latest(api, bearer, name):
    """A restriction's latest version, as GET /restrictions lists it; {} if it isn't listed."""
    status, answer = api.json("GET", "/restrictions?limit=500", bearer)
    for each in answer.get("restrictions", []) if status == 200 else []:
        if each.get("restriction") == name:
            return each
    return {}


def operator(args):
    """The register through the control API, and the operator views (LB4–LB6, LB7a's rematch):

      - an operator without consent.manage can't add a restriction;
      - a restriction added by an operator for person A is taken, its first pass finding A's records at once;
      - A's item is refused at split, convert and transform (LB4), and D's, whom nothing restricts, is shown;
      - the feed's restriction for C is withdrawn by an operator;
      - an override on a PHIPA ground (risk of harm to others) for one operator over A's restriction: in force at
        once, A's item then shown to that operator alone, revoked, refused again, then reviewed by another (LB5);
      - restriction-rematch on B's restriction, active (LB7a; a resolving one has nothing to match again);
      - the consent feed's files: taken, and the unsigned and wrongly signed ones refused (LB6);
      - the audit journal holds each of these events.
    """
    items = json.loads(args.items)
    people = json.loads(args.people)
    api, stages = apis(args)
    role, run = roles(args)
    keyadmin = role("kim", "keys.admin")
    dana = role("dana", "data.shape", "debug.request", "phi.debug", "pipeline.view", "restriction.override")
    sam = role("sam", "debug.approve", "pipeline.view")
    cora = role("cora", "consent.manage", "pipeline.view")
    rhea = role("rhea", "restriction.review", "pipeline.view")
    viewer = role("vic", "pipeline.view")
    auditor = role("ada", "audit.read", "pipeline.view")
    started = datetime.datetime.now(datetime.timezone.utc)
    since = (started - datetime.timedelta(seconds=5)).strftime("%Y-%m-%dT%H:%M:%SZ")

    print(">> A sealing key for the debugger, a case over A's and D's items, and a tier 1 grant")
    private = ec.generate_private_key(ec.SECP256R1())
    public = private.public_key().public_bytes(serialization.Encoding.PEM,
                                               serialization.PublicFormat.SubjectPublicKeyInfo).decode()
    der = private.public_key().public_bytes(serialization.Encoding.DER,
                                            serialization.PublicFormat.SubjectPublicKeyInfo)
    fingerprint = hashlib.sha256(der).hexdigest()
    status, _ = api.json("POST", "/operator-keys", keyadmin, {
        "reason": REASON, "principal": "dana-" + run, "publicKey": public,
        "expiresAt": (started + datetime.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")})
    report(status == 200, f"key registered ({status})")
    status, case = api.json("POST", "/debug-cases", dana, {
        "reason": REASON, "ticket": "OPS-8", "stages": ["split", "convert", "transform"],
        "items": [items["A"], items["D"]]})
    case_id = case.get("id")
    status2, _ = api.json("POST", f"/debug-cases/{case_id}/approve", sam, {"reason": REASON})
    status3, grant = api.json("POST", f"/debug-cases/{case_id}/grants", dana,
                              {"reason": REASON, "tier": 1, "phase": "diagnose", "hours": 1})
    status4, _ = api.json("POST", f"/debug-cases/{case_id}/grants/{grant.get('id')}/approve", sam,
                          {"reason": REASON})
    report((status, status2, status3, status4) == (200, 200, 200, 200),
           f"case and grant ({status}, {status2}, {status3}, {status4})")

    try:
        print(">> Before A's restriction: A's item is shown at transform")
        status, _ = view(api, dana, items["A"], case_id, fingerprint)
        report(status == 200, f"A's item shown before ({status})")

        print(">> A restriction added by an operator (LB6)")
        body = {"reason": REASON, "consent": consent(people["A"]["restriction"], people["A"]["identifier"])}
        status, _ = api.json("POST", "/restrictions", viewer, body)
        report(status == 403, f"refused without consent.manage ({status})")
        status, answer = api.json("POST", "/restrictions", cora, body)
        report(status == 200 and answer.get("change") == "new_version",
               f"taken ({status}, {answer.get('change')})")
        report((answer.get("firstPass") or 0) >= 1, f"its first pass found A's records at once "
                                                   f"({answer.get('firstPass')})")
        state = latest(api, cora, people["A"]["restriction"])
        report(state.get("status") in ("resolving", "active") and state.get("source") == "operator",
               f"listed as {state.get('status')}, from {state.get('source')}")

        print(">> The operator views (LB4)")
        for name, stage_api in stages:
            status, payload = view(stage_api, dana, items["A"], case_id, fingerprint)
            report(refused(status, payload), f"A's item refused at {name} ({status})")
            status, _ = view(stage_api, dana, items["D"], case_id, fingerprint)
            report(status == 200, f"D's item shown at {name} ({status})")

        print(">> The feed's restriction for C, withdrawn by an operator")
        status, answer = api.json("POST", "/restrictions/withdraw", cora,
                                  {"reason": REASON, "restriction": people["C"]["restriction"]})
        report(status == 200 and answer.get("change") == "withdrawn", f"withdrawn ({status}, {answer.get('change')})")

        print(">> An override over A's restriction for one operator (LB5)")
        status, grant_a = api.json("POST", "/restriction-overrides", viewer, {
            "reason": REASON, "restriction": people["A"]["restriction"], "granteeKind": "operator",
            "grantee": "dana-" + run, "ground": "risk-of-harm-to-others", "minutes": 15})
        report(status == 403, f"refused without restriction.override ({status})")
        status, grant_a = api.json("POST", "/restriction-overrides", dana, {
            "reason": REASON, "restriction": people["A"]["restriction"], "granteeKind": "operator",
            "grantee": "dana-" + run, "ground": "risk-of-harm-to-others", "minutes": 15})
        report(status == 200 and grant_a.get("state") == "active",
               f"in force at once on a PHIPA ground ({status}, {grant_a.get('state')})")
        status, _ = view(api, dana, items["A"], case_id, fingerprint)
        report(status == 200, f"A's item shown to its grantee ({status})")
        status, revoked = api.json("POST", f"/restriction-overrides/{grant_a.get('id')}/revoke", rhea,
                                   {"reason": REASON})
        report(status == 200 and revoked.get("state") in ("revoked", "ended"),
               f"revoked ({status}, {revoked.get('state')})")
        status, payload = view(api, dana, items["A"], case_id, fingerprint)
        report(refused(status, payload), f"A's item refused again ({status})")
        status, waiting = api.json("GET", "/restriction-overrides?unreviewed=true", rhea)
        report(status == 200 and any(o.get("id") == grant_a.get("id") for o in waiting.get("overrides", [])),
               f"on the review list ({status})")
        status, reviewed = api.json("POST", f"/restriction-overrides/{grant_a.get('id')}/review", dana,
                                    {"reason": REASON})
        report(status in (403, 409), f"its requester can't review it ({status})")
        status, reviewed = api.json("POST", f"/restriction-overrides/{grant_a.get('id')}/review", rhea,
                                    {"reason": REASON})
        report(status == 200, f"reviewed by another ({status})")

        print(">> restriction-rematch (LB7a)")
        status, answer = api.json("POST", "/restrictions/rematch", cora,
                                  {"reason": REASON, "restriction": people["B"]["restriction"]})
        report(status == 200 and len(answer.get("rematched", [])) == 1,
               f"matched again ({status}, {len(answer.get('rematched', []))})")

        print(">> The consent feed's files (LB6)")
        status, answer = api.json("GET", "/consent-feed", cora)
        files = answer.get("files", []) if status == 200 else []
        outcomes = {}
        for each in files:
            outcomes[str(each.get("state"))] = outcomes.get(str(each.get("state")), 0) + 1
        report(outcomes.get("taken", 0) >= 1, f"taken: {outcomes.get('taken', 0)}")
        report(outcomes.get("refused", 0) >= 2, f"refused (unsigned, a key not trusted): "
                                                f"{outcomes.get('refused', 0)}")
        state = latest(api, cora, people["B"]["restriction"])
        report(state.get("source") == "feed" and state.get("status") in ("resolving", "active"),
               f"B's restriction from the feed, {state.get('status')}")
        state = latest(api, cora, people["C"]["restriction"])
        report(state.get("status") == "withdrawn", f"C's restriction {state.get('status')}")

        print(">> The audit journal")
        # One event a line (NDJSON); an event written a moment ago may still be in the journal's batch.
        time.sleep(5)
        until = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=1)) \
            .strftime("%Y-%m-%dT%H:%M:%SZ")
        status, payload = api.call("GET", f"/audit/events?from={since}&to={until}", auditor)
        lines = payload.decode(errors="replace").splitlines() if status == 200 else []
        names = {}
        for line in lines:
            if line.strip():
                event = json.loads(line)
                name = str(event.get("event") or event.get("name") or "").removeprefix("sdh.audit.")
                names[name] = names.get(name, 0) + 1
        report(status == 200 and lines, f"{len(lines)} events read ({status})")
        for event in ("restriction.received", "restriction.overridden", "restriction.override_ended",
                      "restriction.rematched"):
            report(names.get(event, 0) > 0, f"{event} audited ({names.get(event, 0)})")
        held = [line for line in lines if "control.lineage" in line and "lockboxed" in line]
        report(len(held) >= 2, f"A's views at transform refused as lockboxed ({len(held)}, before and after the "
                               "override)")
    finally:
        api.json("POST", f"/debug-cases/{case_id}/grants/{grant.get('id')}/revoke", sam, {"reason": REASON})
        api.json("POST", f"/debug-cases/{case_id}/grants/{grant.get('id')}/attest", sam, {"reason": REASON})

    print(("FAILED: %d failed" % dac.failures) if dac.failures else "PASSED: 0 failed")
    return 1 if dac.failures else 0


def follow(api, bearer, operation, wait=900):
    """Waits for an operation to end; its record."""
    deadline = time.time() + wait
    record = {}
    while time.time() < deadline:
        status, record = api.json("GET", f"/operations/{operation}", bearer)
        if str(record.get("state", "")).lower() in ("done", "failed", "rejected", "expired", "cancelled"):
            return record
        time.sleep(3)
    return record


def lockbox_changes(answer):
    """A restore report's lockbox changes, by state."""
    states = {}
    for change in answer.get("changes", []):
        if str(change.get("kind", "")).lower() in ("restriction", "override"):
            states[str(change.get("state"))] = states.get(str(change.get("state")), 0) + 1
    return states


def restore(args):
    """restore-check, restore-repair and restore-check again on the transform stage, after the register was put back
    to before the changes named in --expect (LOCKBOX.md §6.11): the check reports them to replay, the repair puts
    them back, and the register then lists them as they were."""
    expect = json.loads(args.expect)
    api, _ = apis(args)
    role, _ = roles(args)
    dana = role("dana", "data.admin", "pipeline.view")
    dirk = role("dirk", "data.admin", "pipeline.view")
    cora = role("cora", "consent.manage", "pipeline.view")

    print(">> restore-check: the register's changes since the restore's point")
    # Refused (400) while a lease of the pipeline is live: the stopped pods' leases expire within a few minutes.
    deadline = time.monotonic() + 300
    status, answer = api.json("GET", "/restore/check", dana)
    while status == 400 and time.monotonic() < deadline:
        time.sleep(10)
        status, answer = api.json("GET", "/restore/check", dana)
    states = lockbox_changes(answer)
    report(status == 200 and states.get("to-replay", 0) >= len(expect),
           f"lockbox changes to replay: {states.get('to-replay', 0)} ({status})")
    report(status == 200 and not answer.get("whole", True), f"not whole until repaired ({answer.get('whole')})")

    print(">> restore-repair, four eyes")
    status, asked = api.json("POST", "/restore/repair", dana, {"reason": REASON, "ticket": "OPS-8"})
    operation = asked.get("id") or asked.get("operationId")
    status2, _ = api.json("POST", f"/operations/{operation}/approve", dirk, {"reason": REASON})
    record = follow(api, dana, operation)
    report(status in (200, 202) and status2 == 200 and str(record.get("state")).lower() == "done",
           f"repaired ({status}, {status2}, {record.get('state')})")
    # The report is the operation record's result (/result serves sealed results only).
    states = lockbox_changes(record.get("result") or {})
    report(states.get("replayed", 0) >= len(expect), f"lockbox changes replayed: {states.get('replayed', 0)}")

    print(">> restore-check again, and the register")
    status, answer = api.json("GET", "/restore/check", dana)
    states = lockbox_changes(answer)
    report(status == 200 and states.get("to-replay", 0) == 0 and states.get("diverged", 0) == 0,
           f"nothing left to replay ({states})")
    for name, want in expect.items():
        state = latest(api, cora, name)
        report(state.get("status") in want.split("|"), f"a restriction back as {state.get('status')} (want {want})")

    if args.withdraw:
        # A withdrawal is the restriction's latest Consent, unsealed and taken again as inactive.
        print(">> A restriction put back, withdrawn: its Consent opens")
        status, answer = api.json("POST", "/restrictions/withdraw", cora,
                                  {"reason": REASON, "restriction": args.withdraw})
        report(status == 200 and answer.get("change") == "withdrawn", f"withdrawn ({status}, {answer.get('change')})")
    if args.purge:
        # Asked for only: the workers, held now, carry it out.
        print(">> A restricted item's purge asked for, four eyes")
        status, asked = api.json("POST", f"/items/{args.purge}/purge", dana, {"reason": REASON, "ticket": "OPS-9"})
        operation = asked.get("id") or asked.get("operationId")
        status2, _ = api.json("POST", f"/operations/{operation}/approve", dirk, {"reason": REASON})
        deadline, listed = time.monotonic() + 60, False
        while not listed and time.monotonic() < deadline:
            time.sleep(2)
            listed = args.purge in json.dumps(api.json("GET", "/purges", dana)[1])
        report(listed, f"the purge is taken ({status}, {status2})")

    print(("FAILED: %d failed" % dac.failures) if dac.failures else "PASSED: 0 failed")
    return 1 if dac.failures else 0


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    p = commands.add_parser("documents")
    p.add_argument("--base", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--run", required=True)
    p.add_argument("names", nargs="+")
    p = commands.add_parser("feed")
    p.add_argument("--out", required=True)
    p.add_argument("--full", action="store_true")
    p.add_argument("consents", nargs="+")
    for name in ("operator", "restore"):
        p = commands.add_parser(name)
        p.add_argument("--url", required=True)
        p.add_argument("--prefix", required=True, help="the gateway's route prefix for the transform stage")
        p.add_argument("--ca", required=True)
        p.add_argument("--key", required=True)
        p.add_argument("--kid", required=True)
        p.add_argument("--split-url", required=True)
        p.add_argument("--convert-url", required=True)
        if name == "operator":
            p.add_argument("--items", required=True, help="JSON: the check's items by person")
            p.add_argument("--people", required=True, help="JSON: each person's restriction and identifier")
        else:
            p.add_argument("--expect", required=True, help="JSON: restriction names and the status each is back as")
            p.add_argument("--withdraw", help="a restriction to withdraw once it is back")
            p.add_argument("--purge", help="an item to ask the purge of, at the transform stage")
    args = parser.parse_args()
    return {"documents": documents, "feed": feed, "operator": operator, "restore": restore}[args.command](args)


if __name__ == "__main__":
    raise SystemExit(main())
