"""The control-API half of the sandbox's CSV privacy check (CSV-PRIVACY.md §9; scripts/sandbox.sh csv-privacy-check),
run once its files have reached gold and the feed's restriction is in the register, with the gateway up and the
split and convert stages' control APIs running. Synthetic data only.

  - opens a debug case over the check's files at split, convert and transform, approved by a second person, and a
    tier 1 grant (codes shown, values not: DEBUG-ACCESS.md §5);
  - the files holding the restricted person's rows are refused at all three stages, split's and convert's included,
    where a row is still CSV and names no FHIR patient;
  - the file of the blocked row, whom no restriction names, is shown at split and convert, where a CSV row's own
    block isn't known yet (CSV-PRIVACY.md §3.5); at transform the blocked row, and the file as a whole, are refused,
    and its other row is shown.

Prints item IDs (shortened), counts, codes and outcomes: never a value of a record or a patient's identifier. Needs
the cryptography package; reuses scripts/lockbox-check.py's and labels-check.py's helpers. Run with python3 -I.
"""
import argparse
import datetime
import hashlib
import importlib.util
import json
import pathlib

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec

HERE = pathlib.Path(__file__).resolve().parent


def script(name, file):
    """Another check's script, for its helpers."""
    spec = importlib.util.spec_from_file_location(name, HERE / file)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


lockbox = script("lockbox", "lockbox-check.py")
labels = script("labels", "labels-check.py")
REASON = "Sandbox rehearsal OPS-10: privacy for a CSV feed, CP4"


def main():
    parser = argparse.ArgumentParser()
    for name in ("url", "prefix", "ca", "key", "kid", "split-url", "convert-url"):
        parser.add_argument("--" + name, required=True)
    parser.add_argument("--items", required=True, help="JSON: the check's items by role")
    args = parser.parse_args()
    items = json.loads(args.items)
    api, stages = lockbox.apis(args)
    role, run = lockbox.roles(args)
    report = lockbox.report
    keyadmin = role("kim", "keys.admin")
    dana = role("dana", "data.shape", "debug.request", "phi.debug", "pipeline.view")
    sam = role("sam", "debug.approve", "pipeline.view")
    started = datetime.datetime.now(datetime.timezone.utc)

    print(">> A sealing key, a case over the files, and a tier 1 grant")
    private = ec.generate_private_key(ec.SECP256R1())
    public = private.public_key().public_bytes(serialization.Encoding.PEM,
                                               serialization.PublicFormat.SubjectPublicKeyInfo).decode()
    fingerprint = hashlib.sha256(private.public_key().public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)).hexdigest()
    status, _ = api.json("POST", "/operator-keys", keyadmin, {
        "reason": REASON, "principal": "dana-" + run, "publicKey": public,
        "expiresAt": (started + datetime.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")})
    status1, case = api.json("POST", "/debug-cases", dana, {
        "reason": REASON, "ticket": "OPS-10", "stages": ["split", "convert", "transform"],
        "items": list(items.values())})
    case_id = case.get("id")
    status2, _ = api.json("POST", f"/debug-cases/{case_id}/approve", sam, {"reason": REASON})
    status3, grant = api.json("POST", f"/debug-cases/{case_id}/grants", dana,
                              {"reason": REASON, "tier": 1, "phase": "diagnose", "hours": 1})
    status4, _ = api.json("POST", f"/debug-cases/{case_id}/grants/{grant.get('id')}/approve", sam,
                          {"reason": REASON})
    got = (status, status1, status2, status3, status4)
    report(got == (200,) * 5, f"key, case and grant {got}")

    try:
        print(">> The restricted person's files, at every stage")
        for name in ("before", "after"):
            for stage, stage_api in stages:
                status, payload = lockbox.view(stage_api, dana, items[name], case_id, fingerprint)
                report(lockbox.refused(status, payload),
                       f"the file landed {name} the restriction, {items[name][:8]}, refused at {stage} ({status})")
        print(">> The blocked row's file")
        blocked = items["blocked"]
        for stage, stage_api in stages[:2]:
            _, index = labels.lineage(stage_api, dana, blocked, case_id, fingerprint, private)
            stored = {form["seq"] for form in labels.rows(index)}
            report(stored == {0, 1}, f"shown at {stage}, {len(stored)} rows: the block isn't known yet")
        for what, seq in (("the blocked row", 0), ("the file as a whole", None)):
            status, payload = lockbox.dac.lineage(api, dana, blocked, 1, case_id, fingerprint, seq)
            report(lockbox.refused(status, payload), f"{what} refused at transform ({status})")
        status, _ = lockbox.dac.lineage(api, dana, blocked, 1, case_id, fingerprint, 1)
        report(status == 200, f"its other row shown at transform ({status})")
    finally:
        for step in ("revoke", "attest"):
            api.json("POST", f"/debug-cases/{case_id}/grants/{grant.get('id')}/{step}", sam, {"reason": REASON})

    failures = lockbox.dac.failures + labels.dac.failures
    print(f"FAILED: {failures} failed" if failures else "PASSED: 0 failed")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
