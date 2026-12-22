"""The control-API half of the sandbox's labels check (DS4P-TAGGING.md §8, DS6; scripts/sandbox.sh labels-check),
run once the pipeline's items have reached gold, with the gateway up and the split and convert stages' control
APIs running. Through the control APIs only, as an operator would:

  - opens a debug case over the check's items at split, convert and transform, approved by a second person, and a
    tier 1 grant (codes shown, values not: DEBUG-ACCESS.md §5);
  - reads each item's lineage at each stage and checks the labels on its rows (confidentiality, policy and the
    landing-prefix facility's digest) and, at transform, the security labels on the gold bundles:
      ccda: the document whose custodian is the Part 2 facility has 42CFRPart2 and NORDSCLCDS on every resource and
            R at least on each and on the Bundle (DS3); the other document has neither;
      csv:  each row from the Part 2 folder has them, and R even where its own column said N (DS5); a row from the
            other folder keeps its own R; a row with no labels has none; the prefix's digest on every row from the
            Part 2 folder at split, convert and transform, and on none from the other (DS4);
  - csv only: asks convert for the tier 0 shape of each file's failed row: refused for the Part 2 folder's, by its
    row's labels (DS4: CommittedRecords.Row.restricted), given for the other's. (Split has no tier 0 view: shape and
    coverage are convert's and transform's, DEBUG-ACCESS.md §5.)

Prints item IDs, counts, codes and outcomes only: no value of a record. Synthetic data only. Needs the cryptography
package; reuses scripts/debug-access-check.py's helpers. Run with python3 -I.
"""
import argparse
import datetime
import hashlib
import importlib.util
import json
import pathlib
import uuid

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec

HERE = pathlib.Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location("dac", HERE / "debug-access-check.py")
dac = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(dac)

REASON = "Sandbox rehearsal OPS-7: DS4P security labels, DS6"
CONFIDENTIALITY = "http://terminology.hl7.org/CodeSystem/v3-Confidentiality"
ORDER = ["U", "L", "M", "N", "R", "V"]
PART2 = {"42CFRPart2", "NORDSCLCDS"}

report = dac.report


def codes(resource):
    """A resource's security codes, as (system, code) pairs."""
    return {(label.get("system"), label.get("code"))
            for label in (resource.get("meta") or {}).get("security") or []}


def confidentiality(resource):
    """A resource's confidentiality code, or None."""
    found = [code for system, code in codes(resource) if system == CONFIDENTIALITY]
    return found[0] if len(found) == 1 else (None if not found else "several")


def at_least_r(code):
    return code in ORDER and ORDER.index(code) >= ORDER.index("R")


def bundles(parts):
    """The FHIR Bundles among a lineage's tier 1 parts, each with its part's entry."""
    found = []
    for part in parts:
        entry = json.loads(part)
        content = entry.get("content")
        if not isinstance(content, str):
            continue
        try:
            value = json.loads(content)
        except ValueError:
            continue
        if isinstance(value, dict) and value.get("resourceType") == "Bundle":
            found.append((entry, value))
    return found


URI = "urn:ietf:rfc:3986"


def resources(bundle):
    """The bundle's resources about the patient: all but the transform stage's own Provenance and its agents (the
    operator's Organization, the transformer's Device), which describe the transformation and carry only the
    record's confidentiality (DS4P-TAGGING.md §5.3, TRANSFORM-PROVENANCE.md). At tier 1 references are masked, so
    the stage's are told by what is shown: the Provenance by its agent of type assembler, its agents as resources
    with no labels identified only under urn:ietf:rfc:3986 (OutputProvenance)."""
    every = [entry.get("resource") or {} for entry in bundle.get("entry") or []]
    own = {id(r) for r in stage_provenance(bundle)}
    if own:
        own |= {id(r) for r in every if r.get("resourceType") in ("Organization", "Device") and not codes(r)
                and r.get("identifier") and all(i.get("system") == URI for i in r["identifier"])}
    return [r for r in every if id(r) not in own]


def stage_provenance(bundle):
    """The transform stage's Provenance resources: those with an agent of type assembler."""
    return [r for r in (entry.get("resource") or {} for entry in bundle.get("entry") or [])
            if r.get("resourceType") == "Provenance"
            and any(coding.get("code") == "assembler"
                    for agent in r.get("agent") or []
                    for coding in (agent.get("type") or {}).get("coding") or [])]


def lineage(stage_api, bearer, item, case_id, fingerprint, private):
    """An item's tier 1 lineage at a stage: its parts (the last, the index, left out) and its index."""
    status, payload = dac.lineage(stage_api, bearer, item, 1, case_id, fingerprint)
    if status != 200:
        report(False, f"lineage of {item[:8]} ({status}): {json.dumps(payload)[:300]}")
        return [], {}
    parts = dac.sealed_parts(private, payload)
    return parts[:-1], json.loads(parts[-1])


def rows(index):
    """The index's forms that are stored rows (they have a record's seq)."""
    return [form for form in index.get("forms", []) if form.get("seq") is not None]


def ccda_checks(stages, items, bearer, case_id, fingerprint, private):
    transform = dict(stages)["transform"]
    split = dict(stages)["split"]
    for name, item in (("Part 2 custodian's document", items["ds4p"]), ("other document", items["plain"])):
        parts, index = lineage(transform, bearer, item, case_id, fingerprint, private)
        gold = bundles(parts)
        report(len(gold) == 1, f"{name} {item[:8]}: {len(gold)} gold bundle at transform")
        if not gold:
            continue
        bundle = gold[0][1]
        every = resources(bundle)
        if name.startswith("Part 2"):
            labelled = [r for r in every if PART2 <= {code for _, code in codes(r)}
                        and at_least_r(confidentiality(r))]
            report(every and len(labelled) == len(every),
                   f"  42CFRPart2, NORDSCLCDS and R at least on {len(labelled)} of {len(every)} resources (DS3)")
            missing = [r for r in every if not any(r is each for each in labelled)]
            if missing:
                print("     without them: " + ", ".join(r.get("resourceType", "?") for r in missing))
            report(at_least_r(confidentiality(bundle)),
                   f"  the Bundle's confidentiality {confidentiality(bundle)}, the resources' high-water")
            own = stage_provenance(bundle)
            report(own and all(at_least_r(confidentiality(r)) for r in own),
                   f"  the stage's Provenance carries the record's confidentiality"
                   f" ({[confidentiality(r) for r in own]}) and no other code, as designed")
            stored = [form for form in rows(index) if "42CFRPart2" in (form.get("policy") or "")]
            report(bool(stored), f"  the gold row's policy column names 42CFRPart2 ({len(stored)} rows)")
        else:
            marked = [r for r in every if {code for _, code in codes(r)} & PART2]
            report(every and not marked, f"  none of its {len(every)} resources has a Part 2 code (unchanged)")
        _, index = lineage(split, bearer, item, case_id, fingerprint, private)
        digests = [form.get("facility") for form in rows(index) if form.get("facility")]
        report(not digests, f"  no landing-prefix facility on its rows at split: a push is never matched")


def csv_checks(stages, items, bearer, case_id, fingerprint, private):
    by_name = dict(stages)
    expected_digest = None
    for name, item in (("Part 2 folder's file", items["part2"]), ("other folder's file", items["general"])):
        part2 = name.startswith("Part 2")
        for stage in ("split", "convert", "transform"):
            _, index = lineage(by_name[stage], bearer, item, case_id, fingerprint, private)
            stored = rows(index)
            digests = {form.get("facility") for form in stored}
            if part2:
                one = len(digests) == 1 and None not in digests
                if one and expected_digest is None:
                    expected_digest = next(iter(digests))
                report(stored and one and digests == {expected_digest}
                       and str(expected_digest).startswith("prefix-"),
                       f"{name} {item[:8]} at {stage}: {len(stored)} rows, each with the prefix's digest (DS4)")
                restricted = [form for form in stored if form.get("confidentiality") in ("R", "V")
                              or form.get("policy")]
                report(len(restricted) == len(stored),
                       f"  {len(restricted)} of {len(stored)} rows labelled restricted in their columns")
            else:
                report(stored and digests == {None},
                       f"{name} {item[:8]} at {stage}: {len(stored)} rows, none with a facility")
        parts, _ = lineage(by_name["transform"], bearer, item, case_id, fingerprint, private)
        gold = [bundle for _, bundle in bundles(parts)]
        every = [r for bundle in gold for r in resources(bundle)]
        if part2:
            raised = [r for r in every if PART2 <= {code for _, code in codes(r)}
                      and at_least_r(confidentiality(r))]
            report(len(gold) == 2 and every and len(raised) == len(every),
                   f"  {len(gold)} gold bundles: 42CFRPart2, NORDSCLCDS and R at least on {len(raised)} of"
                   f" {len(every)} resources, the row whose column said N included (DS5)")
        else:
            kinds = sorted(sorted({confidentiality(r) or "-" for r in resources(bundle)}) for bundle in gold)
            marked = [r for r in every if {code for _, code in codes(r)} & PART2]
            report(len(gold) == 2 and kinds == [["-"], ["R"]] and not marked,
                   f"  {len(gold)} gold bundles: one row's own R kept, the other unlabelled ({kinds}), no Part 2"
                   f" code (DS5)")


def shape_checks(stages, items, bearer, fingerprint):
    """A failed row's tier 0 shape at convert: refused for the Part 2 folder's, given for the other's."""
    by_name = dict(stages)
    for stage, part2, other in (("convert", items["part2"], items["general"]),):
        api = by_name[stage]
        status, listed = api.json("GET", "/failures?all=true", bearer)
        found = dac.find_failures(listed, [])
        for name, item, refused in (("Part 2 folder", part2, True), ("other folder", other, False)):
            mine = [(i, s) for i, s in found if i == item]
            if not mine:
                report(False, f"{stage}: no failure of the {name}'s item {item[:8]} listed ({status})")
                continue
            seq = mine[0][1]
            status, payload = api.call("POST", f"/failures/{item}/{seq}/shape", bearer,
                                       {"reason": REASON, "sealTo": fingerprint}, key=False)
            if refused:
                report(status != 200,
                       f"{stage}: the shape of the {name}'s failure {item[:8]}/{seq} refused ({status})")
            else:
                report(status == 200, f"{stage}: the shape of the {name}'s failure {item[:8]}/{seq} given"
                                      f" ({status})")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", required=True)
    parser.add_argument("--prefix", required=True, help="the gateway's route prefix for the transform stage")
    parser.add_argument("--ca", required=True)
    parser.add_argument("--key", required=True)
    parser.add_argument("--kid", required=True)
    parser.add_argument("--split-url", required=True)
    parser.add_argument("--convert-url", required=True)
    parser.add_argument("--kind", required=True, choices=["ccda", "csv"])
    parser.add_argument("--items", required=True, help="JSON: the check's items by role")
    args = parser.parse_args()
    items = json.loads(args.items)
    with open(args.key, "rb") as pem:
        issuer = serialization.load_pem_private_key(pem.read(), password=None)
    api = dac.Api(args.url, args.prefix, args.ca)
    stages = [("split", dac.Api(args.split_url, "", args.ca)), ("convert", dac.Api(args.convert_url, "", args.ca)),
              ("transform", api)]
    run = uuid.uuid4().hex[:8]

    def role(name, *roles):
        return lambda: dac.token(issuer, args.kid, name + "-" + run, list(roles))

    keyadmin = role("kim", "keys.admin")
    dana = role("dana", "data.shape", "debug.request", "phi.debug", "pipeline.view")
    sam = role("sam", "debug.approve", "pipeline.view")
    started = datetime.datetime.now(datetime.timezone.utc)

    print(">> A sealing key for the debugger, registered by a key admin")
    private = ec.generate_private_key(ec.SECP256R1())
    public = private.public_key().public_bytes(serialization.Encoding.PEM,
                                               serialization.PublicFormat.SubjectPublicKeyInfo).decode()
    der = private.public_key().public_bytes(serialization.Encoding.DER,
                                            serialization.PublicFormat.SubjectPublicKeyInfo)
    fingerprint = hashlib.sha256(der).hexdigest()
    status, answer = api.json("POST", "/operator-keys", keyadmin, {
        "reason": REASON, "principal": "dana-" + run, "publicKey": public,
        "expiresAt": (started + datetime.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")})
    report(status == 200 and answer.get("fingerprint") == fingerprint, f"key registered ({status})")
    if status != 200:
        print("     answer: " + json.dumps(answer)[:300])

    if args.kind == "csv":
        print(">> Tier 0 shapes of the failures, by folder (DS4)")
        shape_checks(stages, items, dana, fingerprint)

    print(">> A case over the items at split, convert and transform, and a tier 1 grant")
    covered = [items[name] for name in (("ds4p", "plain") if args.kind == "ccda" else ("part2", "general"))]
    status, case = api.json("POST", "/debug-cases", dana, {
        "reason": REASON, "ticket": "OPS-7", "stages": ["split", "convert", "transform"], "items": covered})
    case_id = case.get("id")
    status2, _ = api.json("POST", f"/debug-cases/{case_id}/approve", sam, {"reason": REASON})
    report(status == 200 and status2 == 200, f"case opened and approved ({status}, {status2})")
    status, grant = api.json("POST", f"/debug-cases/{case_id}/grants", dana,
                             {"reason": REASON, "tier": 1, "phase": "diagnose", "hours": 1})
    status2, _ = api.json("POST", f"/debug-cases/{case_id}/grants/{grant.get('id')}/approve", sam,
                          {"reason": REASON})
    report(status == 200 and status2 == 200, f"a tier 1 grant ({status}, {status2})")

    try:
        print(">> The labels on the rows and on gold")
        if args.kind == "ccda":
            ccda_checks(stages, items, dana, case_id, fingerprint, private)
        else:
            csv_checks(stages, items, dana, case_id, fingerprint, private)
    finally:
        api.json("POST", f"/debug-cases/{case_id}/grants/{grant.get('id')}/revoke", sam, {"reason": REASON})
        api.json("POST", f"/debug-cases/{case_id}/grants/{grant.get('id')}/attest", sam, {"reason": REASON})

    print(("FAILED: %d failed" % dac.failures) if dac.failures else "PASSED: 0 failed")
    return 1 if dac.failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
