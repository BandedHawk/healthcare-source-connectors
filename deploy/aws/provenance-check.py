"""The provenance site's scheduled check (PROVENANCE-MAINTENANCE.md §3, "on a schedule"), as an AWS Lambda.

A stand-in until the vendor's CI runs the check (PROVENANCE-RUNBOOKS.md, Gaps 5): EventBridge runs it hourly
(terraform/provenance-site/check.tf). It fetches every path and variant of the build last deployed and compares
each response with that build's digests, with provenance-site.py's own check (check_digests), and fails if any
differs or doesn't answer. A failure is the function's error, which a CloudWatch alarm sends to the site's alert
topic; R3 is the response.

Its package (provenance-site.sh deploy makes it, with each deploy): this file as handler.py, provenance-site.py
as provenance_site.py, and digests.json, the deployed build's {"paths": {path: {content type: SHA-256}}}.
CHECK_AT, the function's setting, is the address checked: the CloudFront address until the corporate site routes
/fhir/*, then the canonical base, which is what readers fetch.

Logs paths and digests only; the site holds nothing private. Also runs locally:

  python3 -I deploy/aws/provenance-check.py DIGESTS.json AT
"""
import importlib.util
import json
import os
import pathlib
import sys

HERE = pathlib.Path(__file__).resolve().parent


def load_site_module():
    """provenance-site.py: beside this file in the package, or in scripts/ when run from the repository."""
    sys.dont_write_bytecode = True
    for path in (HERE / "provenance_site.py", HERE.parent.parent / "scripts" / "provenance-site.py"):
        if path.is_file():
            spec = importlib.util.spec_from_file_location("provenance_site", path)
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            return module
    raise RuntimeError("provenance-site.py isn't packaged with the check")


class CheckFailed(Exception):
    """The site doesn't serve what was deployed; the message counts the problems, the log lists them."""


def run(digests, at):
    """Checks the site at `at` (the base, or another address serving it) against digests ({"paths": {...}});
    returns the summary line, or raises CheckFailed after printing each problem."""
    site = load_site_module()
    paths = digests.get("paths") or {}
    if not paths:
        raise CheckFailed("no digests: deploy a build (provenance-site.sh deploy DIR)")
    if not at:
        raise CheckFailed("no address to check (CHECK_AT)")
    problems = site.check_digests(paths, at, at)
    responses = sum(len(v) for v in paths.values())
    for problem in problems:
        print(f"FAILED {problem}")
    if problems:
        raise CheckFailed(f"{len(problems)} problems in {responses} responses at {at}: an incident"
                          " (PROVENANCE-MAINTENANCE.md §2 item 3; PROVENANCE-RUNBOOKS.md R3)")
    return f"{responses} responses checked at {at}: all as deployed"


def handler(event, context):
    """The Lambda entry point."""
    digests = json.loads((HERE / "digests.json").read_bytes())
    summary = run(digests, os.environ.get("CHECK_AT", ""))
    print(summary)
    return {"result": summary}


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print(__doc__.strip().splitlines()[-1].strip(), file=sys.stderr)
        sys.exit(2)
    try:
        print(run(json.loads(pathlib.Path(sys.argv[1]).read_bytes()), sys.argv[2]))
    except CheckFailed as failure:
        print(f"check failed: {failure}", file=sys.stderr)
        sys.exit(1)
