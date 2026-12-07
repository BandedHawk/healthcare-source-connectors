"""Tests the live CloudFront Function of the provenance site against the site's own host rule.

For every path in a build's routes.json, and for four kinds of request (FHIR JSON, a browser, any type, and a
browser asking for JSON by _format), asks CloudFront's TestFunction which file the function serves, and compares it
with the file routes.json names for the variant provenance-site.py's choose() picks. Also: a path outside the base
is refused (404), the base itself is its index, and a response says Vary: Accept.

  python3 -I provenance-site-function-test.py SITE_PY BUILD_DIR FUNCTION_NAME /BASE_PATH

Run by provenance-site.sh test-function. Exits 1 on any difference.
"""
import importlib.util
import json
import pathlib
import subprocess
import sys
import tempfile


def load(site_py):
    """provenance-site.py as a module, leaving no bytecode beside it in the repository."""
    sys.dont_write_bytecode = True
    spec = importlib.util.spec_from_file_location("provenance_site", site_py)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def run(function, etag, event):
    """The function's output for one event, through TestFunction on its LIVE stage."""
    with tempfile.NamedTemporaryFile("w", suffix=".json") as file:
        json.dump(event, file)
        file.flush()
        out = subprocess.run(["aws", "cloudfront", "test-function", "--name", function, "--if-match", etag,
                              "--stage", "LIVE", "--event-object", f"fileb://{file.name}", "--output", "json"],
                             capture_output=True, text=True)
    if out.returncode != 0:
        raise SystemExit(f"TestFunction failed: {out.stderr.strip()}")
    result = json.loads(out.stdout)["TestResult"]
    if result.get("FunctionErrorMessage"):
        raise SystemExit(f"the function failed: {result['FunctionErrorMessage']}")
    return json.loads(result["FunctionOutput"])


def request(uri, accept, query):
    """A viewer-request event."""
    headers = {"accept": {"value": accept}} if accept else {}
    querystring = {}
    for part in filter(None, query.split("&")):
        name, _, value = part.partition("=")
        querystring[name] = {"value": value}
    return {"version": "1.0", "context": {"eventType": "viewer-request"}, "viewer": {"ip": "192.0.2.1"},
            "request": {"method": "GET", "uri": uri, "querystring": querystring, "headers": headers,
                        "cookies": {}}}


def main(site_py, build, function, base):
    site = load(site_py)
    etag = subprocess.run(["aws", "cloudfront", "describe-function", "--name", function, "--stage", "LIVE",
                           "--query", "ETag", "--output", "text"], capture_output=True, text=True, check=True)
    etag = etag.stdout.strip()
    routes = json.loads((pathlib.Path(build) / "routes.json").read_bytes())
    kinds = [(site.FHIR_JSON, ""), ("text/html,application/xhtml+xml,*/*;q=0.8", ""), ("*/*", ""),
             ("text/html", "_format=application/fhir+json")]
    failures, cases = [], 0
    for path, variants in sorted(routes.items()):
        for accept, query in kinds:
            want = base + "/" + variants[site.choose(variants, accept, query)]
            got = run(function, etag, request(base + path, accept, query)).get("request", {}).get("uri")
            cases += 1
            if got != want:
                failures.append(f"{path} ({accept}; {query or 'no query'}): served {got}, routes.json names {want}")
    got = run(function, etag, request(base, "text/html", "")).get("request", {}).get("uri")
    cases += 1
    if got != base + "/index.html":
        failures.append(f"{base} (the base itself): served {got}, not its index")
    outside = run(function, etag, request("/index.html", "text/html", "")).get("response", {}).get("statusCode")
    cases += 1
    if outside != 404:
        failures.append(f"/index.html (outside the base): {outside}, not 404")
    response = {"version": "1.0", "context": {"eventType": "viewer-response"}, "viewer": {"ip": "192.0.2.1"},
                "request": {"method": "GET", "uri": base + "/index.html", "querystring": {}, "headers": {},
                            "cookies": {}},
                "response": {"statusCode": 200, "statusDescription": "OK", "headers": {}, "cookies": {}}}
    vary = run(function, etag, response).get("response", {}).get("headers", {}).get("vary", {}).get("value")
    cases += 1
    if vary != "Accept":
        failures.append(f"a response's Vary: {vary}, not Accept")
    for failure in failures:
        print(f"   FAILED {failure}")
    print(f">> {cases} cases, {len(failures)} failed")
    return 1 if failures else 0


if __name__ == "__main__":
    if len(sys.argv) != 5:
        raise SystemExit(__doc__)
    sys.exit(main(*sys.argv[1:]))
