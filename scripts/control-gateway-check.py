#!/usr/bin/env python3
"""Tries a transform stage's control API through the sandbox's gateway (scripts/sandbox.sh gateway-check).

Calls the API at the route's prefix, as an operator behind an ingress would (CONTROL-API-DEPLOYMENT.md §2.2), with
tokens signed by the control harness's test issuer, and checks what the gateway must do: strip the prefix, carry
the token, reach the pod over TLS (the pod refuses anything else), answer a refusal from the pod as the pod gave
it, and hand back a Location under the prefix that can be followed as it is. The stage's workers are held at none
meanwhile, so the drain it asks for finishes at once; it resumes the stage after.

Synthetic: it reads no record. Needs the cryptography package. Run with python3 -I.
"""
import argparse
import base64
import http.client
import json
import ssl
import sys
import time
import uuid

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature

ISSUER = "https://sdh-test-issuer.invalid"
AUDIENCE = "sdh-control"
REASON = "Sandbox gateway check: drain and resume the held transform stage"


def b64(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def token(key, kid, subject, roles):
    """An ES256 token from the test issuer, as control-harness TestIssuer signs them: 5 minutes, MFA in amr."""
    now = int(time.time())
    header = {"alg": "ES256", "typ": "JWT", "kid": kid}
    claims = {"iss": ISSUER, "aud": AUDIENCE, "sub": subject, "groups": roles, "amr": ["pwd", "mfa"],
              "iat": now, "nbf": now, "exp": now + 300, "jti": str(uuid.uuid4())}
    signing = (b64(json.dumps(header).encode()) + "." + b64(json.dumps(claims).encode())).encode()
    r, s = decode_dss_signature(key.sign(signing, ec.ECDSA(hashes.SHA256())))
    return signing.decode() + "." + b64(r.to_bytes(32, "big") + s.to_bytes(32, "big"))


class Gateway:
    """Calls through the gateway, checking its certificate against the sandbox CA."""

    def __init__(self, url, ca):
        host_port = url.split("://", 1)[1]
        self.host, port = host_port.rsplit(":", 1)
        self.port = int(port)
        self.context = ssl.create_default_context(cafile=ca)

    def call(self, method, path, bearer=None, body=None, headers=None):
        connection = http.client.HTTPSConnection(self.host, self.port, context=self.context, timeout=60)
        sent = dict(headers or {})
        if bearer:
            sent["Authorization"] = "Bearer " + bearer
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            sent["Content-Type"] = "application/json"
        connection.request(method, path, body=data, headers=sent)
        response = connection.getresponse()
        payload = response.read()
        answer = (response.status, {k.lower(): v for k, v in response.getheaders()}, payload)
        connection.close()
        return answer


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", required=True)
    parser.add_argument("--pipeline", required=True)
    parser.add_argument("--ca", required=True)
    parser.add_argument("--key", required=True)
    parser.add_argument("--kid", required=True)
    args = parser.parse_args()
    with open(args.key, "rb") as pem:
        key = serialization.load_pem_private_key(pem.read(), password=None)
    gateway = Gateway(args.url, args.ca)
    prefix = f"/pipelines/{args.pipeline}/stages/transform"
    viewer = token(key, args.kid, "gateway-viewer", ["pipeline.view"])
    operator = token(key, args.kid, "gateway-operator", ["pipeline.view", "pipeline.operate"])
    failures = []

    def check(name, ok, detail=""):
        print(f"  {'ok  ' if ok else 'FAIL'} {name}" + (f": {detail}" if detail and not ok else ""))
        if not ok:
            failures.append(name)

    print(f"Through the gateway at {args.url}{prefix}/")
    for path in ("/api/v1/status", "/api/v1/health", "/api/v1/version", "/api/v1/compliance",
                 "/api/v1/control-state", "/api/v1/openapi.yaml"):
        status, _, body = gateway.call("GET", prefix + path, viewer)
        check(f"GET {path} answers 200", status == 200, f"{status} {body[:200]!r}")

    status, headers, body = gateway.call("GET", prefix + "/api/v1/support-bundle", viewer)
    bundle_ok = status == 200 and headers.get("content-type", "").startswith("application/json")
    check("GET /api/v1/support-bundle answers its JSON document whole", bundle_ok and json.loads(body) is not None,
          f"{status} {headers.get('content-type')}")

    status, _, _ = gateway.call("GET", prefix + "/api/v1/status")
    check("no token: the pod's 401 comes back through the gateway", status == 401, str(status))
    status, _, _ = gateway.call("POST", prefix + "/api/v1/pause", viewer, {"reason": REASON},
                                {"Idempotency-Key": str(uuid.uuid4())})
    check("a viewer's pause: the pod's 403 comes back", status == 403, str(status))
    status, _, _ = gateway.call("GET", "/api/v1/status", viewer)
    check("a path outside the route's prefix isn't routed (404)", status == 404, str(status))

    status, headers, body = gateway.call("POST", prefix + "/api/v1/drain", operator, {"reason": REASON},
                                         {"Idempotency-Key": str(uuid.uuid4())})
    check("POST /api/v1/drain answers 202", status == 202, f"{status} {body[:300]!r}")
    location = headers.get("location", "")
    check("its Location is under the route's prefix", location.startswith(prefix + "/api/v1/operations/"),
          location)
    state = None
    if location.startswith(prefix):
        deadline = time.time() + 90
        while time.time() < deadline:
            status, _, body = gateway.call("GET", location, viewer)
            if status != 200:
                break
            state = json.loads(body).get("state")
            if state in ("done", "failed", "cancelled", "expired"):
                break
            time.sleep(3)
        check("the Location, followed as it is, reaches the operation, which finishes", state == "done",
              f"{status} {state}")

    status, _, body = gateway.call("POST", prefix + "/api/v1/resume", operator, {"reason": REASON},
                                   {"Idempotency-Key": str(uuid.uuid4())})
    check("POST /api/v1/resume answers 200, the stage no longer paused",
          status == 200 and json.loads(body).get("paused") is False, f"{status} {body[:300]!r}")

    if failures:
        print(f"{len(failures)} check(s) failed")
        return 1
    print("All checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
