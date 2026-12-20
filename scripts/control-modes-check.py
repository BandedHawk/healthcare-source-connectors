#!/usr/bin/env python3
"""Tries a stage's two kinds of control Deployment side by side (scripts/sandbox.sh control-modes-check).

People and automation use separate control Deployments of one stage: one taking tokens, one taking client
certificates (CONTROL-API-DEPLOYMENT.md §1, §3.2). On the sandbox's harness pipeline, the split stage's own
control API (tokens, from the control harness's test issuer) and a second one in mtls mode, from the same image,
Secret and keys, with a CA of its own for the clients and a revocation list. This checks that each takes only its
own kind of caller, that the mtls one lets in only the listed, unrevoked subjects of its CA with their roles, and
that the two share the stage's state: an operation asked through one is seen through the other, the stage paused
through one is resumed through the other, a sealing key registered through one is listed and revoked through the
other, and the audit names the certificate's subject as its principal. scripts/sandbox.sh gateway-check runs the
same checks on the first pipeline's transform stage through the control gateway: the token one through its HTTPS
route (the URL's path is the route's prefix), the mtls one through its TLS passthrough by the Service's name
(--mtls-name, sent as SNI and checked against the pod's certificate).

  control-modes-check.py pki --dir DIR          makes the clients' CA, its certificates and its revocation list
  control-modes-check.py check --mtls URL --jwt URL --server-ca FILE --clients DIR --other-cert FILE
      --other-key FILE --key FILE --kid KID [--mtls-name NAME]      runs the checks

Synthetic: it reads no record. Needs the cryptography package. Run with python3 -I.
"""
import argparse
import base64
import datetime
import http.client
import json
import os
import socket
import ssl
import sys
import time
import urllib.parse
import uuid

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

ISSUER = "https://sdh-test-issuer.invalid"
AUDIENCE = "sdh-control"
ORG = "SDH Sandbox"
REASON = "Sandbox control modes check"
# The clients, as the mtls Deployment's settings list them (sandbox.sh control_modes_settings); the stranger isn't
# listed, and the revoked one is in the revocation list.
# sdh-fhir-loader stands in for the buyer's FHIR loader, holding accounting.deliver alone (scripts/fhir-loader.py,
# sandbox.sh accounting-check).
CLIENTS = ("harness-automation", "harness-keys", "harness-watcher", "harness-revoked", "harness-stranger",
           "sdh-fhir-loader")


def subject(name):
    return x509.Name([x509.NameAttribute(NameOID.ORGANIZATION_NAME, ORG),
                      x509.NameAttribute(NameOID.COMMON_NAME, name)])


def canonical(name):
    """The principal a certificate of this name is, as the control API writes it (lower-cased RFC 2253)."""
    return f"cn={name},o={ORG}".lower()


def write(path, data, private=False):
    with open(path, "wb") as out:
        out.write(data)
    if private:
        os.chmod(path, 0o600)


def pki(directory):
    """The clients' CA (a CA for this alone), a certificate for each client, and a revocation list."""
    os.makedirs(directory, mode=0o700, exist_ok=True)
    now = datetime.datetime.now(datetime.timezone.utc)
    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_name = subject("sandbox control clients CA")
    ca = (x509.CertificateBuilder().subject_name(ca_name).issuer_name(ca_name).public_key(ca_key.public_key())
          .serial_number(x509.random_serial_number()).not_valid_before(now - datetime.timedelta(minutes=5))
          .not_valid_after(now + datetime.timedelta(days=30))
          .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
          .add_extension(x509.KeyUsage(digital_signature=False, content_commitment=False, key_encipherment=False,
                                       data_encipherment=False, key_agreement=False, key_cert_sign=True,
                                       crl_sign=True, encipher_only=False, decipher_only=False), critical=True)
          .add_extension(x509.SubjectKeyIdentifier.from_public_key(ca_key.public_key()), critical=False)
          .sign(ca_key, hashes.SHA256()))
    write(os.path.join(directory, "ca.crt"), ca.public_bytes(serialization.Encoding.PEM))
    revoked = []
    for name in CLIENTS:
        key = ec.generate_private_key(ec.SECP256R1())
        cert = (x509.CertificateBuilder().subject_name(subject(name)).issuer_name(ca_name)
                .public_key(key.public_key()).serial_number(x509.random_serial_number())
                .not_valid_before(now - datetime.timedelta(minutes=5))
                .not_valid_after(now + datetime.timedelta(days=7))
                .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
                .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.CLIENT_AUTH]), critical=False)
                .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()),
                               critical=False)
                .sign(ca_key, hashes.SHA256()))
        write(os.path.join(directory, name + ".crt"), cert.public_bytes(serialization.Encoding.PEM))
        write(os.path.join(directory, name + ".key"), key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()), True)
        if name == "harness-revoked":
            revoked.append(x509.RevokedCertificateBuilder().serial_number(cert.serial_number)
                           .revocation_date(now - datetime.timedelta(minutes=1)).build())
    crl = x509.CertificateRevocationListBuilder().issuer_name(ca_name).last_update(
        now - datetime.timedelta(minutes=5)).next_update(now + datetime.timedelta(days=7))
    for each in revoked:
        crl = crl.add_revoked_certificate(each)
    crl = crl.add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()), critical=False)
    write(os.path.join(directory, "ca.crl"), crl.sign(ca_key, hashes.SHA256()).public_bytes(
        serialization.Encoding.PEM))
    print(f"Made the clients' CA, {len(CLIENTS)} client certificates and a revocation list in {directory}")


def b64(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def token(key, kid, sub, roles):
    """An ES256 token from the test issuer, as control-harness TestIssuer signs them: 5 minutes, MFA in amr."""
    now = int(time.time())
    header = {"alg": "ES256", "typ": "JWT", "kid": kid}
    claims = {"iss": ISSUER, "aud": AUDIENCE, "sub": sub, "groups": roles, "amr": ["pwd", "mfa"],
              "iat": now, "nbf": now, "exp": now + 300, "jti": str(uuid.uuid4())}
    signing = (b64(json.dumps(header).encode()) + "." + b64(json.dumps(claims).encode())).encode()
    r, s = decode_dss_signature(key.sign(signing, ec.ECDSA(hashes.SHA256())))
    return signing.decode() + "." + b64(r.to_bytes(32, "big") + s.to_bytes(32, "big"))


class Api:
    """Calls a control API, checking its certificate against the sandbox CA: at a URL, whose path is the
    prefix a gateway routes on, and by a name of its own when given (sent as SNI and checked against the
    certificate), as a gateway passing TLS through routes on it."""

    def __init__(self, url, server_ca, name=None):
        parsed = urllib.parse.urlsplit(url)
        self.host, self.port = parsed.hostname, parsed.port or 443
        self.prefix = parsed.path.rstrip("/")
        self.name = name or self.host
        self.server_ca = server_ca

    def call(self, method, path, bearer=None, cert=None, body=None, idempotent=False):
        """The answer as (status, body), or (None, reason) if the TLS handshake or connection was refused."""
        context = ssl.create_default_context(cafile=self.server_ca)
        if cert:
            context.load_cert_chain(cert[0], cert[1])
        headers = {}
        if bearer:
            headers["Authorization"] = "Bearer " + bearer
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        if idempotent:
            headers["Idempotency-Key"] = str(uuid.uuid4())
        connection = http.client.HTTPConnection(self.name, self.port, timeout=60)
        try:
            raw = socket.create_connection((self.host, self.port), timeout=60)
            connection.sock = context.wrap_socket(raw, server_hostname=self.name)
            connection.request(method, self.prefix + "/api/v1" + path, body=data, headers=headers)
            response = connection.getresponse()
            return response.status, response.read()
        except (ssl.SSLError, ConnectionError, socket.timeout, http.client.HTTPException, OSError) as refused:
            return None, type(refused).__name__
        finally:
            connection.close()


def audit_events(body):
    """The events of an audit export: a JSON array, an object holding one, or JSON lines."""
    try:
        parsed = json.loads(body)
        if isinstance(parsed, dict):
            parsed = next((v for v in parsed.values() if isinstance(v, list)), [])
        return [e for e in parsed if isinstance(e, dict)]
    except ValueError:
        return [json.loads(line) for line in body.decode().splitlines() if line.strip().startswith("{")]


def by(events, name, operator, auth):
    """Whether an audit event of that name was asked by that operator, authenticated that way."""
    return any(e.get("event") == "sdh.audit." + name
               and str((e.get("attributes") or {}).get("sdh.operator", "")).lower() == operator.lower()
               and (e.get("attributes") or {}).get("sdh.auth") == auth for e in events)


def field(body, name):
    try:
        return json.loads(body).get(name)
    except (ValueError, AttributeError):
        return None


def check(args):
    mtls = Api(args.mtls, args.server_ca, args.mtls_name)
    jwt = Api(args.jwt, args.server_ca)
    with open(args.key, "rb") as pem:
        issuer_key = serialization.load_pem_private_key(pem.read(), password=None)

    def client(name):
        return (os.path.join(args.clients, name + ".crt"), os.path.join(args.clients, name + ".key"))

    automation, keys, watcher = client("harness-automation"), client("harness-keys"), client("harness-watcher")
    viewer = token(issuer_key, args.kid, "vic-viewer", ["pipeline.view"])
    operator = token(issuer_key, args.kid, "olga-operator", ["pipeline.view", "pipeline.operate"])
    keys_admin = token(issuer_key, args.kid, "kai-keys", ["pipeline.view", "keys.admin"])
    auditor = token(issuer_key, args.kid, "ada-auditor", ["audit.read"])
    started = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(seconds=5)
    failures = []

    def ok(name, passed, detail=""):
        print(f"  {'ok  ' if passed else 'FAIL'} {name}" + (f": {detail}" if detail and not passed else ""))
        if not passed:
            failures.append(name)

    def refused(answer):
        # Turned away in the handshake, or by the API: not a connection that never opened, which proves nothing.
        return answer[0] in (401, 403) or (answer[0] is None and answer[1] != "ConnectionRefusedError")

    print(f"The stage's mtls control Deployment ({args.mtls}) and its token one ({args.jwt})")
    # First, that it answers at all, so that the refusals after are its own.
    status, body = mtls.call("GET", "/status", cert=watcher)
    ok("mtls: a listed subject is let in (GET /status 200)", status == 200, f"{status} {body[:200]!r}")
    ok("mtls: no client certificate is refused", refused(mtls.call("GET", "/status")))
    ok("mtls: a token without a client certificate is refused", refused(mtls.call("GET", "/status", viewer)))
    ok("mtls: a certificate from another CA (the producer's) is refused",
       refused(mtls.call("GET", "/status", cert=(args.other_cert, args.other_key))))
    ok("mtls: a listed subject's revoked certificate is refused",
       refused(mtls.call("GET", "/status", cert=client("harness-revoked"))))
    ok("mtls: a subject of the clients' CA that isn't listed is refused",
       refused(mtls.call("GET", "/status", cert=client("harness-stranger"))))
    status, _ = mtls.call("POST", "/pause", cert=watcher, body={"reason": REASON}, idempotent=True)
    ok("mtls: its roles apply (a viewer's pause is 403)", status == 403, str(status))
    status, body = mtls.call("GET", "/compliance", cert=watcher)
    # control-revocation is a finding only where client certificates are let in unchecked: here a CRL is set.
    ok("mtls: the compliance checks answer, with no control-revocation finding",
       status == 200 and b"control-revocation" not in body, f"{status}")

    ok("tokens: a client certificate without a token is refused (401)",
       jwt.call("GET", "/status", cert=automation)[0] == 401)
    status, _ = jwt.call("GET", "/status", viewer)
    ok("tokens: a token is let in (GET /status 200)", status == 200, str(status))

    status, body = mtls.call("POST", "/drain", cert=automation, body={"reason": REASON}, idempotent=True)
    ok("mtls: automation drains the stage (202)", status == 202, f"{status} {body[:300]!r}")
    operation = field(body, "id") if status == 202 else None
    state = None
    if operation:
        deadline = time.time() + 120
        while time.time() < deadline:
            status, body = jwt.call("GET", f"/operations/{operation}", viewer)
            state = field(body, "state") if status == 200 else None
            if state in ("done", "failed", "cancelled", "expired"):
                break
            time.sleep(3)
        ok("tokens: the drain asked through mtls is seen, and finishes", state == "done", f"{status} {state}")
    status, body = jwt.call("POST", "/resume", operator, body={"reason": REASON}, idempotent=True)
    ok("tokens: the stage drained through mtls is resumed", status == 200 and field(body, "paused") is False,
       f"{status} {body[:200]!r}")
    status, body = mtls.call("GET", "/control-state", cert=watcher)
    ok("mtls: the resume through tokens is seen (control state 200, not paused)",
       status == 200 and b'"paused":true' not in body.replace(b" ", b""), f"{status}")

    sealing = ec.generate_private_key(ec.SECP256R1()).public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo).decode()
    principal = canonical("harness-automation")
    expires = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=2)).replace(
        microsecond=0).isoformat().replace("+00:00", "Z")
    status, body = jwt.call("POST", "/operator-keys", keys_admin, body={
        "reason": REASON, "principal": principal, "publicKey": sealing, "expiresAt": expires}, idempotent=True)
    fingerprint = field(body, "fingerprint") if status in (200, 201) else None
    ok("tokens: a sealing key is registered for the certificate's subject", fingerprint is not None,
       f"{status} {body[:300]!r}")
    if fingerprint:
        status, body = mtls.call("GET", "/operator-keys?principal=" + urllib.parse.quote(principal), cert=keys)
        ok("mtls: it is listed through the other Deployment", status == 200 and fingerprint.encode() in body,
           f"{status}")
        # Revoking needs keys.admin, which the key's own subject hasn't.
        status, _ = mtls.call("DELETE", f"/operator-keys/{fingerprint}", cert=automation,
                              body={"reason": REASON}, idempotent=True)
        ok("mtls: the key's subject, without keys.admin, can't revoke it (403)", status == 403, str(status))
        status, body = mtls.call("DELETE", f"/operator-keys/{fingerprint}", cert=keys,
                                 body={"reason": REASON}, idempotent=True)
        ok("mtls: a keys admin's certificate revokes it", status == 200, f"{status} {body[:200]!r}")
        status, body = jwt.call("GET", "/operator-keys?principal=" + urllib.parse.quote(principal), keys_admin)
        listed = [k for k in (json.loads(body).get("keys", []) if status == 200 else [])
                  if k.get("fingerprint") == fingerprint]
        ok("tokens: the revocation is seen", bool(listed) and any(
            k.get("revoked") or k.get("revokedAt") for k in listed), f"{status} {listed!r}")

    status, body = jwt.call("GET", "/audit/events?from=" + urllib.parse.quote(started.replace(
        microsecond=0).isoformat().replace("+00:00", "Z")), auditor)
    events = audit_events(body) if status == 200 else []
    seen = sorted({(e.get("event"), (e.get("attributes") or {}).get("sdh.auth")) for e in events
                   if str(e.get("event")).startswith("sdh.audit.control.")})
    ok("the audit names the certificate's subject as the drain's principal",
       by(events, "control.drain", principal, "mtls"),
       f"{status}, {len(events)} events; control events and their auth: {seen}")
    ok("the audit names the token's subject as the resume's", by(events, "control.resume", "olga-operator", "jwt"),
       f"{status}, {len(events)} events; control events and their auth: {seen}")

    if failures:
        print(f"{len(failures)} check(s) failed")
        return 1
    print("All checks passed")
    return 0


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    made = commands.add_parser("pki")
    made.add_argument("--dir", required=True)
    run = commands.add_parser("check")
    for name in ("--mtls", "--jwt", "--server-ca", "--clients", "--other-cert", "--other-key", "--key", "--kid"):
        run.add_argument(name, required=True)
    run.add_argument("--mtls-name", help="the mtls one's name, when reached through a gateway passing TLS through")
    args = parser.parse_args()
    if args.command == "pki":
        pki(args.dir)
        return 0
    return check(args)


if __name__ == "__main__":
    sys.exit(main())
