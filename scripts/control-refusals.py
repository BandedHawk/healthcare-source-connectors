#!/usr/bin/env python3
"""Calls a control API as it must refuse: 11 times with no credential, and 6 as someone without the permission
(OBSERVABILITY.md §6.4: SdhSignInsRefused, SdhCallsDenied).

  control-refusals.py URL CA_CERTIFICATE ISSUER_KEY KEY_ID

The test issuer's key signs the second's token, with a role no permission is given to. Run with python3 -I.
"""
import http.client
import importlib.util
import pathlib
import ssl
import sys
import urllib.parse


def main():
    """Makes the calls; exits 1 unless each is refused as it should be."""
    url, ca, key, kid = sys.argv[1:5]
    source = pathlib.Path(__file__).resolve().parent / "lockbox-check.py"
    spec = importlib.util.spec_from_file_location("lockbox_check", source)
    lockbox = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(lockbox)
    with open(key, "rb") as pem:
        issuer = lockbox.serialization.load_pem_private_key(pem.read(), password=None)
    bearer = lockbox.token(issuer, kid, "observability-check", ["no-such-role"])
    context = ssl.create_default_context(cafile=ca)
    host = urllib.parse.urlsplit(url).netloc
    answers = []
    for headers in [{}] * 11 + [{"Authorization": "Bearer " + bearer}] * 6:
        connection = http.client.HTTPSConnection(host, context=context, timeout=30)
        connection.request("GET", "/api/v1/failures", headers=headers)
        answers.append(connection.getresponse().status)
        connection.close()
    good = answers == [401] * 11 + [403] * 6
    print(f"  {'ok  ' if good else 'FAIL'} 11 calls with no credential and 6 without permission: {answers}")
    sys.exit(0 if good else 1)


if __name__ == "__main__":
    main()
