#!/usr/bin/env python3
"""Tests scripts/provenance-site.py with the transformer's own FHIR package (TRANSFORM-PROVENANCE.md §7.1).

Each test records the package, as if released, in a throwaway transformer folder and site source, so nothing in
either repository changes. Needs openssl, and the transformer beside this repository (SDH_TRANSFORMER).

  python3 -I scripts/provenance_site_test.py
"""
import base64
import importlib.util
import io
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tarfile
import tempfile
import threading
import unittest
import xml.etree.ElementTree as ET

HERE = pathlib.Path(__file__).resolve().parent
sys.dont_write_bytecode = True  # loading provenance-site.py writes no __pycache__ into scripts/
spec = importlib.util.spec_from_file_location("provenance_site", HERE / "provenance-site.py")
ps = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ps)
PACKAGE = ps.transformer_dir() / "fhir-package" / "package"
BASE = "https://www.smiledigitalhealth.com/fhir/sdh"


def pack(folder, version=None):
    """A package .tgz of a folder, as the transform stage's build packs it; package.json's version replaced."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        for path in sorted(pathlib.Path(folder).iterdir()):
            data = path.read_bytes()
            info = tarfile.TarInfo("package/" + path.name)
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
    return buffer.getvalue()


class ProvenanceSiteTest(unittest.TestCase):

    def setUp(self):
        self.work = pathlib.Path(tempfile.mkdtemp())
        self.transformer = self.work / "transformer"
        self.source = self.work / "site"
        self.release("0.1.0", PACKAGE)
        os.environ["SDH_TRANSFORMER"] = str(self.transformer)

    def tearDown(self):
        shutil.rmtree(self.work)

    def release(self, version, folder, edit=None):
        """Records a package version in the transformer, as before signing, and returns its signed-looking .tgz."""
        target = self.transformer / "fhir-package" / "released" / version / "package"
        shutil.copytree(folder, target)
        manifest = json.loads((target / "package.json").read_text())
        manifest["version"] = version
        (target / "package.json").write_text(json.dumps(manifest, indent=2) + "\n")
        if edit:
            edit(target)
        tgz = self.work / f"{ps.PACKAGE_NAME}-{version}.tgz"
        tgz.write_bytes(pack(target))
        (self.work / (tgz.name + ".sig")).write_bytes(b"MEUCIQ-signature-" + version.encode() + b"\n")
        return tgz

    def key(self, name="key"):
        """An EC key pair; the public PEM's path and the private key's."""
        private = self.work / f"{name}.key"
        public = self.work / f"{name}.pem"
        subprocess.run(["openssl", "ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", str(private)],
                       check=True, capture_output=True)
        subprocess.run(["openssl", "ec", "-in", str(private), "-pubout", "-out", str(public)], check=True,
                       capture_output=True)
        return public, private

    def populated(self):
        """A source with 0.1.0 recorded, a key, a release and a set; returns the key's digest."""
        tgz = self.work / f"{ps.PACKAGE_NAME}-0.1.0.tgz"
        ps.record_package(tgz, str(tgz) + ".sig", self.source, self.transformer)
        public, private = self.key()
        digest = ps.record_key(public, "2026-12-06", self.source)
        images = self.work / "image-digests.txt"
        images.write_text("registry.example/sdh/transform-stage@sha256:" + "a" * 64 + "\n")
        ps.record_release("1.0.0", "1.0.0@2026-12-06T10:00:00Z", "0.1.0", images, "Adds provenance.", None,
                          "2026-12-06", self.source)
        self.record_set(private, digest)
        return digest

    def record_set(self, private, digest, version="1.0"):
        """Records a signed set version made here."""
        statement = f"{'b' * 64}  ccda-us-core-6.1@{version}\n".encode()
        (self.work / "statement").write_bytes(statement)
        signature = self.work / "set.sig"
        subprocess.run(["openssl", "dgst", "-sha256", "-sign", str(private), "-out", str(signature),
                        str(self.work / "statement")], check=True)
        set_tgz = self.work / "set.tar.gz"
        with tarfile.open(set_tgz, "w:gz") as archive:
            data = json.dumps({"name": "ccda-us-core-6.1", "version": version, "reads": ["ccda/2"],
                               "makes": {"contentType": "application/fhir+json",
                                         "mapping": "fhir-r4/us-core-6.1"},
                               "sourceFormat": "hl7ccda"}).encode()
            info = tarfile.TarInfo("wstl-set.json")
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
        return ps.record_set(set_tgz, signature, digest, "First version.", "2026-12-06", self.source,
                             statement=statement)

    def served(self, site):
        """Writes and serves a build; returns its address and the server."""
        out = self.work / "out"
        ps.write(site, out)
        server = ps.serve(out, 0)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return f"http://127.0.0.1:{server.server_address[1]}", out

    def test_nothing_to_host_before_a_release(self):
        with self.assertRaisesRegex(ps.SiteError, "nothing to host"):
            ps.build(ps.Source(self.source, self.transformer))

    def test_a_build_serves_each_definition_package_key_and_page(self):
        digest = self.populated()
        site = ps.build(ps.Source(self.source, self.transformer))
        for name in ("StructureDefinition/device-set-signature", "StructureDefinition/provenance-output-place",
                     "StructureDefinition/provenance-agent-device", "CodeSystem/transform-cause",
                     "ValueSet/transform-cause"):
            kind, ident = name.split("/")
            self.assertEqual(site.paths[name][ps.FHIR_JSON], (PACKAGE / f"{kind}-{ident}.json").read_bytes())
            self.assertIn(ps.HTML, site.paths[name])
        tgz = (self.source / "packages" / "0.1.0" / f"{ps.PACKAGE_NAME}-0.1.0.tgz").read_bytes()
        self.assertEqual(site.paths["package.tgz"]["application/gzip"], tgz)
        self.assertEqual(site.paths["0.1.0/package.tgz"]["application/gzip"], tgz)
        for path in ("0.1.0/package.tgz.sig", f"keys/sha256-{digest}.pem", "keys/index.json", "keys/",
                     "releases/", "releases/1.0.0/", "releases/1.0.0/release.json", "sets/",
                     "sets/ccda-us-core-6.1/1.0/", "sets/ccda-us-core-6.1/1.0/set.json", ""):
            self.assertIn(path, site.paths)
        feed = ET.fromstring(site.paths["package-feed.xml"]["application/rss+xml"])
        item = feed.find("channel/item")
        self.assertEqual(item.findtext("title"), "com.smiledigitalhealth.sdh#0.1.0")
        self.assertEqual(item.findtext("link"), BASE + "/0.1.0/package.tgz")
        self.assertEqual(item.findtext("{http://hl7.org/fhir/feed}version"), "4.0.1")
        self.assertEqual(item.findtext("{http://hl7.org/fhir/feed}kind"), "Conformance")
        self.assertEqual(item.findtext("pubDate"), "Sun, 06 Dec 2026 00:00:00 +0000")
        page = site.paths["sets/ccda-us-core-6.1/1.0/"][ps.HTML].decode()
        self.assertIn(digest, page)
        self.assertIn("hl7ccda", page)

    def test_the_check_passes_against_a_host_following_the_routes(self):
        self.populated()
        site = ps.build(ps.Source(self.source, self.transformer))
        at, _ = self.served(site)
        self.assertEqual(ps.check(site, BASE, at), [])
        status, ctype, body = ps.fetch(f"{at}/StructureDefinition/device-set-signature", "application/fhir+json")
        self.assertEqual((status, ctype), (200, ps.FHIR_JSON))
        status, ctype, body = ps.fetch(f"{at}/StructureDefinition/device-set-signature", "text/html,*/*")
        self.assertEqual(ctype, ps.HTML)
        self.assertEqual(ps.main(["--source", str(self.source), "check", "--at", at]), 0)

    def test_the_check_finds_a_changed_or_missing_file(self):
        self.populated()
        site = ps.build(ps.Source(self.source, self.transformer))
        at, out = self.served(site)
        (out / "files" / "StructureDefinition" / "device-set-signature.json").write_bytes(b"{}")
        (out / "files" / "0.1.0" / "package.tgz").unlink()
        routes = json.loads((out / "routes.json").read_text())
        del routes["/keys/index.json"]
        (out / "routes.json").write_text(json.dumps(routes))
        server = ps.serve(out, 0)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        problems = ps.check(site, BASE, f"http://127.0.0.1:{server.server_address[1]}")
        text = "\n".join(problems)
        self.assertIn("/StructureDefinition/device-set-signature (application/fhir+json): differs", text)
        self.assertIn("/StructureDefinition/device-set-signature?_format=json", text)
        self.assertIn("/keys/index.json (*/*): HTTP 404", text)
        self.assertEqual(len(problems), 4, text)

    def test_the_scheduled_check_compares_with_the_deployed_builds_digests(self):
        self.populated()
        site = ps.build(ps.Source(self.source, self.transformer))
        at, out = self.served(site)
        digests = ps.build_digests(out)
        self.assertEqual(digests, {p: {k: ps.sha256(d) for k, d in v.items()} for p, v in site.paths.items()})
        spec = importlib.util.spec_from_file_location("provenance_check",
                                                      HERE.parent / "deploy" / "aws" / "provenance-check.py")
        check = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(check)
        variants = sum(len(v) for v in site.paths.values())
        self.assertEqual(check.run({"paths": digests}, at), f"{variants} responses checked at {at}: all as deployed")
        (out / "files" / "StructureDefinition" / "device-set-signature.json").write_bytes(b"{}")
        with self.assertRaisesRegex(check.CheckFailed, f"^2 problems in {variants} responses"):
            check.run({"paths": digests}, at)
        with self.assertRaisesRegex(check.CheckFailed, "no digests"):
            check.run({"paths": {}}, at)

    def test_the_check_reports_an_unreachable_host(self):
        self.populated()
        site = ps.build(ps.Source(self.source, self.transformer))
        problems = ps.check(site, BASE, "http://127.0.0.1:9")
        self.assertTrue(problems and all("unreachable" in p for p in problems if "_format" not in p))

    def test_a_package_must_match_the_transformers_record(self):
        def change(folder):
            path = folder / "CodeSystem-transform-cause.json"
            path.write_text(path.read_text().replace("reprocess", "rerun"))
        changed = self.release("0.2.0", PACKAGE, change).read_bytes()
        shutil.rmtree(self.transformer / "fhir-package" / "released" / "0.2.0")
        tgz = self.work / "changed.tgz"
        tgz.write_bytes(changed)
        with self.assertRaisesRegex(ps.SiteError, "isn't recorded"):
            ps.record_package(tgz, None, self.source, self.transformer)
        self.release("0.2.0", PACKAGE)
        with self.assertRaisesRegex(ps.SiteError, "differs from the transformer's record: CodeSystem"):
            ps.record_package(tgz, None, self.source, self.transformer)

    def test_a_recorded_package_never_changes(self):
        tgz = self.work / f"{ps.PACKAGE_NAME}-0.1.0.tgz"
        self.assertEqual(ps.record_package(tgz, str(tgz) + ".sig", self.source, self.transformer), ("0.1.0", True))
        self.assertEqual(ps.record_package(tgz, str(tgz) + ".sig", self.source, self.transformer),
                         ("0.1.0", False))
        other = self.work / "other.sig"
        other.write_bytes(b"another\n")
        with self.assertRaisesRegex(ps.SiteError, "recorded already, differently"):
            ps.record_package(tgz, other, self.source, self.transformer)

    def test_the_highest_package_is_current_and_every_one_stays(self):
        self.populated()
        def describe(folder):
            path = folder / "StructureDefinition-device-set-signature.json"
            resource = json.loads(path.read_text())
            resource["description"] = resource.get("description", "") + " Reworded."
            resource["version"] = "0.2.0"
            path.write_text(json.dumps(resource, indent=2) + "\n")
        tgz = self.release("0.2.0", PACKAGE, describe)
        ps.record_package(tgz, None, self.source, self.transformer)
        site = ps.build(ps.Source(self.source, self.transformer))
        self.assertEqual(site.paths["package.tgz"]["application/gzip"], tgz.read_bytes())
        self.assertIn("0.1.0/package.tgz", site.paths)
        served = json.loads(site.paths["StructureDefinition/device-set-signature"][ps.FHIR_JSON])
        self.assertEqual(served["version"], "0.2.0")
        self.assertIn("0.1.0, 0.2.0", site.paths["StructureDefinition/device-set-signature"][ps.HTML].decode())

    def test_nothing_published_is_removed_or_changed(self):
        self.populated()
        out = self.work / "out"
        self.assertEqual(ps.main(["--source", str(self.source), "build", "--out", str(out), "--publish"]), 0)
        self.assertTrue((self.source / "published.json").is_file())
        # A page's wording may change; a record may not, nor may a published path go.
        record = self.source / "releases" / "1.0.0.json"
        record.write_text(record.read_text().replace("Adds provenance.", "Adds provenance to every Bundle."))
        self.assertEqual(ps.main(["--source", str(self.source), "build", "--out", str(out)]), 1)
        record.write_text(record.read_text().replace("Adds provenance to every Bundle.", "Adds provenance."))
        self.assertEqual(ps.main(["--source", str(self.source), "build", "--out", str(out)]), 0)
        shutil.rmtree(self.source / "sets")
        with self.assertRaisesRegex(ps.SiteError, "sets/ccda-us-core-6.1/1.0/set.json was published and is gone"):
            ps.check_published(ps.build(ps.Source(self.source, self.transformer)),
                               json.loads((self.source / "published.json").read_text()))

    def test_a_key_moves_forward_only_and_is_never_reused(self):
        digest = self.populated()
        public = self.work / "key.pem"
        with self.assertRaisesRegex(ps.SiteError, "never reused"):
            ps.record_key(public, "2026-12-07", self.source)
        ps.key_status(digest, "retired", "2027-01-01", self.source)
        ps.key_status(digest, "revoked", "2027-02-01", self.source)
        with self.assertRaisesRegex(ps.SiteError, "only move forward"):
            ps.key_status(digest, "retired", "2027-03-01", self.source)
        keys = json.loads((self.source / "keys" / "keys.json").read_text())
        keys[0]["history"].append({"status": "active", "since": "2027-04-01"})
        keys[0]["status"] = "active"
        (self.source / "keys" / "keys.json").write_text(json.dumps(keys))
        with self.assertRaisesRegex(ps.SiteError, "only move forward"):
            ps.Source(self.source, self.transformer)

    def test_a_key_file_must_be_the_key_it_is_named_for(self):
        digest = self.populated()
        other, _ = self.key("other")
        shutil.copy(other, self.source / "keys" / f"sha256-{digest}.pem")
        with self.assertRaisesRegex(ps.SiteError, "isn't the key with that digest"):
            ps.Source(self.source, self.transformer)

    def test_a_set_is_recorded_only_with_a_signature_from_an_active_published_key(self):
        digest = self.populated()
        _, stranger = self.key("stranger")
        with self.assertRaisesRegex(ps.SiteError, "doesn't verify"):
            self.record_set(stranger, digest, "1.1")
        other_public, other_private = self.key("other")
        with self.assertRaisesRegex(ps.SiteError, "isn't published"):
            self.record_set(other_private, ps.sha256(ps.pem_spki(other_public.read_text())), "1.1")
        ps.key_status(digest, "retired", "2027-01-01", self.source)
        _, private = self.key("again")
        with self.assertRaisesRegex(ps.SiteError, "isn't active"):
            self.record_set(private, digest, "1.2")

    def test_a_key_is_recorded_for_set_signing_only(self):
        digest = self.populated()
        keys = json.loads((self.source / "keys" / "keys.json").read_text())
        self.assertEqual(keys[0]["purpose"], "set-signing")
        keys[0]["purpose"] = "release"
        (self.source / "keys" / "keys.json").write_text(json.dumps(keys))
        with self.assertRaisesRegex(ps.SiteError, "purpose must be set-signing"):
            ps.Source(self.source, self.transformer)

    def test_a_release_signs_a_set_only_as_recorded_with_an_active_key(self):
        digest = self.populated()
        same = f"{'b' * 64}  ccda-us-core-6.1@1.0\n".encode()
        self.assertEqual(ps.set_status(same, digest, self.source), ("ccda-us-core-6.1", "1.0", True))
        self.assertEqual(ps.set_status(same.replace(b"@1.0", b"@1.1"), digest, self.source),
                         ("ccda-us-core-6.1", "1.1", False))
        with self.assertRaisesRegex(ps.SiteError, "other content"):
            ps.set_status(same.replace(b"b" * 64, b"c" * 64), digest, self.source)
        other_public, _ = self.key("other")
        other = ps.record_key(other_public, "2026-12-07", self.source)
        with self.assertRaisesRegex(ps.SiteError, "never signed again by another key"):
            ps.set_status(same, other, self.source)
        with self.assertRaisesRegex(ps.SiteError, "isn't published"):
            ps.set_status(same, "d" * 64, self.source)
        ps.key_status(digest, "retired", "2027-01-01", self.source)
        with self.assertRaisesRegex(ps.SiteError, "is retired"):
            ps.set_status(same, digest, self.source)
        with self.assertRaisesRegex(ps.SiteError, "isn't set-digest's line"):
            ps.set_status(b"not a statement\n", other, self.source)

    def test_a_definition_outside_the_base_is_refused(self):
        def move(folder):
            path = folder / "ValueSet-transform-cause.json"
            path.write_text(path.read_text().replace(BASE + "/ValueSet/", "https://example.org/ValueSet/"))
        tgz = self.release("0.2.0", PACKAGE, move)
        with self.assertRaisesRegex(ps.SiteError, "url isn't"):
            ps.record_package(tgz, None, self.source, self.transformer)

    def test_the_host_rule_gives_every_route_its_file(self):
        self.populated()
        site = ps.build(ps.Source(self.source, self.transformer))
        _, out = self.served(site)
        plan = dict(ps.host_plan(out))
        self.assertEqual(plan["StructureDefinition/device-set-signature.json"], ps.FHIR_JSON)
        self.assertEqual(plan["StructureDefinition/device-set-signature.html"], ps.HTML)
        self.assertEqual(plan["index.html"], ps.HTML)
        self.assertEqual(plan["keys/index.html"], ps.HTML)
        self.assertEqual(plan["keys/index.json"], ps.JSON)
        self.assertEqual(plan["package.tgz"], "application/gzip")
        self.assertEqual(ps.host_key("", True), "index.html")
        self.assertEqual(ps.host_key("ValueSet/transform-cause", False), "ValueSet/transform-cause.html")
        self.assertEqual(ps.host_key("releases/1.0.0/release.json", True), "releases/1.0.0/release.json")
        routes = json.loads((out / "routes.json").read_text())
        routes["/package.tgz"] = {"application/gzip": "packages/current.tgz"}
        (out / "routes.json").write_text(json.dumps(routes))
        with self.assertRaisesRegex(ps.SiteError, "the host would serve package.tgz"):
            ps.host_plan(out)

    def test_negotiation(self):
        both = {ps.FHIR_JSON: b"j", ps.HTML: b"h"}
        self.assertEqual(ps.choose(both, "application/fhir+json", ""), ps.FHIR_JSON)
        self.assertEqual(ps.choose(both, "application/json;q=0.9", ""), ps.FHIR_JSON)
        self.assertEqual(ps.choose(both, "text/html,application/xhtml+xml,*/*;q=0.8", ""), ps.HTML)
        self.assertEqual(ps.choose(both, None, ""), ps.HTML)
        self.assertEqual(ps.choose(both, "text/html", "_format=json"), ps.FHIR_JSON)
        self.assertEqual(ps.choose(both, "text/html", "_format=application/fhir+json"), ps.FHIR_JSON)
        self.assertEqual(ps.choose(both, "text/html", "_format=application%2Ffhir%2Bjson"), ps.FHIR_JSON)
        self.assertEqual(ps.choose({"application/gzip": b"t"}, "text/html", ""), "application/gzip")

    def registry_signature(self, tgz, private, public):
        """A package's registry signature made as sign-release.sh makes it: the statement's encoding signed
        ECDSA / SHA-256 (openssl here, cosign there), then put in a bundle."""
        statement = ps.package_statement(tgz.read_bytes(), "test")
        (self.work / "statement.pae").write_bytes(ps.pae(ps.IN_TOTO_PAYLOAD, statement))
        signature = self.work / "statement.sig"
        subprocess.run(["openssl", "dgst", "-sha256", "-sign", str(private), "-out", str(signature),
                        str(self.work / "statement.pae")], check=True)
        bundle = self.work / (tgz.name + ps.BUNDLE_SUFFIX)
        bundle.write_bytes(ps.package_bundle(statement, signature.read_bytes(), public.read_text()))
        return bundle

    def test_a_key_is_named_as_the_registry_names_it(self):
        # HL7's key and id, as package-feeds.json lists them for hl7.org's feed.
        spki = ("MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEaoVLet5WG+OxjYVd7yFYCXUS6UI08g1tllYZIgwDEymj+lKmqntW84SgRoIB"
                "Gu2DWDh8xg6V5OOd1s9g4loblw==")
        pem = f"-----BEGIN PUBLIC KEY-----\n{spki}\n-----END PUBLIC KEY-----\n"
        self.assertEqual(ps.feed_key(pem), {"keyid": "SHA256:Q3zDIk1TnsMiwZmHvpV3bLW7tfMW5ShJljB8qpnIbSc=",
                                            "key": spki, "expires": None})
        self.assertEqual(ps.purl("com.smiledigitalhealth.sdh", "0.1.0"), "pkg:npm/com.smiledigitalhealth.sdh@0.1.0")
        self.assertEqual(ps.purl("@scope/pkg", "1.0.0"), "pkg:npm/%40scope/pkg@1.0.0")
        self.assertEqual(ps.pae("a/b", b"xyz"), b"DSSEv1 3 a/b 3 xyz")

    def test_a_registry_signature_is_checked_recorded_served_and_linked_from_the_feed(self):
        tgz = self.work / f"{ps.PACKAGE_NAME}-0.1.0.tgz"
        public, private = self.key("release")
        bundle = self.registry_signature(tgz, private, public)
        parsed = json.loads(bundle.read_bytes())
        self.assertEqual(parsed["mediaType"], "application/vnd.dev.sigstore.bundle.v0.3+json")
        statement = json.loads(base64.b64decode(parsed["dsseEnvelope"]["payload"]))
        self.assertEqual(statement["subject"][0]["name"], "pkg:npm/com.smiledigitalhealth.sdh@0.1.0")
        kid = ps.feed_key(public.read_text())["keyid"]
        self.assertEqual(ps.check_bundle(tgz.read_bytes(), bundle.read_bytes(), ps.PACKAGE_NAME, "0.1.0",
                                         [ps.feed_key(public.read_text())]), kid)
        self.assertEqual(ps.main(["package-verify", str(tgz), str(bundle), "--pub", str(public)]), 0)
        ps.record_package(tgz, str(tgz) + ".sig", self.source, self.transformer, bundle=bundle)
        site = ps.build(ps.Source(self.source, self.transformer))
        path = f"0.1.0/package.tgz{ps.BUNDLE_SUFFIX}"
        self.assertEqual(site.paths[path], {ps.JSON: bundle.read_bytes()})
        self.assertIn(path, site.immutable)
        item = ET.fromstring(site.paths["package-feed.xml"]["application/rss+xml"]).find("channel/item")
        self.assertEqual(item.findtext("{http://hl7.org/fhir/feed}signature"), f"{BASE}/{path}")
        _, out = self.served(site)
        self.assertEqual(dict(ps.host_plan(out))[path], ps.JSON)

    def test_a_registry_signature_by_another_key_or_for_other_bytes_is_refused(self):
        tgz = self.work / f"{ps.PACKAGE_NAME}-0.1.0.tgz"
        public, private = self.key("release")
        other, _ = self.key("other")
        bundle = self.registry_signature(tgz, private, public)
        with self.assertRaisesRegex(ps.SiteError, "no signature verifies against a key this feed lists"):
            ps.check_bundle(tgz.read_bytes(), bundle.read_bytes(), ps.PACKAGE_NAME, "0.1.0",
                            [ps.feed_key(other.read_text())])
        with self.assertRaisesRegex(ps.SiteError, "sha512 doesn't match"):
            ps.check_bundle(tgz.read_bytes() + b"x", bundle.read_bytes(), ps.PACKAGE_NAME, "0.1.0",
                            [ps.feed_key(public.read_text())])
        with self.assertRaisesRegex(ps.SiteError, "is not for pkg:npm/com.smiledigitalhealth.sdh@0.2.0"):
            ps.check_bundle(tgz.read_bytes(), bundle.read_bytes(), ps.PACKAGE_NAME, "0.2.0")
        # An expired key doesn't count for a package published after it expired.
        expired = dict(ps.feed_key(public.read_text()), expires="2026-01-01T00:00:00Z")
        with self.assertRaisesRegex(ps.SiteError, "no signature verifies"):
            ps.check_bundle(tgz.read_bytes(), bundle.read_bytes(), ps.PACKAGE_NAME, "0.1.0", [expired],
                            published="2026-12-06T00:00:00Z")
        statement = ps.package_statement(tgz.read_bytes())
        with self.assertRaisesRegex(ps.SiteError, "isn't the key's"):
            ps.package_bundle(statement, (self.work / "statement.sig").read_bytes(), public.read_text())

    def test_a_recorded_registry_signature_never_changes(self):
        tgz = self.work / f"{ps.PACKAGE_NAME}-0.1.0.tgz"
        public, private = self.key("release")
        self.assertEqual(ps.record_package(tgz, str(tgz) + ".sig", self.source, self.transformer), ("0.1.0", True))
        # A version recorded without one may be given one later: a path added, none changed.
        bundle = self.registry_signature(tgz, private, public)
        self.assertEqual(ps.record_package(tgz, str(tgz) + ".sig", self.source, self.transformer, bundle=bundle),
                         ("0.1.0", True))
        self.assertEqual(ps.record_package(tgz, str(tgz) + ".sig", self.source, self.transformer, bundle=bundle),
                         ("0.1.0", False))
        again = self.work / "again.json"
        again.write_bytes(self.registry_signature(tgz, private, public).read_bytes())
        with self.assertRaisesRegex(ps.SiteError, "a released version never changes"):
            ps.record_package(tgz, str(tgz) + ".sig", self.source, self.transformer, bundle=again)
        # A bundle for other bytes is never recorded, nor read back from the source.
        broken = json.loads(bundle.read_bytes())
        broken["dsseEnvelope"]["payload"] = base64.b64encode(b'{"_type":"x"}').decode()
        (self.source / "packages" / "0.1.0" / (tgz.name + ps.BUNDLE_SUFFIX)).write_text(json.dumps(broken))
        with self.assertRaisesRegex(ps.SiteError, "not an in-toto v1 statement"):
            ps.Source(self.source, self.transformer)


if __name__ == "__main__":
    unittest.main()
