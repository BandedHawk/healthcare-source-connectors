#!/usr/bin/env python3
"""Builds and checks the hosted provenance content (TRANSFORM-PROVENANCE.md §7.1, PROVENANCE-MAINTENANCE.md §3).

The content's source is provenance-site/ in this repository: append-only, reviewed by a second person, and changed
only through these commands. From it, `build` renders the site for the package's canonical base, and `check` fetches
every hosted URL and compares each response with what the source gives, byte for byte.

  provenance-site.py record-package TGZ [--sig SIG] [--bundle BUNDLE]   # a signed FHIR package, after sign-release.sh
  provenance-site.py record-key PEM --since DATE           # a vendor set-signing public key, active
  provenance-site.py key-status HEX STATUS --since DATE    # retired or revoked; never undone
  provenance-site.py record-release VERSION --package VERSION --images FILE --changes TEXT
                                    [--build BUILD] [--notes URL] [--date DATE]
  provenance-site.py record-set SET.tar.gz --signature SIG --signer HEX --changes TEXT [--date DATE]
  provenance-site.py set-status STATEMENT --signer HEX     # may a release sign this set with this key?
  provenance-site.py build --out DIR [--publish]           # render; --publish records what was published
  provenance-site.py serve DIR [--port N]                  # serve a build locally, as a host must
  provenance-site.py check [--at URL]                      # fetch every URL and compare; exit 1 on a difference
  provenance-site.py host-plan DIR                         # a build's files and content types, for the host
  provenance-site.py digests DIR                           # a build's paths' digests, for the scheduled check
  provenance-site.py package-statement TGZ --out FILE [--tool TEXT]  # the registry's statement, and FILE.pae to sign
  provenance-site.py package-bundle STATEMENT --sig SIG --pub PEM --out BUNDLE  # the signed statement, as a bundle
  provenance-site.py package-verify TGZ BUNDLE --pub PEM   # check a bundle as the FHIR package registry does
  provenance-site.py feed-signing PEM                      # the feed's signing block for package-feeds.json

Everything served is in the source or rendered from it: packages as signed, keys as given, release and set records
as recorded. A package is recorded only if it holds, file for file, the transformer's
fhir-package/released/<version>/package (SDH_TRANSFORMER, default ../healthcare-data-transformer), which the
breaking-change check compares with. Nothing recorded is ever removed or changed: `build` refuses a source that
drops a path published before (provenance-site/published.json) or changes an immutable one.

A host serves each path of the build's routes.json. A path with two variants is negotiated: the JSON one to a request
whose Accept names application/fhir+json or application/json, or whose _format is json, application/json or
application/fhir+json; the HTML one otherwise. `serve` does exactly that. `check --at` fetches from another address
(a local `serve`, a staging host) while comparing with the paths under the base.

A package's registry signature (PROVENANCE-RUNBOOKS.md Gap 2) is the FHIR package registry's form, as the HL7 IG
Publisher makes it (org.hl7.fhir.utilities.npm.NpmPackageSigner) and the registry checks it (FHIRsmith's
packages/npm-signing.js): <package>.tgz.sigstore.json, a Sigstore bundle (v0.3) holding a DSSE envelope whose
payload is an in-toto statement naming pkg:npm/<name>@<version> and the .tgz's sha512, signed ECDSA P-256 / SHA-256
over the DSSE pre-authentication encoding. sign-release.sh signs that encoding with the release key through cosign,
so a key in a KMS still never leaves it; the feed links the bundle (fhir:signature), and the feed's entry in
package-feeds.json lists the release key (feed-signing).

Prints paths, versions and digests only. Run with python3 -I.
"""
import argparse
import base64
import datetime
import hashlib
import html
import http.server
import io
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
SITE = ROOT / "provenance-site"
PACKAGE_NAME = "com.smiledigitalhealth.sdh"
FHIR_JSON = "application/fhir+json"
HTML = "text/html; charset=utf-8"
JSON = "application/json"
TYPES = {"StructureDefinition", "CodeSystem", "ValueSet"}
STATUSES = ("active", "retired", "revoked")
# What a recorded key is for. Only the vendor's set-signing keys are recorded: the release key, which signs the
# images, tarballs and FHIR package, is another key, given with each release (sign-release.sh refuses one key for
# both), so a compromise of either leaves the other's signatures standing.
PURPOSE = "set-signing"
HEX = re.compile(r"^[0-9a-f]{64}$")
VERSION = re.compile(r"^(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?$")
DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
SAFE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
# The FHIR package registry's package signature (see the module's description)
BUNDLE_SUFFIX = ".sigstore.json"
BUNDLE_MEDIA_TYPE = "application/vnd.dev.sigstore.bundle.v0.3+json"
IN_TOTO_PAYLOAD = "application/vnd.in-toto+json"
IN_TOTO_STATEMENT = "https://in-toto.io/Statement/v1"
PACKAGE_SIGNATURE_PREDICATE = "http://hl7.org/fhir/package-signature/v1"


class SiteError(Exception):
    """A source, build or record the rules refuse; its message names what and why."""


def version_key(version):
    """Orders semantic versions: by number, a pre-release before its release."""
    match = VERSION.match(version)
    if not match:
        raise SiteError(f"{version} isn't a semantic version (major.minor.patch)")
    pre = match.group(4)
    return (int(match.group(1)), int(match.group(2)), int(match.group(3)), pre is None, pre or "")


def loose_key(version):
    """Orders other versions (a set's, as 1.0 or 1.1-SNAPSHOT): number by number, text after numbers."""
    return [(0, int(part), "") if part.isdigit() else (1, 0, part) for part in re.split(r"[.-]", version)]


def sha256(data):
    """The hex SHA-256 of bytes."""
    return hashlib.sha256(data).hexdigest()


def canonical_json(value):
    """JSON as the site writes it: sorted keys, two-space indent, a final line feed."""
    return (json.dumps(value, indent=2, sort_keys=True, ensure_ascii=False) + "\n").encode("utf-8")


def pem_spki(pem_text):
    """The DER SubjectPublicKeyInfo of a single PEM PUBLIC KEY block."""
    blocks = re.findall(r"-----BEGIN PUBLIC KEY-----([A-Za-z0-9+/=\s]+)-----END PUBLIC KEY-----", pem_text)
    if len(blocks) != 1:
        raise SiteError("a key file must hold exactly one PEM PUBLIC KEY block")
    return base64.b64decode("".join(blocks[0].split()))


def transformer_dir():
    """The healthcare-data-transformer folder."""
    return pathlib.Path(os.environ.get("SDH_TRANSFORMER", ROOT.parent / "healthcare-data-transformer")).resolve()


# --- The source -------------------------------------------------------------------------------------------------

def package_files(tgz_bytes):
    """A package's files, by name under package/, and its package.json."""
    files = {}
    with tarfile.open(fileobj=io.BytesIO(tgz_bytes), mode="r:gz") as archive:
        for member in archive.getmembers():
            if member.isdir():
                continue
            if not member.isfile() or not member.name.startswith("package/") or ".." in member.name.split("/"):
                raise SiteError(f"the package holds {member.name!r}, not a plain file under package/")
            files[member.name[len("package/"):]] = archive.extractfile(member).read()
    if "package.json" not in files:
        raise SiteError("the package has no package/package.json")
    return files, json.loads(files["package.json"])


def recorded_package(version, transformer):
    """The transformer's record of a released package version, by file name; refuses one not recorded."""
    folder = transformer / "fhir-package" / "released" / version / "package"
    if not folder.is_dir():
        raise SiteError(f"package {version} isn't recorded in {folder}: record it there before signing"
                        " (PROVENANCE-MAINTENANCE.md §4)")
    return {str(p.relative_to(folder)): p.read_bytes() for p in folder.rglob("*") if p.is_file()}


def check_package(version, tgz_bytes, transformer):
    """A package's checks: name, version, file for file the transformer's record, every definition under its base."""
    files, manifest = package_files(tgz_bytes)
    if manifest.get("name") != PACKAGE_NAME or manifest.get("version") != version:
        raise SiteError(f"package {version}: package.json names {manifest.get('name')}#{manifest.get('version')}")
    recorded = recorded_package(version, transformer)
    if files != recorded:
        differ = sorted(set(files) ^ set(recorded) | {n for n in set(files) & set(recorded)
                                                     if files[n] != recorded[n]})
        raise SiteError(f"package {version} differs from the transformer's record: {', '.join(differ)}")
    base = manifest.get("canonical", "").rstrip("/")
    if not base.startswith("https://"):
        raise SiteError(f"package {version}: its canonical base {base!r} isn't https")
    definitions = {}
    for name, data in files.items():
        if name == "package.json" or not name.endswith(".json") or name.startswith(".index"):
            continue
        resource = json.loads(data)
        kind, ident = resource.get("resourceType"), resource.get("id", "")
        if kind not in TYPES:
            continue
        if not SAFE.match(ident) or resource.get("url") != f"{base}/{kind}/{ident}":
            raise SiteError(f"package {version}: {name}'s url isn't {base}/{kind}/<its id>")
        definitions[f"{kind}/{ident}"] = (data, resource)
    return base, definitions


class Source:
    """What provenance-site/ holds, read and checked."""

    def __init__(self, folder=SITE, transformer=None):
        self.folder = pathlib.Path(folder)
        self.transformer = transformer or transformer_dir()
        self.packages = {}
        self.keys = []
        self.key_pems = {}
        self.releases = {}
        self.sets = {}
        self.read()

    def read(self):
        """Reads and checks every record; raises SiteError on the first problem."""
        packages = self.folder / "packages"
        for folder in sorted(packages.iterdir()) if packages.is_dir() else []:
            version = folder.name
            version_key(version)
            tgz = folder / f"{PACKAGE_NAME}-{version}.tgz"
            if not tgz.is_file():
                raise SiteError(f"packages/{version} has no {tgz.name}")
            sig = folder / (tgz.name + ".sig")
            bundle = folder / (tgz.name + BUNDLE_SUFFIX)
            data = tgz.read_bytes()
            base, definitions = check_package(version, data, self.transformer)
            if bundle.is_file():
                check_bundle(data, bundle.read_bytes(), PACKAGE_NAME, version)
            self.packages[version] = {"tgz": data, "sig": sig.read_bytes() if sig.is_file() else None,
                                      "bundle": bundle.read_bytes() if bundle.is_file() else None,
                                      "base": base, "definitions": definitions,
                                      "manifest": package_files(data)[1]}
        bases = {p["base"] for p in self.packages.values()}
        if len(bases) > 1:
            raise SiteError(f"the packages name more than one canonical base: {', '.join(sorted(bases))}")
        self.base = bases.pop() if bases else None
        self.read_keys()
        for path in sorted((self.folder / "releases").glob("*.json")):
            record = json.loads(path.read_bytes())
            check_release(record, path.stem, self.packages)
            self.releases[path.stem] = path.read_bytes()
        for path in sorted((self.folder / "sets").glob("*/*.json")):
            record = json.loads(path.read_bytes())
            check_set(record, path.parent.name, path.stem, {k["sha256"] for k in self.keys})
            self.sets[(path.parent.name, path.stem)] = path.read_bytes()

    def read_keys(self):
        """Reads keys/keys.json and each key's PEM, checking digests and status histories."""
        index = self.folder / "keys" / "keys.json"
        self.keys = json.loads(index.read_bytes()) if index.is_file() else []
        seen = set()
        for key in self.keys:
            digest = key.get("sha256", "")
            if not HEX.match(digest) or digest in seen:
                raise SiteError(f"keys.json: {digest!r} isn't a new hex SHA-256")
            seen.add(digest)
            pem = self.folder / "keys" / f"sha256-{digest}.pem"
            if not pem.is_file() or sha256(pem_spki(pem.read_text())) != digest:
                raise SiteError(f"keys/sha256-{digest}.pem is missing or isn't the key with that digest")
            if key.get("purpose") != PURPOSE:
                raise SiteError(f"key {digest}: its purpose must be {PURPOSE}, the only kind recorded here")
            check_history(key)
            self.key_pems[digest] = pem.read_bytes()

    @property
    def current(self):
        """The highest package version recorded; None before the first."""
        return max(self.packages, key=version_key) if self.packages else None


def check_history(key):
    """A key's status history: active first, then forward only (retired, revoked), dates in order."""
    history = key.get("history", [])
    statuses = [h.get("status") for h in history]
    dates = [h.get("since", "") for h in history]
    if not history or statuses[0] != "active" or any(not DATE.match(d) for d in dates):
        raise SiteError(f"key {key.get('sha256')}: its history must start active, each with a date (YYYY-MM-DD)")
    order = [STATUSES.index(s) if s in STATUSES else -1 for s in statuses]
    if -1 in order or order != sorted(set(order)) or dates != sorted(dates):
        raise SiteError(f"key {key.get('sha256')}: a status may only move forward (active, retired, revoked),"
                        " in date order, never back")
    if key.get("status") != statuses[-1]:
        raise SiteError(f"key {key.get('sha256')}: its status isn't its history's last")


def check_release(record, name, packages):
    """A release record's fields."""
    need = ["version", "build", "released", "fhirPackage", "images", "outputChanges"]
    missing = [f for f in need if not record.get(f)]
    if missing or record["version"] != name:
        raise SiteError(f"releases/{name}.json: missing {', '.join(missing) or 'nothing'}"
                        f"{'' if record.get('version') == name else '; its version must be its file name'}")
    if not record["build"].startswith(record["version"] + "@"):
        raise SiteError(f"releases/{name}.json: build must be the Device's, <version>@<time>")
    if record["fhirPackage"] not in packages:
        raise SiteError(f"releases/{name}.json: FHIR package {record['fhirPackage']} isn't recorded")
    if not DATE.match(record["released"]):
        raise SiteError(f"releases/{name}.json: released must be YYYY-MM-DD")


def check_set(record, name, version, keys):
    """A standards set version's record."""
    need = ["name", "version", "digest", "signerKeyDigest", "makes", "released", "changes"]
    missing = [f for f in need if not record.get(f)]
    if missing or record["name"] != name or record["version"] != version:
        raise SiteError(f"sets/{name}/{version}.json: missing {', '.join(missing) or 'nothing'}, or its name and"
                        " version aren't its path")
    if not HEX.match(record["digest"]) or record["signerKeyDigest"] not in keys:
        raise SiteError(f"sets/{name}/{version}.json: its digest must be hex and its signer a published key")


# --- The build --------------------------------------------------------------------------------------------------

STYLE = ("body{font-family:system-ui,sans-serif;max-width:60rem;margin:2rem auto;padding:0 1rem;line-height:1.5}"
         "pre{background:#f4f4f4;padding:1rem;overflow:auto}table{border-collapse:collapse}"
         "td,th{border:1px solid #ccc;padding:.25rem .5rem;text-align:left}code{word-break:break-all}")


def page(title, body):
    """A whole HTML page, deterministic."""
    return ("<!DOCTYPE html>\n<html lang=\"en\"><head><meta charset=\"utf-8\"><title>" + html.escape(title)
            + "</title><style>" + STYLE + "</style></head><body><h1>" + html.escape(title) + "</h1>\n"
            + body + "\n</body></html>\n").encode("utf-8")


def table(head, rows):
    """An HTML table of escaped cells; a cell given as ('html', text) is put in as it is."""
    def cell(value):
        return value[1] if isinstance(value, tuple) else html.escape(str(value))
    return ("<table><tr>" + "".join(f"<th>{html.escape(h)}</th>" for h in head) + "</tr>"
            + "".join("<tr>" + "".join(f"<td>{cell(c)}</td>" for c in row) + "</tr>" for row in rows)
            + "</table>")


def link(href, text):
    """An escaped link, as a table cell or in text."""
    return ("html", f"<a href=\"{html.escape(href)}\">{html.escape(text)}</a>")


class Site:
    """The rendered site: each path under the base with its variants (content type to bytes)."""

    def __init__(self):
        self.paths = {}
        self.immutable = set()

    def add(self, path, variants, immutable=False):
        """Adds a path; immutable ones may never change once published."""
        self.paths[path] = variants
        if immutable:
            self.immutable.add(path)

    def manifest(self):
        """Each path's variants' digests and whether it may change."""
        return {path: {"immutable": path in self.immutable,
                       "variants": {t: sha256(b) for t, b in sorted(v.items())}}
                for path, v in sorted(self.paths.items())}


def build(source):
    """Renders the source; raises SiteError if there is nothing to host."""
    if not source.packages:
        raise SiteError("no package is recorded: there is nothing to host yet")
    site = Site()
    current = source.current
    # Each definition from the highest package holding it (none is ever removed, so that is the current one).
    served = {}
    for version in sorted(source.packages, key=version_key):
        for path, (data, resource) in source.packages[version]["definitions"].items():
            served.setdefault(path, {"versions": []})
            served[path].update(data=data, resource=resource, package=version)
            served[path]["versions"].append(version)
    for path, entry in sorted(served.items()):
        resource = entry["resource"]
        title = resource.get("title") or resource.get("name") or path
        body = (table(["", ""], [["Canonical URL", ("html", f"<code>{html.escape(resource['url'])}</code>")],
                                 ["Version", resource.get("version", "")], ["Status", resource.get("status", "")],
                                 ["In packages", ", ".join(entry["versions"])],
                                 ["JSON", link("?_format=json", "this definition as FHIR JSON")]])
                + f"<p>{html.escape(resource.get('description', ''))}</p>"
                + f"<pre>{html.escape(entry['data'].decode('utf-8'))}</pre>")
        site.add(path, {FHIR_JSON: entry["data"], HTML: page(f"{title} ({path.split('/')[0]})", body)})
    site.add("package.tgz", {"application/gzip": source.packages[current]["tgz"]})
    site.add("package-feed.xml", {"application/rss+xml": package_feed(source)})
    for version, package in source.packages.items():
        site.add(f"{version}/package.tgz", {"application/gzip": package["tgz"]}, immutable=True)
        if package["sig"] is not None:
            site.add(f"{version}/package.tgz.sig", {"text/plain; charset=utf-8": package["sig"]}, immutable=True)
        if package["bundle"] is not None:
            site.add(f"{version}/package.tgz{BUNDLE_SUFFIX}", {JSON: package["bundle"]}, immutable=True)
    keys = sorted(source.keys, key=lambda k: (k["history"][0]["since"], k["sha256"]))
    for key in keys:
        site.add(f"keys/sha256-{key['sha256']}.pem", {"application/x-pem-file": source.key_pems[key["sha256"]]},
                 immutable=True)
    site.add("keys/index.json", {JSON: canonical_json(keys)})
    site.add("keys/", {HTML: page("Set-signing keys", (
        "<p>The vendor's keys for standards WSTL sets: every one ever used, never removed. A Device names a set's"
        " signer by the SHA-256 of its public key (SubjectPublicKeyInfo, DER). Retired keys signed nothing after the"
        " date given; revoked keys' signatures from that date aren't to be trusted.</p>"
        + table(["SHA-256", "Purpose", "Status", "Since", "History"],
                [[link(f"sha256-{k['sha256']}.pem", k["sha256"]), k["purpose"], k["status"],
                  k["history"][-1]["since"],
                  "; ".join(f"{h['status']} {h['since']}" for h in k["history"])] for k in keys])
        + "<p>" + link("index.json", "As JSON")[1] + "</p>"))})
    releases = {v: json.loads(d) for v, d in source.releases.items()}
    for version, record in releases.items():
        site.add(f"releases/{version}/release.json", {JSON: source.releases[version]}, immutable=True)
        site.add(f"releases/{version}/", {HTML: page(f"Release {version}", (
            table(["", ""], [["Device version (transform stage)", ("html", f"<code>{html.escape(record['build'])}</code>")],
                             ["Released", record["released"]],
                             ["FHIR package", link(f"../../{record['fhirPackage']}/package.tgz",
                                                   f"{PACKAGE_NAME}#{record['fhirPackage']}")],
                             ["Release notes", link(record["notes"], record["notes"]) if record.get("notes") else "-"]])
            + "<h2>What changed in the output</h2><p>" + html.escape(record["outputChanges"]) + "</p>"
            + "<h2>Images</h2>" + table(["Image", "Digest"], sorted(record["images"].items()))
            + "<p>" + link("release.json", "As JSON")[1] + "</p>"))})
    site.add("releases/", {HTML: page("Releases", table(
        ["Release", "Released", "FHIR package"],
        [[link(f"{v}/", v), releases[v]["released"], releases[v]["fhirPackage"]]
         for v in sorted(releases, key=version_key, reverse=True)]))})
    sets = {k: json.loads(d) for k, d in source.sets.items()}
    for (name, version), record in sets.items():
        site.add(f"sets/{name}/{version}/set.json", {JSON: source.sets[(name, version)]}, immutable=True)
        rows = [["Name and version (the Device's)", f"{name}@{version}"],
                ["Digest", ("html", f"<code>{record['digest']}</code>")],
                ["Signer's key", link(f"../../../keys/sha256-{record['signerKeyDigest']}.pem",
                                      record["signerKeyDigest"])],
                ["Makes", f"{record['makes'].get('contentType', '')} {record['makes'].get('mapping', '')}"],
                ["Reads", ", ".join(record.get("reads", []))],
                ["sourceFormat", record.get("sourceFormat") or "-"],
                ["provenanceProfile", record.get("provenanceProfile") or "-"],
                ["Released", record["released"]]]
        site.add(f"sets/{name}/{version}/", {HTML: page(f"Set {name} {version}", (
            table(["", ""], rows) + "<h2>What changed in the mapping</h2><p>" + html.escape(record["changes"])
            + "</p><p>" + link("set.json", "As JSON")[1] + "</p>"))})
    site.add("sets/", {HTML: page("Standards WSTL sets", table(
        ["Set", "Version", "Released"],
        [[name, link(f"{name}/{version}/", version), sets[(name, version)]["released"]]
         for name, version in sorted(sets, key=lambda k: (k[0], loose_key(k[1])), reverse=True)]))})
    current_defs = sorted(served.items())
    site.add("", {HTML: page("Smile Digital Health pipeline: FHIR definitions and provenance", (
        f"<p>Canonical base <code>{html.escape(source.base)}</code>. Everything here is published from signed"
        " releases and never removed.</p><h2>Definitions</h2>"
        + table(["Definition", "Version", "Status"],
                [[link(p, p), e["resource"].get("version", ""), e["resource"].get("status", "")]
                 for p, e in current_defs])
        + "<h2>Package</h2>" + table(["Version", "Package", "Signature", "Registry signature"],
                                     [[v + (" (current)" if v == current else ""), link(f"{v}/package.tgz", "package.tgz"),
                                       link(f"{v}/package.tgz.sig", "signature") if source.packages[v]["sig"] else "-",
                                       link(f"{v}/package.tgz{BUNDLE_SUFFIX}", "bundle")
                                       if source.packages[v]["bundle"] else "-"]
                                      for v in sorted(source.packages, key=version_key, reverse=True)])
        + "<p>" + link("package-feed.xml", "The package feed")[1] + " (RSS), which the FHIR package registry"
        " reads.</p><h2>Also</h2><ul><li>" + link("keys/", "Set-signing keys")[1] + "</li><li>"
        + link("releases/", "Releases")[1] + "</li><li>" + link("sets/", "Standards WSTL sets")[1] + "</li></ul>"))})
    return site


def feed_date(package):
    """A package's date (package.json's yyyymmddhhmmss) in RSS's form; refuses a package without one."""
    stamp = package["manifest"].get("date", "")
    try:
        when = datetime.datetime.strptime(stamp, "%Y%m%d%H%M%S").replace(tzinfo=datetime.timezone.utc)
    except ValueError:
        raise SiteError(f"package {package['manifest'].get('version')}: package.json's date {stamp!r} isn't"
                        " yyyymmddhhmmss") from None
    return when, when.strftime("%a, %d %b %Y %H:%M:%S +0000")


def feed_kind(package):
    """The feed item's fhir:kind: the package's own type, as fhir.org's feed lists Conformance packages (VSAC's,
    DICOM's) apart from implementation guides; refuses a package without one."""
    kind = package["manifest"].get("type", "")
    if kind not in ("Conformance", "IG"):
        raise SiteError(f"package {package['manifest'].get('version')}: package.json's type {kind!r} isn't"
                        " Conformance or IG")
    return kind


def package_feed(source):
    """The package feed the FHIR package registry crawls (FHIR/ig-registry's package-feeds.json): RSS 2.0, an
    item for each package version, newest first, each dated from its package.json, so the feed is deterministic."""
    base = source.base
    items = []
    for version in sorted(source.packages, key=version_key, reverse=True):
        package = source.packages[version]
        _, date = feed_date(package)
        url = f"{base}/{version}/package.tgz"
        items.append(
            "<item>"
            f"<title>{PACKAGE_NAME}#{version}</title>"
            f"<description>{html.escape(package['manifest'].get('description', ''))}</description>"
            f"<link>{url}</link><guid isPermaLink=\"true\">{url}</guid>"
            f"<dc:creator>{html.escape(package['manifest'].get('author', ''))}</dc:creator>"
            f"<fhir:version>{html.escape(', '.join(package['manifest'].get('fhirVersions', [])))}</fhir:version>"
            f"<fhir:kind>{html.escape(feed_kind(package))}</fhir:kind>"
            + (f"<fhir:signature>{url}{BUNDLE_SUFFIX}</fhir:signature>" if package["bundle"] is not None else "")
            + f"<pubDate>{date}</pubDate></item>")
    latest = feed_date(source.packages[source.current])[1]
    return ("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
            "<rss xmlns:atom=\"http://www.w3.org/2005/Atom\" xmlns:dc=\"http://purl.org/dc/elements/1.1/\""
            " xmlns:fhir=\"http://hl7.org/fhir/feed\" version=\"2.0\"><channel>"
            f"<title>{PACKAGE_NAME} FHIR packages</title>"
            "<description>Packages of the Smile Digital Health pipeline's FHIR definitions</description>"
            f"<link>{base}/package-feed.xml</link>"
            f"<atom:link href=\"{base}/package-feed.xml\" rel=\"self\" type=\"application/rss+xml\"/>"
            f"<lastBuildDate>{latest}</lastBuildDate><pubDate>{latest}</pubDate><language>en</language>"
            + "".join(items) + "</channel></rss>\n").encode("utf-8")


def check_published(site, published):
    """Refuses a build that drops a path published before or changes an immutable one's bytes."""
    problems = []
    built = site.manifest()
    for path, entry in published.items():
        if path not in built:
            problems.append(f"{path or '/'} was published and is gone")
        elif entry["immutable"] and built[path]["variants"] != entry["variants"]:
            problems.append(f"{path} was published and may never change")
    if problems:
        raise SiteError("nothing published may be removed or changed:\n  " + "\n  ".join(problems))


def write(site, out):
    """Writes the build: each variant's file under files/, and routes.json, which a host follows."""
    out = pathlib.Path(out)
    if out.exists():
        shutil.rmtree(out)
    routes = {}
    for path, variants in sorted(site.paths.items()):
        route = {}
        for kind, data in sorted(variants.items()):
            if path == "" or path.endswith("/"):
                name = path + "index.html"
            elif len(variants) > 1:
                name = path + (".json" if kind == FHIR_JSON else ".html")
            else:
                name = path
            target = out / "files" / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
            route[kind] = name
        routes["/" + path] = route
    (out / "routes.json").write_bytes(canonical_json(routes))


# --- Serving and checking ---------------------------------------------------------------------------------------

def choose(variants, accept, query):
    """The variant a request gets: JSON for JSON in Accept or _format, else HTML; a single variant always."""
    if len(variants) == 1:
        return next(iter(variants))
    # A literal "+" is kept: FHIR clients send _format=application/fhir+json unencoded.
    fmt = urllib.parse.parse_qs((query or "").replace("+", "%2B")).get("_format", [""])[0]
    wants_json = fmt in ("json", JSON, FHIR_JSON) or any(
        t.split(";")[0].strip() in (FHIR_JSON, JSON) for t in (accept or "").split(","))
    return FHIR_JSON if wants_json and FHIR_JSON in variants else HTML


# The host's rule, which the CloudFront Function (deploy/aws/terraform/provenance-site/site.js) applies without
# routes.json: under the base, a directory's file is its index.html, a definition's is <path>.json or <path>.html as
# choose() picks, and any other path's is the path itself. host_plan refuses a build whose routes break it.
NEGOTIATED = re.compile(r"^(" + "|".join(sorted(TYPES)) + r")/[A-Za-z0-9][A-Za-z0-9._-]*$")


def host_key(path, wants_json):
    """The file the host serves for a path under the base ('' or 'keys/' or 'StructureDefinition/x')."""
    if path == "" or path.endswith("/"):
        return path + "index.html"
    if NEGOTIATED.match(path):
        return path + (".json" if wants_json else ".html")
    return path


def host_plan(folder):
    """A build's files for a host following host_key: [(file name, content type)], after checking every route,
    for every request kind, gets the file routes.json names."""
    folder = pathlib.Path(folder)
    if not (folder / "routes.json").is_file():
        raise SiteError(f"{folder} isn't a build: no routes.json (build --out DIR makes one)")
    routes = json.loads((folder / "routes.json").read_bytes())
    plan = {}
    for route_path, variants in routes.items():
        path = route_path[1:]
        if (len(variants) > 1) != bool(NEGOTIATED.match(path)) and not (path == "" or path.endswith("/")):
            raise SiteError(f"{route_path}: has {len(variants)} variants, which the host's rule doesn't give it")
        for accept, query in ((FHIR_JSON, ""), ("text/html", ""), ("*/*", ""), ("text/html", "_format=json")):
            kind = choose(variants, accept, query)
            key = host_key(path, kind == FHIR_JSON)
            if variants[kind] != key:
                raise SiteError(f"{route_path}: the host would serve {key}, routes.json names {variants[kind]}")
        for kind, name in variants.items():
            if not (folder / "files" / name).is_file():
                raise SiteError(f"{route_path}: no file {name}")
            plan[name] = kind
    return sorted(plan.items())


def serve(folder, port):
    """Serves a build as a host must, for preview and the check's tests."""
    folder = pathlib.Path(folder)

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            # Read at every request, so a new build is served whole, as a host's deploy replaces both.
            routes = json.loads((folder / "routes.json").read_bytes())
            url = urllib.parse.urlsplit(self.path)
            route = routes.get(url.path)
            kind = route and choose(route, self.headers.get("Accept"), url.query)
            file = route and folder / "files" / route[kind]
            if route is None or not file.is_file():
                self.send_error(404)
                return
            data = file.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Vary", "Accept")
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", port), Handler)
    return server


def fetch(url, accept):
    """A GET's status, content type and body; redirects followed (a permanent one is allowed, §2 item 2)."""
    request = urllib.request.Request(url, headers={"Accept": accept, "User-Agent": "provenance-site-check"})
    try:
        with urllib.request.urlopen(request, timeout=30) as reply:
            return reply.status, reply.headers.get("Content-Type", ""), reply.read()
    except urllib.error.HTTPError as error:
        return error.code, "", b""
    except (urllib.error.URLError, OSError) as error:
        return None, str(getattr(error, "reason", error)), b""


def check(site, base, at):
    """Fetches every path and variant from `at` and compares it with the build; returns the problems."""
    return check_digests({path: {kind: sha256(data) for kind, data in variants.items()}
                          for path, variants in site.paths.items()}, base, at)


def check_digests(paths, base, at):
    """Fetches every path and variant from `at` (default the base) and compares each response's SHA-256 with
    paths ({path: {content type: hex SHA-256}}, as build_digests gives); returns the problems. The scheduled check
    (deploy/aws/provenance-check.py) runs this with the deployed build's digests."""
    problems = []
    origin = (at or base).rstrip("/")
    for path, variants in sorted(paths.items()):
        for kind, digest in sorted(variants.items()):
            accept = kind.split(";")[0] if len(variants) > 1 else "*/*"
            status, ctype, body = fetch(f"{origin}/{path}", accept)
            where = f"/{path} ({accept})"
            if status != 200:
                problems.append(f"{where}: {'unreachable: ' + ctype if status is None else 'HTTP ' + str(status)}")
            elif sha256(body) != digest:
                problems.append(f"{where}: differs from the release (served {sha256(body)[:16]},"
                                f" released {digest[:16]})")
            elif ctype.split(";")[0].strip() != kind.split(";")[0]:
                problems.append(f"{where}: served as {ctype or 'no type'}")
        if FHIR_JSON in variants and len(variants) > 1:
            status, _, body = fetch(f"{origin}/{path}?_format=json", "text/html")
            if status != 200 or sha256(body) != variants[FHIR_JSON]:
                problems.append(f"/{path}?_format=json: not the definition's JSON")
    return problems


def build_digests(folder):
    """A build's paths and their variants' digests ({path: {content type: hex SHA-256}}), from its routes.json and
    files, for check_digests; refuses a folder that isn't a build."""
    folder = pathlib.Path(folder)
    if not (folder / "routes.json").is_file():
        raise SiteError(f"{folder} isn't a build: no routes.json (build --out DIR makes one)")
    routes = json.loads((folder / "routes.json").read_bytes())
    return {route[1:]: {kind: sha256((folder / "files" / name).read_bytes()) for kind, name in variants.items()}
            for route, variants in routes.items()}


# --- Recording --------------------------------------------------------------------------------------------------

def record_package(tgz, sig, folder=SITE, transformer=None, bundle=None):
    """Records a signed package, with its registry signature (bundle) if given; refuses one not recorded in the
    transformer, a bundle that isn't for it, or a version recorded differently. A recorded version without a
    bundle may be given one later (a path added, none changed); one with a bundle never gets another."""
    data = pathlib.Path(tgz).read_bytes()
    _, manifest = package_files(data)
    version = manifest.get("version", "")
    version_key(version)
    check_package(version, data, transformer or transformer_dir())
    target = pathlib.Path(folder) / "packages" / version
    name = f"{PACKAGE_NAME}-{version}.tgz"
    signature = pathlib.Path(sig).read_bytes() if sig else None
    signed = pathlib.Path(bundle).read_bytes() if bundle else None
    if signed is not None:
        check_bundle(data, signed, PACKAGE_NAME, version)
    if (target / name).exists():
        same_sig = signature is None or (target / (name + ".sig")).read_bytes() == signature
        recorded = target / (name + BUNDLE_SUFFIX)
        new_bundle = signed is not None and not recorded.exists()
        same_bundle = signed is None or new_bundle or recorded.read_bytes() == signed
        if (target / name).read_bytes() != data or not same_sig or not same_bundle:
            raise SiteError(f"package {version} is recorded already, differently: a released version never changes")
        if new_bundle:
            recorded.write_bytes(signed)
        return version, new_bundle
    target.mkdir(parents=True)
    (target / name).write_bytes(data)
    if signature is not None:
        (target / (name + ".sig")).write_bytes(signature)
    if signed is not None:
        (target / (name + BUNDLE_SUFFIX)).write_bytes(signed)
    return version, True


def write_keys(folder, keys):
    """Writes keys.json."""
    (pathlib.Path(folder) / "keys").mkdir(parents=True, exist_ok=True)
    (pathlib.Path(folder) / "keys" / "keys.json").write_bytes(canonical_json(keys))


def read_keys(folder):
    """Reads keys.json, or none."""
    index = pathlib.Path(folder) / "keys" / "keys.json"
    return json.loads(index.read_bytes()) if index.is_file() else []


def record_key(pem, since, folder=SITE):
    """Records a new active key."""
    if not DATE.match(since):
        raise SiteError("--since must be YYYY-MM-DD")
    text = pathlib.Path(pem).read_text()
    digest = sha256(pem_spki(text))
    keys = read_keys(folder)
    if any(k["sha256"] == digest for k in keys):
        raise SiteError(f"key {digest} is recorded already: a key is never reused or added twice")
    (pathlib.Path(folder) / "keys").mkdir(parents=True, exist_ok=True)
    (pathlib.Path(folder) / "keys" / f"sha256-{digest}.pem").write_text(text)
    keys.append({"sha256": digest, "purpose": PURPOSE, "status": "active",
                 "history": [{"status": "active", "since": since}]})
    write_keys(folder, keys)
    return digest


def key_status(digest, status, since, folder=SITE):
    """Moves a key's status forward."""
    keys = read_keys(folder)
    key = next((k for k in keys if k["sha256"] == digest), None)
    if key is None or status not in STATUSES[1:]:
        raise SiteError(f"no key {digest}, or {status} isn't retired or revoked")
    key["history"].append({"status": status, "since": since})
    key["status"] = status
    check_history(key)
    write_keys(folder, keys)


def write_record(path, record):
    """Writes a record once; refuses to change one."""
    path = pathlib.Path(path)
    data = canonical_json(record)
    if path.exists():
        if path.read_bytes() != data:
            raise SiteError(f"{path.name} is recorded already, differently: a published record never changes")
        return False
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return True


def record_release(version, build_, package, images, changes, notes, date, folder=SITE):
    """Records a transformer release's page; images is image-digests.txt (image@digest, one a line)."""
    digests = {}
    for line in pathlib.Path(images).read_text().split():
        name, _, digest = line.partition("@")
        if not digest.startswith("sha256:"):
            raise SiteError(f"{images}: {line!r} isn't image@sha256:<hex>")
        digests[name.rsplit("/", 1)[-1]] = digest
    record = {"version": version, "build": build_, "released": date, "fhirPackage": package,
              "images": digests, "outputChanges": changes}
    if notes:
        record["notes"] = notes
    source = Source(folder)
    check_release(record, version, source.packages)
    return write_record(pathlib.Path(folder) / "releases" / f"{version}.json", record)


def transform_jar():
    """The transformer's built jar."""
    jars = [j for j in (transformer_dir() / "transform-stage" / "target").glob("transform-stage-*.jar")
            if "-sources" not in j.name and "-javadoc" not in j.name]
    if not jars:
        raise SiteError("no transformer jar: build healthcare-data-transformer first")
    return jars[0]


def jar_build(jar=None):
    """The Device's transform-stage version, as the stage makes it (StageBuild): build.version@build.time from
    the jar's META-INF/build-info.properties."""
    import zipfile
    with zipfile.ZipFile(jar or transform_jar()) as archive:
        text = archive.read("META-INF/build-info.properties").decode("iso-8859-1")
    info = {}
    for line in text.splitlines():
        if line and not line.startswith(("#", "!")) and "=" in line:
            key, _, value = line.partition("=")
            info[key.strip()] = re.sub(r"\\(.)", r"\1", value.strip())
    return info.get("build.version", "unknown") + "@" + info.get("build.time", "unknown")


def set_statement(set_path):
    """The line set-digest prints, from the transformer's jar."""
    out = subprocess.run(["java", "-jar", str(transform_jar()), "set-digest", str(set_path)], capture_output=True)
    if out.returncode != 0:
        raise SiteError(f"set-digest refused the set: {out.stderr.decode(errors='replace').strip()}")
    return out.stdout


def verify_signature(statement, signature, pem):
    """Verifies a set's signature (cosign base64 or DER) over its statement with openssl."""
    raw = signature.strip()
    try:
        raw = base64.b64decode(raw, validate=True)
    except ValueError:
        raw = signature
    with tempfile.TemporaryDirectory() as work:
        work = pathlib.Path(work)
        (work / "s").write_bytes(statement)
        (work / "sig").write_bytes(raw)
        (work / "k.pem").write_bytes(pem)
        text = subprocess.run(["openssl", "pkey", "-pubin", "-in", str(work / "k.pem"), "-noout", "-text_pub"],
                              capture_output=True).stdout.decode(errors="replace")
        if text.startswith("ED25519"):
            command = ["openssl", "pkeyutl", "-verify", "-pubin", "-inkey", str(work / "k.pem"), "-rawin",
                       "-in", str(work / "s"), "-sigfile", str(work / "sig")]
        else:
            command = ["openssl", "dgst", "-sha256", "-verify", str(work / "k.pem"), "-signature",
                       str(work / "sig"), str(work / "s")]
        return subprocess.run(command, capture_output=True).returncode == 0


# --- The FHIR package registry's package signature ---------------------------------------------------------------

def purl(name, version):
    """A package version's npm package URL, as the statement's subject names it."""
    return "pkg:npm/" + (("%40" + name[1:]) if name.startswith("@") else name) + "@" + version


def pae(payload_type, payload):
    """The DSSE pre-authentication encoding of a payload: the bytes the signature is over."""
    kind = payload_type.encode("utf-8")
    return b"DSSEv1 %d %s %d " % (len(kind), kind, len(payload)) + payload


def key_id(spki):
    """A public key's id as the registry and npm write it: SHA256: and the base64 sha256 of its SPKI DER."""
    return "SHA256:" + base64.b64encode(hashlib.sha256(spki).digest()).decode("ascii")


def feed_key(pem_text, expires=None):
    """A key as package-feeds.json lists it for a feed."""
    spki = pem_spki(pem_text)
    return {"keyid": key_id(spki), "key": base64.b64encode(spki).decode("ascii"), "expires": expires}


def package_statement(tgz_bytes, tool=None, signed_at=None):
    """The in-toto statement a package's registry signature is over (compact JSON, as the IG Publisher writes it),
    naming the package by its own package.json and its bytes by their sha512."""
    _, manifest = package_files(tgz_bytes)
    name, version = manifest.get("name", ""), manifest.get("version", "")
    if not name or not version:
        raise SiteError("the package's package.json has no name or version")
    predicate = {"tool": tool} if tool else {}
    predicate["signedAt"] = signed_at or datetime.datetime.now(datetime.timezone.utc).isoformat(
        timespec="milliseconds").replace("+00:00", "Z")
    statement = {"_type": IN_TOTO_STATEMENT,
                 "subject": [{"name": purl(name, version),
                              "digest": {"sha512": hashlib.sha512(tgz_bytes).hexdigest()}}],
                 "predicateType": PACKAGE_SIGNATURE_PREDICATE, "predicate": predicate}
    return json.dumps(statement, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def package_bundle(statement, signature, pem_text):
    """The Sigstore bundle of a statement and the signature over its pre-authentication encoding (cosign's base64
    or DER), naming the key by its id; refuses a signature that the key doesn't verify."""
    raw = signature.strip()
    try:
        raw = base64.b64decode(raw, validate=True)
    except ValueError:
        raw = signature
    if not verify_signature(pae(IN_TOTO_PAYLOAD, statement), base64.b64encode(raw), pem_text.encode("ascii")):
        raise SiteError("the signature isn't the key's over this statement's encoding")
    kid = key_id(pem_spki(pem_text))
    bundle = {"mediaType": BUNDLE_MEDIA_TYPE,
              "verificationMaterial": {"publicKey": {"hint": kid}, "tlogEntries": []},
              "dsseEnvelope": {"payload": base64.b64encode(statement).decode("ascii"),
                               "payloadType": IN_TOTO_PAYLOAD,
                               "signatures": [{"sig": base64.b64encode(raw).decode("ascii"), "keyid": kid}]}}
    return (json.dumps(bundle, indent=2, ensure_ascii=False) + "\n").encode("utf-8")


def check_bundle(tgz_bytes, bundle_bytes, name, version, keys=None, published=None):
    """Checks a package's registry signature as the registry does (FHIRsmith's verifyPackageSignature): with keys
    (package-feeds.json's [{keyid, key, expires}]), its signature too, and returns the key id that verified it;
    without, only that it is a bundle whose statement names this package and these bytes. Raises SiteError."""
    try:
        bundle = json.loads(bundle_bytes)
    except ValueError:
        raise SiteError("the signature file is not JSON") from None
    if not isinstance(bundle, dict) or not str(bundle.get("mediaType", "")).startswith(
            "application/vnd.dev.sigstore.bundle"):
        raise SiteError("not a Sigstore bundle")
    envelope = bundle.get("dsseEnvelope") or {}
    if envelope.get("payloadType") != IN_TOTO_PAYLOAD or not isinstance(envelope.get("payload"), str):
        raise SiteError("the bundle has no in-toto DSSE envelope")
    payload = base64.b64decode(envelope["payload"])
    signed_by = None
    if keys is not None:
        hint = ((bundle.get("verificationMaterial") or {}).get("publicKey") or {}).get("hint")
        tried = []
        for sig in envelope.get("signatures") or []:
            kid = sig.get("keyid") or hint
            tried.append(str(kid))
            key = next((k for k in keys if k["keyid"] == kid), None)
            if key is None or not isinstance(sig.get("sig"), str):
                continue
            if key.get("expires") and published and not published < key["expires"]:
                continue
            pem = ("-----BEGIN PUBLIC KEY-----\n" + key["key"] + "\n-----END PUBLIC KEY-----\n").encode("ascii")
            if verify_signature(pae(IN_TOTO_PAYLOAD, payload), sig["sig"].encode("ascii"), pem):
                signed_by = kid
                break
        if signed_by is None:
            raise SiteError("the bundle has no signatures" if not tried else
                            f"no signature verifies against a key this feed lists (signed by {', '.join(tried)})")
    try:
        statement = json.loads(payload)
    except ValueError:
        raise SiteError("the signed payload is not JSON") from None
    if statement.get("_type") != IN_TOTO_STATEMENT:
        raise SiteError(f"the signed payload is not an in-toto v1 statement (_type is {statement.get('_type')})")
    if statement.get("predicateType") != PACKAGE_SIGNATURE_PREDICATE:
        raise SiteError("the signed statement is not a FHIR package signature")
    expected = purl(name, version)
    named = [s for s in statement.get("subject") or [] if isinstance(s, dict) and s.get("name") == expected]
    if not named:
        raise SiteError(f"the signature is not for {expected}")
    digest = hashlib.sha512(tgz_bytes).hexdigest()
    if not any(str((s.get("digest") or {}).get("sha512", "")).lower() == digest for s in named):
        raise SiteError("the signature is for different content: the package's sha512 doesn't match")
    return signed_by


def record_set(set_path, signature, signer, changes, date, folder=SITE, statement=None):
    """Records a standards set version's page, after checking its signature with a published key."""
    source = Source(folder)
    if signer not in source.key_pems:
        raise SiteError(f"key {signer} isn't published: record it first (record-key)")
    if [k for k in source.keys if k["sha256"] == signer][0]["status"] != "active":
        raise SiteError(f"key {signer} isn't active: a set is signed with an active key")
    statement = statement if statement is not None else set_statement(set_path)
    if not verify_signature(statement, pathlib.Path(signature).read_bytes(), source.key_pems[signer]):
        raise SiteError("the set's signature doesn't verify with that key")
    digest, _, named = statement.decode().strip().partition("  ")
    name, _, version = named.partition("@")
    with tarfile.open(set_path, "r:gz") as archive:
        manifest = json.loads(archive.extractfile("wstl-set.json").read())
    record = {"name": name, "version": version, "digest": digest, "signerKeyDigest": signer,
              "reads": manifest.get("reads", []), "makes": manifest.get("makes", {}),
              "sourceFormat": manifest.get("sourceFormat"), "provenanceProfile": manifest.get("provenanceProfile"),
              "released": date, "changes": changes}
    check_set(record, name, version, set(source.key_pems))
    if not SAFE.match(name) or not SAFE.match(version):
        raise SiteError(f"{name}@{version}: a set's name and version must be path-safe")
    return name, version, write_record(pathlib.Path(folder) / "sets" / name / f"{version}.json", record)


def set_status(statement, signer, folder=SITE):
    """Whether a release may sign a set, given its statement (set-digest's line), with the key given: the key must
    be published and active, and a set version recorded already must be this content, signed by this key (a set
    version is signed by one key for good; a new key means a new version, PROVENANCE-RUNBOOKS.md R2). Returns
    (name, version, recorded); raises SiteError if not."""
    digest, _, named = statement.decode().strip().partition("  ")
    name, _, version = named.partition("@")
    if not HEX.match(digest) or not name or not version or not SAFE.match(name) or not SAFE.match(version):
        raise SiteError("the statement isn't set-digest's line, <hex>  <name>@<version>")
    keys = {k["sha256"]: k for k in read_keys(folder)}
    if signer not in keys:
        raise SiteError(f"key {signer} isn't published: record it first (PROVENANCE-RUNBOOKS.md R2.1)")
    if keys[signer]["status"] != "active":
        raise SiteError(f"key {signer} is {keys[signer]['status']}: sets are signed with an active key")
    path = pathlib.Path(folder) / "sets" / name / f"{version}.json"
    if not path.is_file():
        return name, version, False
    record = json.loads(path.read_bytes())
    if record.get("digest") != digest:
        raise SiteError(f"{name}@{version} is recorded with other content: raise the set's version")
    if record.get("signerKeyDigest") != signer:
        raise SiteError(f"{name}@{version} is recorded as signed by key {record.get('signerKeyDigest')}: a set"
                        " version is never signed again by another key; raise the set's version")
    return name, version, True


# --- Commands ---------------------------------------------------------------------------------------------------

def main(argv=None):
    """Runs one command; exits 1 on a refusal or a failed check."""
    today = datetime.date.today().isoformat()
    parser = argparse.ArgumentParser(description="Builds and checks the hosted provenance content.")
    parser.add_argument("--source", default=str(SITE), help="the site's source (default provenance-site/)")
    commands = parser.add_subparsers(dest="command", required=True)
    c = commands.add_parser("record-package")
    c.add_argument("tgz")
    c.add_argument("--sig")
    c.add_argument("--bundle", help="its registry signature, <package>.tgz.sigstore.json")
    c = commands.add_parser("record-key")
    c.add_argument("pem")
    c.add_argument("--since", required=True)
    c = commands.add_parser("key-status")
    c.add_argument("sha256")
    c.add_argument("status", choices=STATUSES[1:])
    c.add_argument("--since", required=True)
    c = commands.add_parser("record-release")
    c.add_argument("version")
    c.add_argument("--build", help="the Device's version (default: read from the transformer's built jar)")
    c.add_argument("--package", required=True)
    c.add_argument("--images", required=True)
    c.add_argument("--changes", required=True)
    c.add_argument("--notes")
    c.add_argument("--date", default=today)
    c = commands.add_parser("record-set")
    c.add_argument("set")
    c.add_argument("--signature", required=True)
    c.add_argument("--signer", required=True)
    c.add_argument("--changes", required=True)
    c.add_argument("--date", default=today)
    c = commands.add_parser("set-status")
    c.add_argument("statement")
    c.add_argument("--signer", required=True)
    c = commands.add_parser("build")
    c.add_argument("--out", required=True)
    c.add_argument("--publish", action="store_true", help="record this build as published (published.json)")
    c = commands.add_parser("serve")
    c.add_argument("folder")
    c.add_argument("--port", type=int, default=8123)
    c = commands.add_parser("host-plan")
    c.add_argument("folder")
    c = commands.add_parser("digests")
    c.add_argument("folder")
    c = commands.add_parser("check")
    c.add_argument("--at", help="fetch from this address instead of the canonical base")
    c = commands.add_parser("package-statement")
    c.add_argument("tgz")
    c.add_argument("--out", required=True, help="the statement; FILE.pae, beside it, is what to sign")
    c.add_argument("--tool", help="what signed it, for the statement's predicate")
    c = commands.add_parser("package-bundle")
    c.add_argument("statement")
    c.add_argument("--sig", required=True, help="the signature over STATEMENT.pae (cosign's base64, or DER)")
    c.add_argument("--pub", required=True, help="the signing key's public key (PEM)")
    c.add_argument("--out", required=True)
    c = commands.add_parser("package-verify")
    c.add_argument("tgz")
    c.add_argument("bundle")
    c.add_argument("--pub", required=True, help="the key the feed lists (PEM)")
    c = commands.add_parser("feed-signing")
    c.add_argument("pem", nargs="+")
    c.add_argument("--required", action="store_true", help="the registry refuses an unsigned package")
    args = parser.parse_args(argv)
    folder = pathlib.Path(args.source)
    try:
        if args.command == "record-package":
            version, added = record_package(args.tgz, args.sig, folder, bundle=args.bundle)
            print(f"package {version} {'recorded' if added else 'already recorded, the same'}")
        elif args.command == "package-statement":
            statement = package_statement(pathlib.Path(args.tgz).read_bytes(), args.tool)
            pathlib.Path(args.out).write_bytes(statement)
            pathlib.Path(args.out + ".pae").write_bytes(pae(IN_TOTO_PAYLOAD, statement))
            print(f"statement {args.out}; sign {args.out}.pae")
        elif args.command == "package-bundle":
            bundle = package_bundle(pathlib.Path(args.statement).read_bytes(), pathlib.Path(args.sig).read_bytes(),
                                    pathlib.Path(args.pub).read_text())
            pathlib.Path(args.out).write_bytes(bundle)
            print(f"bundle {args.out}, signed by {key_id(pem_spki(pathlib.Path(args.pub).read_text()))}")
        elif args.command == "package-verify":
            data = pathlib.Path(args.tgz).read_bytes()
            _, manifest = package_files(data)
            kid = check_bundle(data, pathlib.Path(args.bundle).read_bytes(), manifest.get("name", ""),
                               manifest.get("version", ""), [feed_key(pathlib.Path(args.pub).read_text())])
            print(f"valid ({kid}): {purl(manifest.get('name', ''), manifest.get('version', ''))}")
        elif args.command == "feed-signing":
            print(json.dumps({"required": args.required,
                              "keys": [feed_key(pathlib.Path(p).read_text()) for p in args.pem]}, indent=2))
        elif args.command == "record-key":
            print(f"key {record_key(args.pem, args.since, folder)} recorded, active from {args.since}")
        elif args.command == "key-status":
            key_status(args.sha256, args.status, args.since, folder)
            print(f"key {args.sha256} {args.status} from {args.since}")
        elif args.command == "record-release":
            added = record_release(args.version, args.build or jar_build(), args.package, args.images, args.changes, args.notes,
                                   args.date, folder)
            print(f"release {args.version} {'recorded' if added else 'already recorded, the same'}")
        elif args.command == "record-set":
            name, version, added = record_set(args.set, args.signature, args.signer, args.changes, args.date, folder)
            print(f"set {name}@{version} {'recorded' if added else 'already recorded, the same'}")
        elif args.command == "host-plan":
            for name, kind in host_plan(args.folder):
                print(f"{name}\t{kind}")
        elif args.command == "digests":
            sys.stdout.write(canonical_json({"paths": build_digests(args.folder)}).decode("utf-8"))
        elif args.command == "set-status":
            name, version, recorded = set_status(pathlib.Path(args.statement).read_bytes(), args.signer, folder)
            print(f"set {name}@{version} {'recorded, the same content and signer' if recorded else 'not recorded'}")
        elif args.command == "build":
            source = Source(folder)
            site = build(source)
            published = folder / "published.json"
            if published.is_file():
                check_published(site, json.loads(published.read_bytes()))
            write(site, args.out)
            if args.publish:
                published.write_bytes(canonical_json(site.manifest()))
            print(f"{len(site.paths)} paths under {source.base}, package {source.current} current"
                  f"{'; recorded as published' if args.publish else ''}")
        elif args.command == "serve":
            server = serve(args.folder, args.port)
            print(f"serving {args.folder} at http://127.0.0.1:{args.port}/")
            server.serve_forever()
        elif args.command == "check":
            source = Source(folder)
            site = build(source)
            problems = check(site, source.base, args.at)
            variants = sum(len(v) for v in site.paths.values())
            for problem in problems:
                print(f"FAILED {problem}")
            print(f"{variants} responses checked at {args.at or source.base}: "
                  + (f"{len(problems)} problems, an incident (PROVENANCE-MAINTENANCE.md §2 item 3)" if problems
                     else "all as released"))
            return 1 if problems else 0
    except SiteError as refusal:
        print(f"refused: {refusal}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
