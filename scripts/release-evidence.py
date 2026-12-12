#!/usr/bin/env python3
"""Writes a release's chain-of-custody evidence (docs/security/CHAIN-OF-CUSTODY.md): its build provenance and its
VEX, which sign-release.sh attests with the release key beside each artifact's signature and SBOM.

  release-evidence.py check-clean --repo NAME=DIR ...
  release-evidence.py provenance --out FILE --repo NAME=DIR ... --base-images FILE --tool NAME=REF ...
                      --param NAME=VALUE ... --started TIME [--script FILE] [--source-base URI]
  release-evidence.py vex --accepted FILE --sboms DIR --images FILE --tarballs DIR --release ID --out DIR

check-clean exits 1, naming each repository with uncommitted changes or untracked files: a release is built from
committed source only, so that the provenance's commits are what was built.

provenance writes a SLSA v1 provenance predicate (https://slsa.dev/provenance/v1): what was built from (each
repository's commit, whether its tree was clean, and its tags there; the pinned base images by digest), with what
(the builder, sign-release.sh's own SHA-256, the Maven wrapper's and the JDK's versions, the tool images) and how
(the release's parameters, never a secret). The builder is the vendor's workstation, so it is SLSA Build level 1:
provenance exists and is signed, but the builder is not a hosted, isolated one, and nothing outside the release
vouches for it. The production pipeline's builder makes level 3 provenance in the same format, under its own
builder ID (KNOWN-GAPS.md §3). cosign puts each artifact's digest in the statement's subject.

vex writes OpenVEX 0.2.0 documents (https://github.com/openvex/spec) from the vulnerabilities the release accepts
(docker/vuln-accepted.yaml): each acceptance becomes a not_affected statement, its reason the impact statement, for
each product whose SBOM holds the package (and version, if the acceptance names one), the package as a
subcomponent by its purl. One document per image (<name>-<version>.vex.json, attested to the image) and one for the
release (vex.json, every product, tarballs by name and SHA-256). An acceptance that matches no SBOM is reported:
it is out of date, and should be removed.
"""

import argparse
import datetime
import glob
import hashlib
import json
import os
import re
import subprocess
import sys
import uuid

BUILD_TYPE = "https://www.smiledigitalhealth.com/sdh/build-types/sign-release/v1"
BUILDER_ID = "https://www.smiledigitalhealth.com/sdh/builders/workstation/v1"
VEX_AUTHOR = "Smile Digital Health Inc."


def git(directory, *args):
    """A git command's output in a repository, stripped."""
    return subprocess.run(["git", "-C", directory, *args], check=True, capture_output=True,
                          text=True).stdout.strip()


def pairs(values, what):
    """NAME=VALUE arguments as an ordered dictionary."""
    result = {}
    for value in values or []:
        if "=" not in value:
            sys.exit(f"--{what} must be NAME=VALUE: {value}")
        name, rest = value.split("=", 1)
        result[name] = rest
    return result


def sha256(path):
    """A file's SHA-256, as hex."""
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def check_clean(args):
    """Exits 1 if any repository has uncommitted changes or untracked files."""
    dirty = []
    for name, directory in pairs(args.repo, "repo").items():
        status = git(directory, "status", "--porcelain")
        if status:
            dirty.append(f"{name} ({directory}): {len(status.splitlines())} uncommitted or untracked")
    if dirty:
        for line in dirty:
            print(f"   {line}", file=sys.stderr)
        sys.exit("A release is built from committed source only: commit, or remove, what is listed")


def jdk_version():
    """The JDK's version, as `java -version` gives it."""
    out = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr
    match = re.search(r'version "([^"]+)"', out)
    return match.group(1) if match else "unknown"


def maven_version(directory):
    """The Maven version a repository's wrapper uses, from its distributionUrl."""
    path = os.path.join(directory, ".mvn", "wrapper", "maven-wrapper.properties")
    if not os.path.isfile(path):
        return None
    match = re.search(r"apache-maven-([0-9.]+)-bin", open(path, encoding="utf-8").read())
    return match.group(1) if match else None


def provenance(args):
    """Writes the release's SLSA v1 provenance predicate."""
    dependencies = []
    repositories = {}
    for name, directory in pairs(args.repo, "repo").items():
        commit = git(directory, "rev-parse", "HEAD")
        # Named as the vendor publishes its source (--source-base), never by a remote's URL, which may name a person.
        uri = f"{args.source_base.rstrip('/')}/{os.path.basename(os.path.abspath(directory))}"
        tags = [tag for tag in git(directory, "tag", "--points-at", "HEAD").splitlines() if tag]
        clean = not git(directory, "status", "--porcelain")
        dependencies.append({"uri": uri,
                             "digest": {"gitCommit": commit}, "name": name,
                             "annotations": {"clean": clean, "tags": tags}})
        repositories[name] = {"commit": commit, "clean": clean, "maven": maven_version(directory)}
    for line in open(args.base_images, encoding="utf-8"):
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, ref = line.split("=", 1)
        image, _, digest = ref.partition("@sha256:")
        dependencies.append({"uri": f"pkg:docker/{image}", "digest": {"sha256": digest}, "name": name})
    for name, ref in pairs(args.tool, "tool").items():
        dependencies.append({"uri": f"pkg:docker/{ref}", "name": name})
    script = args.script or os.path.join(os.path.dirname(os.path.abspath(__file__)), "sign-release.sh")
    predicate = {
        "buildDefinition": {
            "buildType": BUILD_TYPE,
            "externalParameters": pairs(args.param, "param"),
            "internalParameters": {"repositories": repositories, "jdk": jdk_version()},
            "resolvedDependencies": dependencies,
        },
        "runDetails": {
            "builder": {"id": BUILDER_ID, "version": {"sign-release.sh": sha256(script)}},
            "metadata": {
                "invocationId": f"urn:uuid:{uuid.uuid4()}",
                "startedOn": args.started,
                "finishedOn": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            },
        },
    }
    with open(args.out, "w", encoding="utf-8") as out:
        json.dump(predicate, out, indent=2, sort_keys=True)
        out.write("\n")
    print(f"   provenance: {len(dependencies)} inputs, builder {BUILDER_ID} (SLSA Build level 1)")


def accepted(path):
    """The acceptances in docker/vuln-accepted.yaml: (vulnerability, package name, version or None, reason)."""
    import yaml
    document = yaml.safe_load(open(path, encoding="utf-8")) or {}
    result = []
    for entry in document.get("ignore") or []:
        package = entry.get("package") or {}
        if not entry.get("vulnerability") or not package.get("name"):
            sys.exit(f"{path}: every acceptance names a vulnerability and a package: {entry}")
        result.append((entry["vulnerability"], package["name"], package.get("version"),
                       " ".join(str(entry.get("reason", "")).split())))
    return result


def components(sbom):
    """An SBOM's components as (name, version, purl), nested ones included."""
    found = []

    def walk(items):
        for item in items or []:
            found.append((item.get("name"), item.get("version"), item.get("purl")))
            walk(item.get("components"))

    walk(json.load(open(sbom, encoding="utf-8")).get("components"))
    return found


def vex(args):
    """Writes the release's OpenVEX documents."""
    acceptances = accepted(args.accepted)
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    products = []   # (file name stem, product dict, SBOM path)
    for ref in open(args.images, encoding="utf-8").read().split():
        name = ref.rsplit("/", 1)[-1].split("@", 1)[0]
        # <name>-<version>-image.cdx.json, the version starting with a digit: split-stage's isn't
        # split-stage-service's.
        matches = [m for m in glob.glob(os.path.join(args.sboms, f"{name}-*-image.cdx.json"))
                   if re.fullmatch(rf"{re.escape(name)}-\d.*-image\.cdx\.json", os.path.basename(m))]
        if len(matches) != 1:
            sys.exit(f"No single image SBOM for {ref}: {matches}")
        repository, digest = ref.split("@sha256:")
        stem = os.path.basename(matches[0])[:-len("-image.cdx.json")]
        products.append((stem, {"@id": f"pkg:oci/{name}@sha256%3A{digest}"
                                       f"?repository_url={repository.rsplit('/', 1)[0]}",
                                "hashes": {"sha-256": digest}}, matches[0]))
    for sbom in sorted(glob.glob(os.path.join(args.sboms, "*-jar.cdx.json"))):
        stem = os.path.basename(sbom)[:-len("-jar.cdx.json")]
        tarball = os.path.join(args.tarballs, f"{stem}-dist.tar.gz")
        if os.path.isfile(tarball):
            products.append((None, {"@id": f"pkg:generic/{os.path.basename(tarball)}",
                                    "hashes": {"sha-256": sha256(tarball)}}, sbom))

    statements = {}   # stem or None -> statements
    used = set()
    for vulnerability, package, version, reason in acceptances:
        for stem, product, sbom in products:
            hits = sorted({purl for name, v, purl in components(sbom)
                           if name == package and (version is None or v == version) and purl})
            if not hits:
                continue
            used.add((vulnerability, package, version))
            statement = {
                "vulnerability": {"name": vulnerability},
                "products": [dict(product, subcomponents=[{"@id": purl} for purl in hits])],
                "status": "not_affected",
                "impact_statement": reason,
            }
            statements.setdefault(stem, []).append(statement)
            statements.setdefault("*", []).append(statement)

    def document(identity, items):
        return {"@context": "https://openvex.dev/ns/v0.2.0", "@id": identity, "author": VEX_AUTHOR,
                "timestamp": now, "version": 1, "statements": items}

    os.makedirs(args.out, exist_ok=True)
    for stem, _product, _sbom in products:
        if stem is None:
            continue
        path = os.path.join(args.out, f"{stem}.vex.json")
        with open(path, "w", encoding="utf-8") as out:
            json.dump(document(f"https://www.smiledigitalhealth.com/sdh/vex/{args.release}/{stem}",
                               statements.get(stem, [])), out, indent=2)
            out.write("\n")
    with open(os.path.join(args.out, "vex.json"), "w", encoding="utf-8") as out:
        json.dump(document(f"https://www.smiledigitalhealth.com/sdh/vex/{args.release}",
                           statements.get("*", [])), out, indent=2)
        out.write("\n")
    stale = [a for a in acceptances if (a[0], a[1], a[2]) not in used]
    print(f"   VEX: {len(acceptances) - len(stale)} acceptance(s) in {len(statements.get('*', []))} statement(s)")
    for vulnerability, package, version, _reason in stale:
        print(f"   Warning: {vulnerability} for {package} {version or ''} matches no SBOM: remove it from "
              f"{os.path.basename(args.accepted)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    clean = commands.add_parser("check-clean")
    clean.add_argument("--repo", action="append", required=True)
    prov = commands.add_parser("provenance")
    prov.add_argument("--out", required=True)
    prov.add_argument("--repo", action="append", required=True)
    prov.add_argument("--base-images", required=True)
    prov.add_argument("--tool", action="append")
    prov.add_argument("--param", action="append")
    prov.add_argument("--started", required=True)
    prov.add_argument("--script")
    prov.add_argument("--source-base", default="git+https://source.smiledigitalhealth.com/sdh",
                      help="where the vendor's repositories are named from (SDH_SOURCE_BASE)")
    vx = commands.add_parser("vex")
    vx.add_argument("--accepted", required=True)
    vx.add_argument("--sboms", required=True)
    vx.add_argument("--images", required=True)
    vx.add_argument("--tarballs", required=True)
    vx.add_argument("--release", required=True)
    vx.add_argument("--out", required=True)
    args = parser.parse_args()
    {"check-clean": check_clean, "provenance": provenance, "vex": vex}[args.command](args)


if __name__ == "__main__":
    main()
