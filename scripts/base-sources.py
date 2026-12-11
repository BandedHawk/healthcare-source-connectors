#!/usr/bin/env python3
"""Builds the source archive of a customer image's base (DESIGN.md §14.2, "Source of the base image").

The customer images redistribute GPL and LGPL binaries from their base: the Temurin Java runtime (GPL-2.0 with the
Classpath Exception), glibc and libxcrypt (LGPL-2.1+) and the GCC runtime (GPL-3.0+ with its Runtime Library
Exception), among the Debian packages /app/legal/os-packages.txt lists. Their licenses want the corresponding source
available to whoever receives them. This makes it, for exactly the packages and versions the image holds:

  base-sources.py OS-PACKAGES.TXT --base IMAGE@sha256:DIGEST --out DIR

- each Debian source package, at the source version os-packages.txt names, from snapshot.debian.org: every file of
  it (the .dsc, the upstream tarballs, the Debian changes), each checked against the hash snapshot gives and against
  the checksums its .dsc lists;
- the Java runtime's source, as Adoptium publishes it for that exact build (OpenJDK<n>U-jdk-sources_<v>_<b>.tar.gz
  from adoptium/temurin<n>-binaries), checked against Adoptium's SHA-256, with Adoptium's signature beside it.

With SDH_DEBIAN_KEYRING (keyrings holding the uploaders' keys, separated by colons) each .dsc's OpenPGP signature is
checked with gpgv, and with SDH_ADOPTIUM_KEYRING (Adoptium's public key) the JDK source's. Debian's keys come from
the debian-keyring package (debian-keyring.gpg and debian-maintainers.gpg): its current release, and an older one
for a package uploaded with a key since retired (fonts-dejavu 2.37-8, from 2023, needs the 2023 release's).
SDH_SOURCES_REQUIRE_SIGNATURES=1 refuses to build without both; sign-release.sh sets it for a release.

It writes DIR/sdh-base-sources-<first 12 hex digits of the base's digest>.tar, uncompressed (the sources are
compressed already) and the same bytes each time for the same base: names sorted, times, owners and modes fixed.
Inside, sdh-base-sources-<id>/: README.txt, os-packages.txt as given, MANIFEST.txt (each file's SHA-256, path and
where it came from, and whether its signature was checked), debian/<source>_<version>/ and temurin/. Downloads are
kept by hash in SDH_SOURCES_CACHE (default ~/.cache/sdh-base-sources), so a release whose base hasn't changed
fetches nothing. Exits 1, naming the package, if any source can't be found or doesn't match.
"""

import argparse
import hashlib
import io
import json
import os
import re
import subprocess
import sys
import tarfile
import time
import urllib.error
import urllib.parse
import urllib.request

SNAPSHOT = "https://snapshot.debian.org"
ADOPTIUM = "https://github.com/adoptium/temurin{feature}-binaries/releases/download/jdk-{version}%2B{build}"
USER_AGENT = "sdh-base-sources/1"


def fetch(url, attempts=4):
    """The body at a URL, retried with a growing pause: snapshot.debian.org limits its rate."""
    for attempt in range(attempts):
        try:
            request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(request, timeout=300) as response:
                return response.read()
        except urllib.error.HTTPError as error:
            if error.code == 404 or attempt == attempts - 1:
                raise
        except (urllib.error.URLError, TimeoutError):
            if attempt == attempts - 1:
                raise
        time.sleep(5 * (attempt + 1))
    raise AssertionError("unreachable")


def exists(url):
    """Whether a URL answers a HEAD request with success."""
    request = urllib.request.Request(url, method="HEAD", headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=60):
            return True
    except urllib.error.HTTPError:
        return False


class Cache:
    """Downloads kept by their SHA-256, each checked once against the hash its source gives."""

    def __init__(self, directory):
        self.directory = directory
        os.makedirs(directory, exist_ok=True)

    def get(self, url, algorithm, expected):
        """The cached file for a URL whose content has the given digest, fetched if not yet held."""
        marker = os.path.join(self.directory, f"{algorithm}-{expected}")
        if os.path.isfile(marker):
            return marker
        body = fetch(url)
        actual = hashlib.new(algorithm, body).hexdigest()
        if actual != expected:
            raise ValueError(f"{url}: {algorithm} {actual}, expected {expected}")
        partial = marker + ".partial"
        with open(partial, "wb") as out:
            out.write(body)
        os.replace(partial, marker)
        return marker


def sha256(path):
    """A file's SHA-256, as hex."""
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def gpgv(keyrings, signature, data=None):
    """Whether gpgv accepts a signature (detached when data is given) with any of the keyrings, given as one path or
    several separated by colons."""
    command = ["gpgv"]
    for keyring in keyrings.split(":"):
        command += ["--keyring", os.path.abspath(keyring)]
    command += [signature] + ([data] if data else [])
    return subprocess.run(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0


def debian_source(cache, source, version, keyring):
    """A Debian source package's files from snapshot.debian.org, as (name, cached path, origin), and whether its .dsc
    signature was checked. Every file is checked against snapshot's SHA-1 and the .dsc's SHA-256 list."""
    listing_url = (f"{SNAPSHOT}/mr/package/{urllib.parse.quote(source, safe='')}/"
                   f"{urllib.parse.quote(version, safe='')}/srcfiles?fileinfo=1")
    try:
        listing = json.loads(fetch(listing_url))
    except urllib.error.HTTPError as error:
        raise ValueError(f"{source} {version}: not on snapshot.debian.org ({error.code})")
    files = {}
    for entry in listing["result"]:
        info = listing["fileinfo"][entry["hash"]][0]
        name = info["name"]
        path = cache.get(f"{SNAPSHOT}/file/{entry['hash']}", "sha1", entry["hash"])
        files[name] = (path, f"{SNAPSHOT}/archive/{info['archive_name']}/{info['first_seen']}{info['path']}/{name}")
    unversioned = version.split(":", 1)[-1]
    dsc_name = f"{source}_{unversioned}.dsc"
    if dsc_name not in files:
        raise ValueError(f"{source} {version}: no {dsc_name} among {sorted(files)}")
    dsc = open(files[dsc_name][0], encoding="utf-8", errors="replace").read()
    if not re.search(rf"(?m)^Source: {re.escape(source)}$", dsc) \
            or not re.search(rf"(?m)^Version: {re.escape(version)}$", dsc):
        raise ValueError(f"{dsc_name} doesn't name {source} {version}")
    listed = re.search(r"(?m)^Checksums-Sha256:\n((?: [^\n]+\n)+)", dsc)
    if not listed:
        raise ValueError(f"{dsc_name} lists no SHA-256 checksums")
    wanted = {dsc_name}
    for line in listed.group(1).splitlines():
        digest, _size, name = line.split()
        wanted.add(name)
        if name not in files:
            raise ValueError(f"{source} {version}: {name}, which {dsc_name} lists, isn't on snapshot.debian.org")
        if sha256(files[name][0]) != digest:
            raise ValueError(f"{source} {version}: {name} doesn't match {dsc_name}")
    signed = False
    if keyring:
        if not gpgv(keyring, files[dsc_name][0]):
            raise ValueError(f"{dsc_name}: its signature isn't by a key in SDH_DEBIAN_KEYRING")
        signed = True
    return [(name, files[name][0], files[name][1]) for name in sorted(wanted)], signed


def temurin_source(cache, package_version, keyring):
    """The Java runtime's source as Adoptium publishes it for a temurin-<n>-jre package version (such as
    25.0.5.1.0+2-0), as (name, cached path, origin), and whether its signature was checked."""
    upstream = package_version.rsplit("-", 1)[0]
    numbers, build = upstream.split("+", 1)
    feature = numbers.split(".")[0]
    # The package version pads the JDK's to five numbers: 25.0.5.1.0 is 25.0.5.1, 25.0.5.0.0 is 25.0.5.
    candidates = [numbers]
    while candidates[-1].endswith(".0") and candidates[-1].count(".") > 0:
        candidates.append(candidates[-1][:-2])
    for version in candidates:
        base = ADOPTIUM.format(feature=feature, version=version, build=build)
        name = f"OpenJDK{feature}U-jdk-sources_{version}_{build}.tar.gz"
        if exists(f"{base}/{name}"):
            break
    else:
        raise ValueError(f"temurin {package_version}: no Adoptium source release for {candidates}")
    expected = fetch(f"{base}/{name}.sha256.txt").decode().split()[0]
    path = cache.get(f"{base}/{name}", "sha256", expected)
    signature = fetch(f"{base}/{name}.sig")
    sig_path = os.path.join(cache.directory, f"sha256-{hashlib.sha256(signature).hexdigest()}")
    with open(sig_path, "wb") as out:
        out.write(signature)
    signed = False
    if keyring:
        if not gpgv(keyring, sig_path, path):
            raise ValueError(f"{name}: its signature isn't by a key in SDH_ADOPTIUM_KEYRING")
        signed = True
    return [(name, path, f"{base}/{name}"), (name + ".sig", sig_path, f"{base}/{name}.sig")], signed


README = """Source code of the operating system packages in Smile Digital Health's customer images
=====================================================================================

The customer images of Smile Digital Health Inc.'s healthcare data pipeline are built on the base image

  {base}

which holds the operating system packages listed in os-packages.txt (as each image's /app/legal/os-packages.txt
lists them): the Temurin Java runtime, glibc, the GCC runtime libraries and others. Several are licensed under the
GNU General Public License or the GNU Lesser General Public License, which require their source code to be available
to whoever receives them. This archive is that source, for exactly the versions in the images:

- debian/<source>_<version>/: each Debian source package the image's packages were built from, as Debian published
  it (the .dsc, the upstream tarballs and Debian's changes; unpack with `dpkg-source -x <name>.dsc`), from
  snapshot.debian.org;
- temurin/: the source of the Temurin Java runtime, as Adoptium publishes it for that exact build, with Adoptium's
  signature.

Each package's license terms are in its source (debian/copyright, in Debian's changes) and, in the image, in the
copyright file os-packages.txt names. MANIFEST.txt gives every file's SHA-256 and where it came from.

The archive is signed with the same key as the release it accompanies.
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("os_packages", help="an image's /app/legal/os-packages.txt")
    parser.add_argument("--base", required=True, help="the base image, by digest (name@sha256:<hex>)")
    parser.add_argument("--out", required=True, help="the folder the archive is written to")
    args = parser.parse_args()

    match = re.search(r"@sha256:([0-9a-f]{64})$", args.base)
    if not match:
        sys.exit(f"--base must name the image by digest: {args.base}")
    identity = match.group(1)[:12]
    name = f"sdh-base-sources-{identity}"
    debian_keyring = os.environ.get("SDH_DEBIAN_KEYRING") or None
    adoptium_keyring = os.environ.get("SDH_ADOPTIUM_KEYRING") or None
    if os.environ.get("SDH_SOURCES_REQUIRE_SIGNATURES") == "1" and not (debian_keyring and adoptium_keyring):
        sys.exit("A release checks every source's signature: set SDH_DEBIAN_KEYRING and SDH_ADOPTIUM_KEYRING")
    cache = Cache(os.environ.get("SDH_SOURCES_CACHE")
                  or os.path.join(os.path.expanduser("~"), ".cache", "sdh-base-sources"))

    packages = [line.split() for line in open(args.os_packages, encoding="utf-8")
                if line.strip() and not line.startswith("#")]
    sources = sorted({(fields[2], fields[3]) for fields in packages if not fields[0].startswith("temurin-")})
    temurin = sorted({fields[1] for fields in packages if fields[0].startswith("temurin-")})
    if not sources:
        sys.exit(f"{args.os_packages} lists no packages")

    entries = []   # (path in the archive, cached file, origin, signature checked)
    problems = []
    for source, version in sources:
        try:
            files, signed = debian_source(cache, source, version, debian_keyring)
            folder = f"debian/{source}_{version.split(':', 1)[-1]}"
            entries += [(f"{folder}/{file}", path, origin, signed) for file, path, origin in files]
            print(f"   {source} {version}: {len(files)} files{', signature checked' if signed else ''}")
        except (ValueError, urllib.error.URLError) as error:
            problems.append(str(error))
    for version in temurin:
        try:
            files, signed = temurin_source(cache, version, adoptium_keyring)
            entries += [(f"temurin/{file}", path, origin, signed) for file, path, origin in files]
            print(f"   temurin {version}: {files[0][0]}{', signature checked' if signed else ''}")
        except (ValueError, urllib.error.URLError) as error:
            problems.append(str(error))
    if problems:
        for problem in problems:
            print(f"!! {problem}", file=sys.stderr)
        sys.exit(f"!! {len(problems)} source(s) missing or not matching: no archive written")

    manifest = ["# SHA-256, path in this archive, origin, signature checked (yes/no)"]
    for path, cached, origin, signed in sorted(entries):
        manifest.append(f"{sha256(cached)}  {path}  {origin}  {'yes' if signed else 'no'}")
    generated = {
        "README.txt": README.format(base=args.base).encode(),
        "os-packages.txt": open(args.os_packages, "rb").read(),
        "MANIFEST.txt": ("\n".join(manifest) + "\n").encode(),
    }

    os.makedirs(args.out, exist_ok=True)
    target = os.path.join(args.out, name + ".tar")
    partial = target + ".partial"

    def info(path, size):
        member = tarfile.TarInfo(f"{name}/{path}")
        member.size, member.mtime, member.mode = size, 0, 0o644
        member.uid = member.gid = 0
        member.uname = member.gname = ""
        return member

    with tarfile.open(partial, "w", format=tarfile.PAX_FORMAT) as tar:
        members = [(path, None, data) for path, data in generated.items()]
        members += [(path, cached, None) for path, cached, _origin, _signed in entries]
        for path, cached, data in sorted(members, key=lambda member: member[0]):
            if data is not None:
                tar.addfile(info(path, len(data)), io.BytesIO(data))
            else:
                with open(cached, "rb") as f:
                    tar.addfile(info(path, os.path.getsize(cached)), f)
    os.replace(partial, target)
    total = os.path.getsize(target)
    print(f">> {target}: {len(sources)} Debian source packages, {len(temurin)} Java runtime, "
          f"{total / (1 << 20):.0f} MiB")


if __name__ == "__main__":
    main()
