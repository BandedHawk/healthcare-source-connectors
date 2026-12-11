#!/usr/bin/env bash
# Checks the third-party attribution an image carries (design §14.2), from the image itself: its OCI license labels,
# our LICENSE and NOTICE, THIRD-PARTY.txt (every choice of licenses decided, never for a GNU license, no placeholder,
# every license text it names present), and an inventory of every operating system package with a copyright file
# that exists in the image. A WSTL set kit image (THIRD-PARTY-KIT.txt beside the others) must also carry the FHIR
# validator's components (THIRD-PARTY-VALIDATOR.txt), checked the same way.
#
#   scripts/check-image-legal.sh <image> [customer|service|kit]
#
# scripts/build-image.sh runs it on every image it builds. It needs only docker and python3: files are copied out of
# a created (never started) container, so shell-less images work. Exits 1 and names each problem if any is found.
set -euo pipefail

IMAGE="${1:?usage: check-image-legal.sh <image> [customer|service|kit]}"
VARIANT="${2:-customer}"
WORK="$(mktemp -d)"
container=""
cleanup() {
  [[ -n "$container" ]] && docker rm "$container" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

docker image inspect "$IMAGE" --format '{{json .Config.Labels}}' > "$WORK/labels.json"
container="$(docker create "$IMAGE")"
if ! docker cp "$container:/app/legal" "$WORK/legal" 2>/dev/null; then
  echo "!! $IMAGE: no /app/legal: the image carries no third-party attribution" >&2
  exit 1
fi
docker cp "$container:/usr/share/doc" "$WORK/doc" 2>/dev/null || mkdir "$WORK/doc"
docker cp "$container:/var/lib/dpkg/status" "$WORK/dpkg-status" 2>/dev/null || true
docker cp "$container:/var/lib/dpkg/status.d" "$WORK/dpkg-status.d" 2>/dev/null || true

python3 -I - "$WORK" "$VARIANT" "$IMAGE" <<'PY'
import json, os, re, sys

work, variant, image = sys.argv[1:4]
legal = os.path.join(work, "legal")
problems = []
PLACEHOLDERS = ("PLACEHOLDER", "text unavailable during build",
                "License text not provided by the dependency POM")


def read(name):
    path = os.path.join(legal, name)
    if not os.path.isfile(path):
        problems.append(f"/app/legal/{name} is missing")
        return ""
    with open(path, encoding="utf-8") as f:
        return f.read()


labels = json.load(open(os.path.join(work, "labels.json"))) or {}
for label in ("org.opencontainers.image.licenses", "org.opencontainers.image.vendor"):
    if not labels.get(label):
        problems.append(f"label {label} is missing")

for name in ("LICENSE", "NOTICE"):
    if "Smile Digital Health Inc." not in read(name):
        problems.append(f"/app/legal/{name} doesn't name Smile Digital Health Inc.")


def third_party(name):
    """The checks ThirdPartyAttributionIT makes on a jar's THIRD-PARTY.txt."""
    text = read(name)
    if not text:
        return
    if not re.search(r"(?m)^Coordinates: ", text):
        problems.append(f"{name} lists no components")
    for placeholder in PLACEHOLDERS:
        if placeholder in text:
            problems.append(f"{name} holds a placeholder ({placeholder})")
    lines = text.splitlines()
    for index, line in enumerate(lines):
        if line.startswith("Licenses: ") and "," in line:
            decision = lines[index + 1] if index + 1 < len(lines) else ""
            if not re.match(r"(Elected license|All apply): ", decision):
                problems.append(f"{name}: no decision after '{line}'")
            elif "NONE" in decision or re.match(r"Elected license: (A|L)?GPL", decision):
                problems.append(f"{name}: '{decision}' after '{line}'")
    for text_name in sorted(set(re.findall(r"licenses/([^\s,)]+\.txt)", text))):
        body = read("licenses/" + text_name)
        if body and (len(body) < 200 or any(p in body for p in PLACEHOLDERS)):
            problems.append(f"licenses/{text_name} is a placeholder")


third_party("THIRD-PARTY.txt")
if variant == "kit":
    read("THIRD-PARTY-KIT.txt")
    third_party("THIRD-PARTY-VALIDATOR.txt")
if variant in ("customer", "kit") and not os.path.isfile(os.path.join(legal, "sbom.cdx.json")):
    problems.append("/app/legal/sbom.cdx.json is missing")

# Every OS package, with a copyright file that exists in the image.
packages = [line.split(" ") for line in read("os-packages.txt").splitlines()
            if line and not line.startswith("#")]
if not packages:
    problems.append("os-packages.txt lists no packages")
for fields in packages:
    if len(fields) != 5:
        problems.append(f"os-packages.txt: '{' '.join(fields)}' has no copyright file")
        continue
    if not os.path.isfile(os.path.join(work, "doc", fields[4][len("/usr/share/doc/"):])):
        problems.append(f"os-packages.txt: {fields[4]} isn't in the image")
records = []
if os.path.isfile(os.path.join(work, "dpkg-status")):
    records.append(open(os.path.join(work, "dpkg-status"), encoding="utf-8").read())
status_d = os.path.join(work, "dpkg-status.d")
if os.path.isdir(status_d):
    for name in sorted(os.listdir(status_d)):
        if not name.endswith(".md5sums"):
            records.append(open(os.path.join(status_d, name), encoding="utf-8").read())
installed = set()
for block in "\n\n".join(records).split("\n\n"):
    match = re.search(r"(?m)^Package: (\S+)", block)
    if match and not re.search(r"(?m)^Status: .*not-installed", block):
        installed.add(match.group(1))
listed = {fields[0].split(":")[0] for fields in packages}
for name in sorted(installed - listed):
    problems.append(f"OS package {name} is installed but not in os-packages.txt")

if problems:
    print(f"!! {image}: {len(problems)} attribution problem(s):", file=sys.stderr)
    for problem in problems:
        print("   " + problem, file=sys.stderr)
    sys.exit(1)
print(f">> {image}: attribution complete ({len(packages)} OS packages, "
      f"labels {labels.get('org.opencontainers.image.licenses')})")
PY
