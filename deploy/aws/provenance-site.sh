#!/usr/bin/env bash
# The provenance site's host on the AWS proof of concept's account (terraform/provenance-site; PROVENANCE-RUNBOOKS.md
# R1 step 6, R3): an S3 bucket behind CloudFront, whose function applies the site's host rule.
#
#   provenance-site.sh apply            create or update the host (its own Terraform layer; poc.sh never touches it)
#   provenance-site.sh test-function DIR
#                                       ask CloudFront's TestFunction, for every path of a build and four kinds of
#                                       request, which file the live function serves; compare with the site's rule
#   provenance-site.sh deploy DIR       upload a build (provenance-site.py build --out DIR), remove what it doesn't
#                                       hold (the bucket keeps every earlier version), and clear CloudFront's cache
#   provenance-site.sh status           the address to check the site at, and the buckets
#
# After a deploy, check what is served:
#   python3 -I scripts/provenance-site.py check --at "$(deploy/aws/provenance-site.sh status | sed -n 's/^base_url //p')"
#
# Runs as the claude-poc profile (claude-poc-deployer), with the sdh-poc-deployer-site policy (iam/README.md).
# Needs: aws, terraform >= 1.10, python3.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../.." && pwd)"
TF="$HERE/terraform/provenance-site"
SITE_PY="$ROOT/scripts/provenance-site.py"
export AWS_PROFILE="${AWS_PROFILE:-claude-poc}" AWS_REGION=us-east-2 AWS_PAGER=""

say() { printf '>> %s\n' "$*"; }
die() { printf 'provenance-site.sh: %s\n' "$*" >&2; exit 1; }
tf() { terraform -chdir="$TF" "$@"; }
out() { tf output -raw "$1"; }
base_path() { tf output -raw base_url | sed -E 's|^https://[^/]+/||'; }

build_dir() {
  [[ -n "${1:-}" && -f "$1/routes.json" && -d "$1/files" ]] \
    || die "give a build folder (provenance-site.py build --out DIR), with routes.json and files/"
  cd "$1" && pwd
}

apply() {
  tf apply -input=false
  status
}

status() {
  local key
  for key in base_url distribution_id origin_bucket logs_bucket function_name; do
    printf '%s %s\n' "$key" "$(out "$key")"
  done
}

test_function() {
  local dir; dir="$(build_dir "${1:-}")"
  say "TestFunction on $(out function_name) (LIVE), for every path of $dir"
  python3 -I "$HERE/provenance-site-function-test.py" "$SITE_PY" "$dir" "$(out function_name)" "/$(base_path)"
}

deploy() {
  local dir bucket prefix plan count=0 removed=0 key name
  dir="$(build_dir "${1:-}")"
  bucket="$(out origin_bucket)"
  prefix="$(base_path)"
  # Refuses a build the function's rule wouldn't serve as routes.json says.
  plan="$(python3 -I "$SITE_PY" host-plan "$dir")" || die "host-plan refused the build"
  say "Uploading to s3://$bucket/$prefix/"
  while IFS=$'\t' read -r name kind; do
    aws s3 cp "$dir/files/$name" "s3://$bucket/$prefix/$name" --content-type "$kind" \
      --cache-control "public, max-age=300" --only-show-errors
    count=$((count + 1))
  done <<<"$plan"
  # What the build no longer holds goes (a build never drops a published path; the bucket keeps its versions).
  while read -r key; do
    [[ -n "$key" && "$key" != None ]] || continue
    name="${key#"$prefix"/}"
    if ! cut -f1 <<<"$plan" | grep -qxF -- "$name"; then
      aws s3 rm "s3://$bucket/$key" --only-show-errors
      removed=$((removed + 1))
    fi
  done < <(aws s3api list-objects-v2 --bucket "$bucket" --prefix "$prefix/" --query 'Contents[].Key' --output text \
    | tr '\t' '\n')
  say "$count files uploaded, $removed removed; clearing CloudFront's cache"
  local id distribution
  distribution="$(out distribution_id)"
  id="$(aws cloudfront create-invalidation --distribution-id "$distribution" --paths "/$prefix/*" \
    --query Invalidation.Id --output text)"
  aws cloudfront wait invalidation-completed --distribution-id "$distribution" --id "$id"
  say "Deployed. Check it: python3 -I scripts/provenance-site.py check --at $(out base_url)"
}

[[ "${1:-}" =~ ^(apply|test-function|deploy|status)$ ]] && tf init -input=false -upgrade=false >/dev/null
case "${1:-}" in
  apply) apply ;;
  test-function) test_function "${2:-}" ;;
  deploy) deploy "${2:-}" ;;
  status) status ;;
  *) sed -n '2,15p' "$0" >&2; exit 2 ;;
esac
