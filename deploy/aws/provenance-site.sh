#!/usr/bin/env bash
# The provenance site's host on the AWS proof of concept's account (terraform/provenance-site; PROVENANCE-RUNBOOKS.md
# R1 step 6, R3): an S3 bucket behind CloudFront, whose function applies the site's host rule.
#
#   provenance-site.sh apply            create or update the host, after showing the plan and asking (its own
#                                       Terraform layer; poc.sh never touches it)
#   provenance-site.sh test-function DIR
#                                       ask CloudFront's TestFunction, for every path of a build and four kinds of
#                                       request, which file the live function serves; compare with the site's rule
#   provenance-site.sh deploy DIR       upload a build (provenance-site.py build --out DIR), remove what it doesn't
#                                       hold (the bucket keeps every earlier version), clear CloudFront's cache, and
#                                       give the scheduled check (terraform/provenance-site/check.tf) the build's
#                                       digests, then run it once
#   provenance-site.sh check-now        run the scheduled check now and show its log
#   provenance-site.sh alerts EMAIL     send the check's alarms to EMAIL too (AWS emails it a link to confirm)
#   provenance-site.sh status           the address to check the site at, and the buckets
#   provenance-site.sh writes [DATE]    every write and delete of a site file since DATE (YYYY-MM-DD, default 7 days
#                                       ago): when, what, the file, who and from where (R3 step 3), from the
#                                       site's own trail; then CloudTrail's validation of those logs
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
  tf apply   # shows the plan and asks before changing anything
  status
}

status() {
  local key
  for key in base_url distribution_id origin_bucket logs_bucket function_name trail_arn check_function check_at \
    alerts_topic; do
    printf '%s %s\n' "$key" "$(out "$key")"
  done
  aws sns list-subscriptions-by-topic --topic-arn "$(out alerts_topic)" \
    --query 'Subscriptions[].[Protocol,SubscriptionArn]' --output text | sed 's/^/alerts_subscription /'
}

# The scheduled check's package: its handler, provenance-site.py and the deployed build's digests.
check_package() {
  local dir="$1" zip="$2"
  python3 -I "$SITE_PY" digests "$dir" > "$zip.digests.json"
  python3 -I - "$HERE/provenance-check.py" "$SITE_PY" "$zip.digests.json" "$zip" <<'EOF'
import sys, zipfile
handler, site, digests, out = sys.argv[1:]
with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as package:
    package.write(handler, "handler.py")
    package.write(site, "provenance_site.py")
    package.write(digests, "digests.json")
EOF
  rm -f "$zip.digests.json"
}

check_now() {
  local function result
  function="$(out check_function)"
  say "Running $function against $(out check_at)"
  result="$(mktemp)"
  aws lambda invoke --function-name "$function" --log-type Tail --query LogResult --output text "$result" \
    | base64 -d | grep -E '^(FAILED|[0-9]+ responses|\[ERROR\])' || true
  if grep -q '"errorMessage"' "$result"; then
    rm -f "$result"; die "the check failed: an incident (PROVENANCE-RUNBOOKS.md R3)"
  fi
  rm -f "$result"
}

alerts() {
  [[ "${1:-}" == *@* ]] || die "give the address the check's alarms go to"
  aws sns subscribe --topic-arn "$(out alerts_topic)" --protocol email --notification-endpoint "$1" \
    --query SubscriptionArn --output text >/dev/null
  say "Subscribed: confirm from the email AWS sends (until then nothing is delivered); status lists it"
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
  local zip
  zip="$(mktemp --suffix .zip)"
  check_package "$dir" "$zip"
  say "Giving the scheduled check this build's digests"
  aws lambda update-function-code --function-name "$(out check_function)" --zip-file "fileb://$zip" \
    --query LastUpdateStatus --output text >/dev/null
  rm -f "$zip"
  aws lambda wait function-updated-v2 --function-name "$(out check_function)"
  check_now
  say "Deployed. Check it in full: python3 -I scripts/provenance-site.py check --at $(out base_url)"
}

writes() {
  local since="${1:-$(date -u -d '7 days ago' +%F)}" trail account tmp
  [[ "$since" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || die "give the date as YYYY-MM-DD"
  trail="$(out trail_arn)"
  account="$(cut -d: -f5 <<<"$trail")"
  tmp="$(mktemp -d)"
  trap "rm -rf '$tmp'" EXIT
  aws s3 cp "s3://$(out logs_bucket)/cloudtrail/AWSLogs/$account/CloudTrail/$AWS_REGION/" "$tmp" --recursive \
    --only-show-errors
  say "Writes to s3://$(out origin_bucket)/ since $since (UTC; the trail delivers within about 5 minutes)"
  python3 -I - "$tmp" "$since" "$(out origin_bucket)" <<'EOF'
import gzip, json, pathlib, sys
folder, since, bucket = pathlib.Path(sys.argv[1]), sys.argv[2], sys.argv[3]
rows = []
for log in folder.rglob("*.json.gz"):
    for event in json.loads(gzip.decompress(log.read_bytes())).get("Records", []):
        if event["eventTime"] < since:
            continue
        who = event.get("userIdentity", {}).get("arn") or event.get("userIdentity", {}).get("invokedBy", "?")
        for resource in event.get("resources", []):
            if resource.get("type") == "AWS::S3::Object":
                key = resource["ARN"].split(":::" + bucket + "/", 1)[-1]
                rows.append((event["eventTime"], event["eventName"], key, who, event.get("sourceIPAddress", "?"),
                             event.get("errorCode", "")))
for row in sorted(rows):
    print("\t".join(row).rstrip())
print(f"{len(rows)} writes")
EOF
  say "Validating the trail's logs since $since (digests are hourly, so the last hour may not be covered yet)"
  aws cloudtrail validate-logs --trail-arn "$trail" --start-time "${since}T00:00:00Z"
}

[[ "${1:-}" =~ ^(apply|test-function|deploy|status|writes|check-now|alerts)$ ]] &&
  tf init -input=false -upgrade=false >/dev/null
case "${1:-}" in
  apply) apply ;;
  test-function) test_function "${2:-}" ;;
  deploy) deploy "${2:-}" ;;
  status) status ;;
  writes) writes "${2:-}" ;;
  check-now) check_now ;;
  alerts) alerts "${2:-}" ;;
  *) sed -n '2,23p' "$0" >&2; exit 2 ;;
esac
