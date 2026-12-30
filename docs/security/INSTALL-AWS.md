# Installing one pipeline on AWS: the commands

**Draft, 2026-11-29. Nothing here has been run.** Every command block starts `# not yet run`, and each is to be
checked, corrected and marked with its date as it is run on a fresh member account with synthetic data (part 2,
KNOWN-GAPS.md §8, waiting for the account and its cost to be approved). Until then it is a plan with the commands
written out, not a tried procedure.

For the customer's platform administrator, the key custodians and the broker and database teams. It is the "how"
for [ENVIRONMENT-SETUP.md](ENVIRONMENT-SETUP.md) (D17) on one reference cloud, in the same order, §0 to §7, with
the same gates: the gates, their approvers and what must be true at each are D17's, and aren't repeated here. It
installs **one pipeline**, named `claims` in the examples, in **us-east-2**, with the choices agreed for the
reference: RDS for PostgreSQL and MSK (managed), AWS Network Firewall in one zone, and Cognito for the control APIs.

What it uses, all new beside the reference settings and manifests of `deploy/reference/`:

| File | What it is |
|---|---|
| `deploy/reference/aws/terraform/platform/` | the network, firewall, endpoints, EKS, RDS, MSK, buckets, ECR, the platform key, a role a stage and Cognito, applied by the platform administrator |
| `deploy/reference/aws/terraform/keys/` | the pipeline's KEKs and signing keys with their key policies, applied by a key custodian |
| `deploy/reference/kafka-topics.sh` | the pipeline's topics, beside `kafka-acls.sh` |
| `deploy/reference/aws/network-policies-aws.yaml` | the network policies the AWS platform needs beside `deploy/reference/network-policies.yaml` |

Both Terraform configurations pass `terraform validate` (Terraform 1.17.2, AWS provider 6.73.0); neither has been
planned against an account.

## 0. Before you start

### 0.1 The workstation

A managed workstation of the platform administrator's, with: the AWS CLI v2, signed in through IAM Identity Center
with MFA; the Session Manager plugin; Terraform 1.10 or later; `kubectl` of the cluster's minor version, give or
take one; Helm 3; `cosign`; `crane` (or `skopeo`) to copy images by digest; `openssl` 3; `jq`; `envsubst`. The key
ceremony (§4.3) runs on a workstation of its own, below.

### 0.2 The values

Decide and record (D17 §0) the pipeline's name, the region, the bucket prefix (unique across S3, as your
organisation's short name), the Cognito domain prefix, and the roles: the platform administrator's (who applies
`platform/`), the key custodians' (who applies `keys/`, KEYS.md §3), and the cluster administrators'.

**The region is inside your data boundary** (DATA-BOUNDARY-GUIDE.md §3), and so is the one you would recover in: for
Canada, `ca-central-1` with `ca-west-1`; for the United States, `us-east-2` with `us-west-2`. Every store, key and
backup this guide makes is in the one region, with no copy in another. `egress_domains`, below, changes with it. The
guide has been run in `us-east-2` only: check that the region has each service and instance type it uses. Then:

```sh
# not yet run
cd deploy/reference/aws/terraform/platform
cat > terraform.tfvars <<'EOF'
pipeline                = "claims"
region                  = "us-east-2"
account_id              = "<account>"
bucket_prefix           = "<org>"
platform_admin_role_arn = "arn:aws:iam::<account>:role/<platform-admin>"
key_custodians_role_arn = "arn:aws:iam::<account>:role/<key-custodians>"
cluster_admin_role_arns = ["arn:aws:iam::<account>:role/<platform-admin>"]
cognito_domain_prefix   = "<org>-sdh-claims"
egress_domains          = ["cognito-idp.us-east-2.amazonaws.com"]
object_lock_mode        = "GOVERNANCE"   # test account only; COMPLIANCE in production (§3.1)
EOF
```

The roles' ARNs are IAM's, with their path: for Identity Center's permission sets,
`arn:aws:iam::<account>:role/aws-reserved/sso.amazonaws.com/<region>/AWSReservedSSO_<set>_<suffix>`
(`aws iam list-roles --path-prefix /aws-reserved/`). Add `kafka_version`, the newest 4.x that
`aws kafka list-kafka-versions` lists (`"4.2.x.kraft"` on 2026-12-01).

`egress_domains` is the firewall's whole allow-list. With the images copied into the account's ECR (§3.4), the
issuer is all the cluster needs outside AWS; add the vendor's registry only if the nodes are to pull from it.

### 0.3 Support matrix

What the product has run on, where, and what this guide installs. "Tried" means a test or a run of ours used that
version; nothing here has been tried on AWS's managed services.

| Component | Tried | Where | Needed | On AWS here | Installed from |
|---|---|---|---|---|---|
| Kubernetes | 1.37 | the sandbox (minikube), the AWS PoC (EKS) | a version in its provider's standard support | EKS 1.37, standard support | `platform/eks.tf` |
| KEDA | 2.21.0 | the sandbox, the AWS PoC | 2.x with the Kafka scaler's SASL/SCRAM and TLS | 2.21.0 | the `kedacore/keda` Helm chart, images mirrored to ECR (§3.4) |
| PostgreSQL | 18.4 | every test, the sandbox, the AWS PoC | 16 or later (PoC and tests 18) | RDS for PostgreSQL 18, Multi-AZ; **not tried on RDS** | `platform/rds.tf` |
| Kafka | 4.2.2 (4.2.0 in `StageWorkerIT`) | every test, the sandbox, the AWS PoC | 4.0 or later: the stages use the consumer group protocol (`groupProtocol=consumer`) | MSK, `kafka_version` (4.1.x.kraft drafted: check `aws kafka list-kafka-versions` and pick the newest 4.x); **not tried on MSK** | `platform/msk.tf` |
| Iceberg catalog | the JDBC catalog in the pipeline's Postgres; Polaris 1.8.0 (REST) in `PolarisIT` only | every test, the PoC | the JDBC catalog, as the reference settings have it | in RDS, made by `postgres.sql` | `deploy/reference/postgres.sql` |
| cert-manager | **none** | — | any release in support for the cluster's version | optional (§2.2) | the `jetstack/cert-manager` Helm chart, images mirrored |
| OpenTelemetry Collector | contrib 0.162.0 | `FullStackIT`, the sandbox, the AWS PoC | an OTLP/HTTP receiver | contrib 0.162.0 | the image, mirrored; OBSERVABILITY.md §3's pipelines |
| Terraform, AWS provider | 1.17.2, 6.73.0 (`validate` only) | locally | 1.10 or later, provider 6.x | | |

### 0.4 What the test environment costs

**Every amount here is before tax:** tax depends on where the account is billed, and Cost Explorer books it on
whichever day it chooses, so it is left out of every figure and sum.

About **$2.14 an hour** while it runs, about $110 for the session planned (part 2): EKS's control plane, three
m7g.xlarge nodes, RDS db.t4g.medium Multi-AZ, three kafka.m7g.large brokers ($0.204 a broker-hour; MSK refuses
kafka.t3.small with Kafka 4.x, 2026-12-01), the firewall's endpoint, the NAT
gateway, ten interface endpoints in three zones, and the keys. The firewall endpoint, the NAT gateway and the
interface endpoints charge by the hour whatever the load. `platform/` keeps the buckets, keys, database and broker
with `prevent_destroy` and deletion protection: tearing the test account down takes a deliberate edit (§7.7).

Measured on part 2 (Cost Explorer, read 2026-12-04, unblended, the member account alone): **$40.36 before tax
for about 18.2 hours up** (2026-12-01 14:46 UTC to the teardown at about 09:00 the next day, with §7 step 6's load
overnight), so **$2.22 an hour before tax**. By service, before tax: MSK $9.59, EC2 compute $8.72, Network
Firewall $6.96, VPC (NAT and interface endpoints) $5.20, RDS $3.15, CloudTrail $2.15, EKS $1.76, S3 $1.63, KMS and
EC2's other charges $0.45 each, Secrets Manager $0.23; GuardDuty, Lambda, Cognito, SNS and CloudWatch under a cent.

Measured on part 3 (Cost Explorer, read 2026-12-06, unblended, the member account alone; 2026-12-05 shows $0, so the
day is complete): **$25.97 before tax for about 10.75 hours up** (2026-12-04 06:15 UTC to the destroy at about 17:00,
with §7 step 6's load and the restore drill), so **$2.42 an hour before tax**, against the $24 estimated at part 2's
rate. By service, before tax: MSK $6.65, EC2 compute $5.23, Network Firewall $4.17, VPC $3.06, RDS $1.87 (the
restored database's 2 hours included), CloudTrail $1.66, S3 $1.36, EKS $1.05, KMS $0.43, EC2's other charges $0.32,
Secrets Manager $0.16. The hourly charges ran at part 2's rates (EC2, the firewall, VPC, RDS and EKS within 2% an
hour); MSK's was higher only because part 2 billed its brokers for about 15.7 of its 18.2 hours. The rest,
CloudTrail, S3 and KMS, follow the work, and part 3 did as much (33,000 documents, plus the drill) in fewer hours:
the two account for the $0.20 an hour between the parts. **Parts 2 and 3 together: $66.27 before tax** of the $150
budget (part 2 now reads $40.29: Cost Explorer's figures are estimates until the month closes). The budget
`sdh-install-test-150` is the member account's own (monthly, from 2026-12-01; alerts at 100% of $150, actual and
forecast), read with `sdh-test-platform` on 2026-12-06: $76.14 spent, which counts tax ($8.60) and not the bundled
discounts ($1.27), so **$67.54 before tax** by its count; both alerts OK. Being monthly, it resets on 2027-01-01
rather than bounding the test as a whole.

### 0.5 Running part 2: the session

Planned for the end of the week of 2026-11-30, as one long working session (or a few), possibly under another
Claude account. Nothing below relies on a Claude session's memory: this guide, its `# not yet run` markers and the
run's journal hold the whole state, so a fresh session (any account) carries on where the last one stopped.

**Before it starts (the user):** the member account made, and its cost approved (§0.4: about $2.14 an hour while
up); an AWS Budgets alarm on the account at $150, actual and forecast, emailing the user, made first, before
anything else is applied; the workstation's tools (§0.1) installed; the workstation set not to sleep for the day.
Done 2026-12-01: a new Organization, whose management account is the PoC account; the member account
`sdh-install-test`; IAM Identity Center in us-east-2 with MFA always, and the permission sets `sdh-platform-admin`
(AdministratorAccess) and `sdh-key-custodians` (AWSKeyManagementServicePowerUser), 12 hours each; the CLI profiles
`sdh-test-platform` and `sdh-test-custodians` on the SSO session `sdh-test`; the budget `sdh-install-test-150`;
the tools; and an EC2 vCPU quota increase to 16, pending as a support case. The accounts' IDs are in the journal.

**Signing in (the user, each day, on the workstation):** before the session starts, in a terminal on the
workstation itself:

```sh
aws sso login --sso-session sdh-test     # add --use-device-code when the browser is on another machine than the terminal
aws sts get-caller-identity --profile sdh-test-platform   # the member account, AWSReservedSSO_sdh-platform-admin_…
```

It opens a browser for the Identity Center sign-in and MFA; Claude never handles credentials, and never runs it.
The sign-in lasts as long as Identity Center's session (8 hours by default; its settings, "Authentication", can make it up to 90 days), for both profiles, whatever the permission sets' 12-hour session; the CLI may go on working from its cached role credentials after Terraform, which renews the token, has stopped. When it lapses, AWS commands fail with an expired-token error: the
session stops, journals where, and asks the user to run `aws sso login --sso-session sdh-test` again. Every AWS
command names its profile (`--profile sdh-test-platform`, or `sdh-test-custodians` for the key ceremony, §4.3), or
`export AWS_PROFILE=sdh-test-platform` is set in the command; the AWS MCP connector, where a session has one, is
signed in to another account and isn't used. §1.1's organisation trail and SCP are made in the management account,
by the user in its console, or with a profile for it the user makes then.

**The phases, in order:** §1 to §7 steps 1 to 5 (the install itself and its acceptance), then §7 steps 6 to 8
(the patient lookup at size, what a document costs, and the alerts, all on the same load), kept apart: their
findings go to KNOWN-GAPS.md §5, PERFORMANCE.md, COST-OF-OWNERSHIP.md and DESIGN.md, not into this guide's
corrections. Then the end of the session (§7, below the steps).

**The journal:** `out/run/JOURNAL.md` (`out/` is ignored by git), one line per step as it starts and ends: the
section, the time, what was made (names and ARNs, never secrets), what was decided and why, and the cost so far
(Cost Explorer's month to date). Each command block run is marked in this guide with its date, in place of
`# not yet run`, and corrected where it was wrong; the corrections are the deliverable.

**If the Claude session stops** (the app closes, the session ends, the account changes):
- AWS goes on charging whether or not anyone is connected: about $51 a day with everything up. The budget alarm is
  the backstop.
- Steps that take long (`terraform apply`, the load of §7 step 6, `patients-index`) are run detached, so they
  outlive the session: `setsid nohup <command> > out/run/<step>.log 2>&1 < /dev/null &`, their process ID in the
  journal. A command in a session's own background shell stops with the session.
- Terraform's state is in the account (the backend block of §1.3, filled in first), so `terraform plan` from any
  session shows what exists.
- A fresh session reads this section, then `out/run/JOURNAL.md` and the logs, checks whether a detached step is
  still running (`ps`, the log's tail), and goes on from the first step not marked done. A step not known to have
  finished is checked before it is run again; the key ceremony (§4.3), the database roles' passwords (§3.2) and
  the topics' ACLs (§3.3) are never run twice without looking at what the first run made.
- Before a fresh session, try the stopped one: its transcript is kept, so `claude --continue` in the repo (under
  the same account and config folder) reopens it with its context.

**After the workstation crashes or reboots:** the AWS account, what was loaded and the files in `out/run/` are as
they were; only the step in flight stops. By step:
- `terraform apply`: its state lock may be left held. Check that no apply runs (`ps`), then
  `terraform force-unlock <lock ID>` (the ID is in the error), `terraform plan`, and apply what's missing.
- The load of §7 step 6: it is copied a slice at a time, with a journal line before and after each slice. Landed
  objects leave the intake bucket, so a slice cut off part way can't be checked against the bucket: copied again,
  its documents land a second time and are processed again. Harmless for the measurement, but the journal notes it
  and the counts allow for it; copy only that slice again, never the whole load.
- `patients-index`: run again over the same span. Rows written twice are counted once, and the index's
  "every record from" moves only when a run finishes.
- The key ceremony (§4.3), the database passwords (§3.2), the ACLs (§3.3): as above, look first.
- Logins that lapsed: `aws sso login --sso-session sdh-test` (the user), and `aws eks update-kubeconfig` for the
  cluster.

**Each day's end:** decide, and journal, whether the account stays up overnight (about $17 for 8 hours) or is torn
down (§7, below the steps). A stopped session is not a stopped account.

**To start it in a new session,** whichever account, paste:

> Run part 2 of docs/security/INSTALL-AWS.md (the AWS install guide) in the healthcare-source-connectors repo,
> as its §0.5 says: read §0.5 first, then out/run/JOURNAL.md if it exists, and carry on from the first step not
> done. The cost is approved up to the $150 budget alarm, which is already set up (`sdh-install-test-150`). The
> member account is `sdh-install-test` (its ID is in the journal). Use the AWS CLI profiles `sdh-test-platform`
> (the platform administrator) and `sdh-test-custodians` (the key custodians) on every AWS command, not the AWS
> MCP connector, which is signed in to another account. I have run `aws sso login --sso-session sdh-test`; if a
> command fails with an expired token, stop and ask me to run it again. The management account (the PoC
> account) is for §1.1's trail and SCP only, and I do those. The EC2 vCPU quota increase to 16 may still be
> pending: check it before §1.3's apply. Pulling the public images §3.4 names, and building our images with
> ./mvnw, are approved. Never commit, branch or push; give commit messages in the chat. Never print or log
> document content, object keys or secrets.

## 1. Accounts, network and guards

### 1.1 The account baseline (D17 §1 step 1)

Not in `platform/`: the organisation's. In the management or security account, an organisation trail to the log
archive account, an SCP denying the regions and services the pipeline doesn't use and denying
`cloudtrail:StopLogging` and `cloudtrail:DeleteTrail`; then, in the member account (below).

**The trail** (run 2026-12-01, in the console, as the management account; the test account's log bucket is in
the management account, standing in for a log archive): CloudTrail, in the pipeline's region, **Trails → Create
trail** (not the dashboard's quick create, which has no organisation option). Tick **Enable for all accounts in
my organization**; log file validation on; CloudWatch Logs (an optional section) as the SIEM needs. On **Choose
log events**: management events, read and write; data events, S3, custom selector `resources.ARN` `StartsWith`
`arn:aws:s3:::<org>-sdh-claims-`. **Configure event aggregation**: none (it summarises data events; the trail
keeps them all either way, and it costs extra). The member account sees the trail about two minutes later:

```sh
# run 2026-12-01, as the platform administrator, in the member account
aws cloudtrail describe-trails --query 'trailList[].[Name,IsOrganizationTrail,IsMultiRegionTrail,LogFileValidationEnabled]'
aws cloudtrail get-event-selectors --trail-name <trail ARN>
```

**The SCP** (run 2026-12-01, by the CLI as the management account: the console's SCP page offered no box for a
whole policy). It denies every region but the pipeline's, except the global services, and turning the trail off;
a deny-list of services is the organisation's to add. Attach it to the member account, not the root; leave
`FullAWSAccess` attached beside it.

```sh
# run 2026-12-01, as the management account
cat > sdh-guardrails.json <<'EOF'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "DenyOtherRegions",
      "Effect": "Deny",
      "NotAction": [
        "account:*", "aws-portal:*", "billing:*", "budgets:*", "ce:*", "cur:*", "freetier:*", "pricing:*",
        "tax:*", "cost-optimization-hub:*", "notifications:*", "health:*", "support:*", "trustedadvisor:*",
        "iam:*", "organizations:*", "sts:*", "sso:*", "sso-directory:*", "identitystore:*",
        "route53:*", "route53domains:*", "cloudfront:*", "globalaccelerator:*", "networkmanager:*",
        "shield:*", "waf:*",
        "s3:GetAccountPublicAccessBlock", "s3:PutAccountPublicAccessBlock", "s3:ListAllMyBuckets",
        "ec2:DescribeRegions", "ec2:DescribeAvailabilityZones"
      ],
      "Resource": "*",
      "Condition": { "StringNotEquals": { "aws:RequestedRegion": ["us-east-2"] } }
    },
    {
      "Sid": "ProtectTheTrail",
      "Effect": "Deny",
      "Action": ["cloudtrail:StopLogging", "cloudtrail:DeleteTrail"],
      "Resource": "*"
    }
  ]
}
EOF
id=$(aws organizations create-policy --type SERVICE_CONTROL_POLICY --name sdh-guardrails \
       --description "us-east-2 only; the trail can't be stopped or deleted" \
       --content file://sdh-guardrails.json --query Policy.PolicySummary.Id --output text)
aws organizations attach-policy --policy-id "$id" --target-id <account>
```

Check it from the member account: a call in another region fails with "explicit deny in a service control
policy"; the pipeline's region, IAM and Cost Explorer work; `aws cloudtrail stop-logging --name <trail ARN>` is
refused.

Then, in the member account:

```sh
# run 2026-12-01, as the platform administrator (export AWS_PROFILE=… for every block of this guide)
aws s3control put-public-access-block --account-id <account> --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws ec2 enable-ebs-encryption-by-default --region us-east-2
aws guardduty create-detector --enable --region us-east-2 \
  --features '[{"Name":"EKS_AUDIT_LOGS","Status":"ENABLED"},{"Name":"S3_DATA_EVENTS","Status":"ENABLED"},
               {"Name":"RDS_LOGIN_EVENTS","Status":"ENABLED"},{"Name":"RUNTIME_MONITORING","Status":"ENABLED"}]'
```

GuardDuty also turns on, by default, EBS malware protection and Lambda network logs. `RUNTIME_MONITORING` on its
own deploys no agent: the EKS agent comes with the feature's `EKS_ADDON_MANAGEMENT` configuration, or the
`aws-guardduty-agent` add-on (not set here; a decision for the customer's security team).

CloudTrail data events on the pipeline's buckets (HARDENING.md §4.3) go on the organisation trail, with an
advanced selector for `arn:aws:s3:::<org>-sdh-claims-*`.

### 1.2 Service-linked roles and quotas (D17 §1 step 2)

The platform key's policy names Auto Scaling's service-linked role (the nodes' disks), which a new account doesn't
have yet; the others are made by their services:

```sh
# run 2026-12-01
aws iam create-service-linked-role --aws-service-name autoscaling.amazonaws.com
aws service-quotas get-service-quota --region us-east-2 --service-code ec2 --quota-code L-1216C47A   # on-demand standard vCPUs: 32 (3 nodes x 4 + the bastion 2 = 14, plus room for a replacement node and an update's surge; 16 was too few)
aws service-quotas get-service-quota --region us-east-2 --service-code vpc --quota-code L-29B6F2EB   # interface endpoints a VPC: 10 needed
```

### 1.3 The platform (D17 §1 steps 3, 4 and 6; §3; §4 step 1)

`platform/` makes the network, the firewall, the endpoints and the network logs, and with them the cluster, the
database server, the broker, the buckets, ECR, the platform key, the stages' roles and Cognito, so that gate 1 is
checked on the whole network. Its comments say why each setting is as it is. The state goes in a bucket of the
account, not on the workstation: make it first. The backend's values (a partial backend, `versions.tf`) and the
values of §0.2 go in files kept with the change record (`<record>`), outside the repository:

```sh
# run 2026-12-01: as the platform administrator's role
state=<org>-sdh-terraform-state
aws s3api create-bucket --bucket "$state" --region us-east-2 --create-bucket-configuration LocationConstraint=us-east-2
aws s3api put-bucket-versioning --bucket "$state" --versioning-configuration Status=Enabled
aws s3api put-bucket-encryption --bucket "$state" --server-side-encryption-configuration \
  '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"},"BucketKeyEnabled":true}]}'
aws s3api put-public-access-block --bucket "$state" --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws s3api put-bucket-policy --bucket "$state" --policy '{"Version":"2012-10-17","Statement":[{"Sid":"TLSOnly",
  "Effect":"Deny","Principal":"*","Action":"s3:*","Resource":["arn:aws:s3:::'"$state"'","arn:aws:s3:::'"$state"'/*"],
  "Condition":{"Bool":{"aws:SecureTransport":"false"}}}]}'
printf '%s\n' "bucket = \"$state\"" 'key = "sdh-claims/platform.tfstate"' 'region = "us-east-2"' \
  'use_lockfile = true' 'encrypt = true' > <record>/platform.backend.hcl

cd deploy/reference/aws/terraform/platform
terraform init -backend-config=<record>/platform.backend.hcl
terraform plan -var-file=<record>/terraform.tfvars -out <record>/platform.plan   # read it: nothing outside the pipeline's names, no public address
terraform apply <record>/platform.plan     # detached (§0.5): about 40 minutes
terraform output -raw values_env > ../../../../../out/claims-platform.env
```

The network, from the VPC's 10.0.0.0/16: three private subnets (10.0.0.0/20, 10.0.16.0/20, 10.0.32.0/20) for the
nodes, pods, RDS, MSK and the bastion; the interface endpoints in 10.0.64.0/20 (values.env `ENDPOINT_CIDR`); the
firewall's subnet 10.0.96.0/28 and the NAT gateway's 10.0.96.16/28, both in the first zone. The private subnets'
only route out is the firewall, then the NAT gateway. Interface endpoints for KMS, STS, EKS auth, ECR (api and
dkr), CloudWatch Logs, EC2 and SSM (with `ssmmessages` and `ec2messages`, which Session Manager needs too), and
the S3 gateway endpoint, whose policy reaches only the pipeline's buckets and ECR's layers.

### 1.4 Checking the egress guard (gate 1)

From a pod with the restricted profile, in a namespace of its own, once the cluster is up (§1.6):

```sh
# run 2026-12-01: Cognito 400 (it answers); both refused; firewall-alert has "blocked" for each
kubectl create namespace sdh-check
image=<account>.dkr.ecr.us-east-2.amazonaws.com/sdh/mirror/<an image with curl>@sha256:<digest>
ctx='{"runAsNonRoot":true,"runAsUser":70,"seccompProfile":{"type":"RuntimeDefault"}}'
kubectl -n sdh-check run egress --rm -it --restart=Never --image="$image" \
  --overrides="{\"spec\":{\"securityContext\":$ctx}}" \
  -- sh -c 'curl -sS -o /dev/null -w "%{http_code}\n" https://cognito-idp.us-east-2.amazonaws.com/;
            curl -sS -m 10 -o /dev/null https://example.com/ && echo "NOT REFUSED" || echo refused;
            curl -sS -m 10 -o /dev/null http://example.com/ && echo "NOT REFUSED" || echo refused'
aws logs filter-log-events --log-group-name /sdh/claims/firewall-alert --filter-pattern '"example.com"' \
  --query 'events[].message' --output text | head
```

The first prints an HTTP status (Cognito answers), the others `refused`, and the alert log has a `drop` for each
of them. A pod's DNS is the VPC's resolver, inside the VPC: the query for `example.com` is in
`/sdh/claims/dns-queries`. The mirrored postgres image has no `curl`: mirror one that has, for checks only.

### 1.5 The network logs and threat detection

`platform/` sends to CloudWatch, under the platform key, for the SIEM to take: the VPC's flow logs (every subnet,
accepted and rejected), the resolver's queries, the firewall's alerts and flows, the cluster's API, audit and
authenticator logs, RDS's `postgresql` log and MSK's broker logs, each kept `log_retention_days` (365). The SIEM's
subscription (a Firehose, or the SIEM's own collector) is the customer's.

### 1.6 The operators' path in

The cluster's API has no public endpoint. Without a VPN or Direct Connect into the VPC, reach it through the
bastion, by Session Manager port forwarding; the bastion has no public address, no key pair and no inbound rule.

```sh
# run 2026-12-01
api="$(aws eks describe-cluster --name sdh-claims --query cluster.endpoint --output text)"
setsid nohup aws ssm start-session --target "$(terraform output -raw bastion_instance_id)" \
  --document-name AWS-StartPortForwardingSessionToRemoteHost \
  --parameters "host=${api#https://},portNumber=443,localPortNumber=8443" > out/run/bastion-tunnel.log 2>&1 < /dev/null &
export KUBECONFIG="$PWD/out/run/kubeconfig"    # a file of its own: update-kubeconfig also switches the current context
aws eks update-kubeconfig --name sdh-claims --alias sdh-claims --kubeconfig "$KUBECONFIG"
kubectl config set-cluster "$(kubectl config view -o jsonpath='{.contexts[?(@.name=="sdh-claims")].context.cluster}')" \
  --server https://127.0.0.1:8443 --tls-server-name "${api#https://}"
kubectl get nodes -L topology.kubernetes.io/zone     # three nodes, one a zone
```

The tunnel ends with the Session Manager session (20 minutes idle by default) or the sign-in: start it again
when `kubectl` is refused on 127.0.0.1:8443. A session that times out can leave its `aws ssm start-session` and
its plugin running on a port that answers "Connection to destination port failed" (2026-12-04, overnight: the
samplers' every restart hung on it for three hours): kill both, by a pattern anchored at the line's start (`pkill
-f '^aws ssm start-session'`; an unanchored `pkill -f` matches the shell that runs it), before starting again. On 2026-12-01 us-east-2b had no m7g.xlarge capacity
(`InsufficientInstanceCapacity`), so the nodes came up two in 2a and one in 2c; with one instance type, the node
group can't put a node in a zone short of it. A second type in `eks.tf`'s `instance_types` (m6g.xlarge or
m8g.xlarge) would.

### 1.7 Gate 1's checks

```sh
# run 2026-12-01: all as expected
aws ec2 describe-instances --filters Name=vpc-id,Values=<vpc> \
  --query 'Reservations[].Instances[].PublicIpAddress' --output text        # empty
aws rds describe-db-instances --db-instance-identifier sdh-claims --query 'DBInstances[0].PubliclyAccessible'  # false
aws eks describe-cluster --name sdh-claims \
  --query 'cluster.{public:resourcesVpcConfig.endpointPublicAccess,logs:logging.clusterLogging[0].types}'
aws guardduty list-detectors
```

D1 §8's checklist, and the network map drawn from what was built (D17 §1 step 8):
`aws ec2 describe-route-tables --filters Name=vpc-id,Values=<vpc>` is the routes as built.

## 2. Time, certificates and secrets

### 2.1 Time

The nodes (Amazon Linux 2023) and the bastion run `chrony` against the Amazon Time Sync Service at 169.254.169.123,
inside the instance's own network; RDS and MSK keep their own time. Check a node, and alert on drift over a second
from the CloudWatch agent's or the collector's host metrics:

```sh
# run 2026-12-01 (as a Run Command instead: aws ssm send-command --document-name AWS-RunShellScript): node and bastion
# both on 169.254.169.123, within a microsecond
aws ssm start-session --target <node-instance-id> --document-name AWS-StartInteractiveCommand \
  --parameters command='chronyc tracking'
```

### 2.2 The CAs and the control APIs' certificates

- **The database's CA:** RDS's bundle for the region, from `https://truststore.pki.rds.amazonaws.com/us-east-2/us-
  east-2-bundle.pem` (the server's certificate is from `rds-ca-ecc384-g1`, `rds.tf`). It becomes
  `ca/postgres-ca.crt` in the key ceremony's folder (§4.3).
- **The broker's CA:** MSK's brokers present certificates from Amazon Trust Services, so `ca/kafka-ca.crt` is
  Amazon's root CAs, from `https://www.amazontrust.com/repository/` (AmazonRootCA1 to 4, in one file).
- **The control APIs' certificates,** for `sdh-control-<stage>.sdh-claims.svc` (CONTROL-API-DEPLOYMENT.md §2.1):
  from the customer's internal CA, never a public one. `secrets.sh` takes them as files (`control/<stage>.crt`,
  `.key`) and makes the `sdh-control-<stage>-tls` Secrets. With cert-manager instead, let it own those four
  Secrets and leave them out of `secrets.sh`'s run (a change to the script, not made: cert-manager is untried with
  the product, §0.3). For the test account, a CA made at the key ceremony (§4.3, step 7) stands in.

Downloading the bundles is a download from AWS's site: check each file's fingerprint against the one AWS publishes
before it goes in the folder.

### 2.3 Secrets

EKS encrypts Secrets with the platform key (`eks.tf`, `encryption_config`); check it, and that no manifest or
ConfigMap holds a secret (D17 gate 2):

```sh
# run 2026-12-01: resources ["secrets"], the platform key
aws eks describe-cluster --name sdh-claims --query 'cluster.encryptionConfig'
```

## 3. The cluster and the platform services

### 3.1 The buckets

`platform/buckets.tf`. Each is `<prefix>-sdh-<pipeline>-<name>`:

| Bucket | Holds | Written by | Read by | Versioning | Object Lock | Noncurrent versions kept |
|---|---|---|---|---|---|---|
| `intake` | what producers deliver, for the landing node to take | producers; landing (claims, moves) | landing | on | — | `recovery_window_days` (35) |
| `bronze` | the landing node's tables: every item as received, encrypted | landing | splitter | on | `object_lock_mode`, 35 days | 35 days |
| `silver` | the split and convert stages' tables | splitter, convert | convert, transform | on | — | 35 days |
| `gold` | the transform stage's FHIR resources | transform | gold readers, through their own roles | on | — | 35 days |
| `backups` | copies made outside RDS: a `pg_dump` before an upgrade or a contract's end, the audit exports | the platform administrator | the restore drill | on | `object_lock_mode`, 35 days | 35 days |
| `audit` | the audit journal's archive: every stage's and control API's entries, copied each minute (HIPAA-OPERATIONS.md §3.4) | every stage, writing new objects only | the auditors (`audit-verify --archive`, `audit-find`), a SIEM if it reads it | on | `object_lock_mode`, `audit_archive_retention_days` (2192, six years: counsel's period) | the lock's period |

Every bucket: SSE-KMS under `alias/sdh-claims-platform` with a bucket key; Block Public Access; ACLs off
(`BucketOwnerEnforced`); a policy refusing requests without TLS or below TLS 1.2, and letting only the platform
administrator's role change versioning, lifecycle, Object Lock or encryption, or delete the bucket; unfinished
uploads removed after a day. The database's point-in-time window, the noncurrent versions' lifetime and the lock
are the same, `recovery_window_days`, because a restore's repair brings deleted table files back from their
versions (DEPLOYMENT.md, "Object store versions").

**Object Lock in compliance mode can't be shortened or removed by anyone, the account's root included,** and a
locked bucket can't be emptied until its versions' retention ends. It is also a limit on erasure: an erased item
stays in a locked version for up to 35 days (RETENTION.md). Production uses `COMPLIANCE`; a test account that must
be emptied at the end uses `GOVERNANCE`, which a role with `s3:BypassGovernanceRetention` can override. Object Lock
on bronze and backups hasn't been tried with the product (HARDENING.md §6); the audit archive's has
(DESIGN.md (jc)).

**The audit bucket is different from the others:** its lock is counsel's retention, six years by default, not the
recovery window, and the stages' roles may write and read it but never delete or overwrite, and nor may anyone
until the period ends. Before applying, settle `audit_archive_retention_days` with counsel and record it in the
change record. **A test account must not use `COMPLIANCE` with six years**: it couldn't be emptied or closed for
six years. Give the test `GOVERNANCE` and `audit_archive_retention_days = 1`. Where the security official prefers
the archive in an account of its own (HIPAA-OPERATIONS.md §3.4, recommended), make the bucket there with the same
settings, grant the stages' roles `s3:PutObject`, `s3:GetObject` and `s3:ListBucket` on it by bucket policy, and
give its location as `AUDIT_BUCKET`.

```sh
# run 2026-12-01: all versioned, aws:kms with a bucket key; bronze and backups locked 35 days; plain HTTP refused
# not yet run with audit: expected versioned, aws:kms, locked for audit_archive_retention_days
for b in intake bronze silver gold backups audit; do
  n="<org>-sdh-claims-$b"
  aws s3api get-bucket-versioning --bucket "$n" --query Status --output text
  aws s3api get-bucket-encryption --bucket "$n" --query 'ServerSideEncryptionConfiguration.Rules[0]'
  aws s3api get-object-lock-configuration --bucket "$n" 2>/dev/null --query ObjectLockConfiguration.Rule
done
aws s3 ls "s3://<org>-sdh-claims-gold" --endpoint-url http://s3.us-east-2.amazonaws.com   # refused: no TLS
```

### 3.2 The database server and `postgres.sql`

`platform/rds.tf` makes the server, `sdh-claims`: RDS for PostgreSQL 18, db.t4g.medium, Multi-AZ, gp3 storage under
the platform key, no public address, reachable on 5432 from the cluster's nodes only, deletion protection on. Its
parameter group, against HARDENING.md §4.1:

| Setting | Value | Why |
|---|---|---|
| `rds.force_ssl` | 1 | TLS only: RDS's `pg_hba` then refuses a connection without it, as `hostssl` lines alone would |
| `ssl_min_protocol_version` | TLSv1.2 | HARDENING.md §4.1 |
| `password_encryption` | scram-sha-256 | no MD5 passwords |
| `max_connections` | 400 (`db_max_connections`) | every stage pod's pools and the control APIs', with room; DEPLOYMENT.md "Sizing". The PoC runs 300 behind PgBouncer |
| `log_connections`, `log_disconnections` | on | HARDENING.md §4.1, to CloudWatch (`postgresql` log) |
| `log_statement` | ddl | role and DDL changes; never `all` or `mod` |
| backups | `backup_retention_period` 35 | point-in-time recovery over the window; RDS keeps the base backups and the WAL |
| CA | `rds-ca-ecc384-g1` | the stages connect with `verify-full` against RDS's bundle (§2.2) |

No PgBouncer: with three nodes, the stages' pools fit. A pipeline that outgrows that adds PgBouncer,
`deploy/reference/pgbouncer/pgbouncer.yaml` (from the PoC's, not yet run in this form), with `POSTGRES_HOST` then
pointing at it. The size for an
initial load is DEPLOYMENT.md's, "Sizing Postgres and Kafka for an initial load": about 250 GiB for 15 million
C-CDA documents; `db_allocated_storage` 100 GiB, growing to 400, is for the test.

**The admin login** is RDS's master user, `sdh_admin`, whose password RDS made and keeps in Secrets Manager under
the platform key. It is used to run `postgres.sql` and for break-glass only; the stages never use it.

**Running `postgres.sql`.** It must run as a role that may make roles and act as each one it makes (it makes the
database owned by the catalog role, and each schema owned by its stage's role). On RDS, `sdh_admin` has
`CREATEROLE` but isn't a superuser, so `CREATE DATABASE … OWNER` and `CREATE SCHEMA … AUTHORIZATION` need it to
have `SET` on each role. On RDS for PostgreSQL 18.3 (2026-12-01), `CREATE ROLE` grants the new role to its maker
not at all, so `createrole_self_grant` has nothing to act on and the first run stopped at `CREATE DATABASE` ("must
be able to SET ROLE"); `sdh_admin` may grant itself `SET`, and `postgres.sql` now does so when it isn't run as a
superuser. `StageRolesIT` runs the file as a superuser, which skips that grant.

From a pod in the platform namespace, `sdh-infra`, with the mirrored `postgres` image (its `psql`, by digest):

```sh
# run 2026-12-01 (sdh-infra made already, §3.4)
kubectl -n sdh-infra apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata: { name: sdh-tools-pg }
spec:
  automountServiceAccountToken: false
  securityContext: { runAsNonRoot: true, runAsUser: 70, seccompProfile: { type: RuntimeDefault } }
  containers:
    - name: psql
      image: <account>.dkr.ecr.us-east-2.amazonaws.com/sdh/mirror/postgres@sha256:<digest>
      command: [sleep, "3600"]
      securityContext: { allowPrivilegeEscalation: false, readOnlyRootFilesystem: true, capabilities: { drop: [ALL] } }
      volumeMounts: [{ name: tmp, mountPath: /tmp }]
  volumes: [{ name: tmp, emptyDir: { medium: Memory } }]
EOF
for f in deploy/reference/postgres.sql deploy/reference/postgres-layout.sql /secure/claims/ca/postgres-ca.crt; do
  kubectl -n sdh-infra exec -i sdh-tools-pg -- sh -c "cat > /tmp/$(basename "$f")" < "$f"
done
db="$(terraform -chdir=deploy/reference/aws/terraform/platform output -raw values_env | sed -n 's/^POSTGRES_HOST=//p')"
aws secretsmanager get-secret-value --query SecretString --output text \
  --secret-id "$(terraform -chdir=deploy/reference/aws/terraform/platform output -raw db_master_secret_arn)" \
  | jq -r .password \
  | kubectl -n sdh-infra exec -i sdh-tools-pg -- sh -c "read -r PGPASSWORD; export PGPASSWORD
      psql -X 'host=$db dbname=postgres user=sdh_admin sslmode=verify-full sslrootcert=/tmp/postgres-ca.crt' \
        -v pipeline=claims -f /tmp/postgres.sql"
```

Then give each stage's login role its password, the one the key ceremony put in the secret store and in
`<stage>.env` (§4.3, step 5), typed at `\password`'s prompt, never on a command line:

In the install test the four passwords were set without a terminal (`kubectl exec -i`): as `\password` does,
the SCRAM-SHA-256 verifier was computed on the workstation from the password in the secret store, and only
`ALTER ROLE … PASSWORD '<verifier>'` sent (`out/run/scram.py`); with `log_statement = ddl` the verifier, not the
password, is in the `postgresql` log, as it is with `\password`.

```sh
# not yet run in this form (the test used the verifiers above)
kubectl -n sdh-infra exec -it sdh-tools-pg -- bash -c "read -rs -p 'sdh_admin password: ' PGPASSWORD; export PGPASSWORD
  psql 'host=$db dbname=sdh_claims user=sdh_admin sslmode=verify-full sslrootcert=/tmp/postgres-ca.crt'"
#   \password landing_claims
#   \password splitter_claims
#   \password convert_claims
#   \password fhir_claims
```

Check: a connection without TLS is refused (`sslmode=disable` gives `no pg_hba.conf entry … no encryption`); each
stage's role can connect to `sdh_claims`; `\dn+` shows each schema owned by its stage's role. **Found 2026-12-01:**
each stage's role can connect to `postgres` (and `template1`) too, by PostgreSQL's default CONNECT for PUBLIC,
which `postgres.sql` revokes on the pipeline's database only; not changed (a finding for KNOWN-GAPS.md).
Delete the pod when done: `kubectl -n sdh-infra delete pod sdh-tools-pg`.

### 3.3 Kafka: users, topics and rights

`platform/msk.tf` makes the broker: three kafka.m7g.large brokers, one a zone, SASL/SCRAM over TLS on 9096 and no
other listener, TLS between brokers, encrypted under the platform key, `auto.create.topics.enable=false`,
`default.replication.factor=3`, `min.insync.replicas=2`, no unclean leader election. kafka.m7g.large is the
smallest MSK offers with Kafka 4.x (kafka.t3.small is refused): DEPLOYMENT.md's sizing for 15 million documents is at least 370 GiB of disk a copy with 30 days' retention.

On MSK a Kafka user is a Secrets Manager secret, `AmazonMSK_sdh-claims_<user>`, holding
`{"username": "<user>-claims", "password": "…"}`. `platform/` makes them empty, for `admin`, `landing`,
`splitter`, `convert`, `transform`, `keda` and each gold reader. In this order:

1. **The passwords,** from the key ceremony (§4.3, step 5), into each secret, from the secret store, not the shell
   history:

   ```sh
   # run 2026-12-01 in this form, the secret store being Secrets Manager (§4.3):
   #   aws secretsmanager get-secret-value --secret-id sdh-claims/ceremony/$u-kafka-password --query SecretString \
   #     --output text | jq -Rc --arg u "$u-claims" '{username: $u, password: .}' \
   #     | aws secretsmanager put-secret-value --secret-id AmazonMSK_sdh-claims_$u --secret-string file:///dev/stdin
   jq -n --arg u landing-claims --rawfile p /dev/stdin '{username: $u, password: ($p | rtrimstr("\n"))}' \
     < <(<read the password from the secret store>) \
     | aws secretsmanager put-secret-value --secret-id AmazonMSK_sdh-claims_landing --secret-string file:///dev/stdin
   ```

2. **Associate them:** `kafka_scram_associated = true` in `terraform.tfvars`, then `terraform apply` (MSK refuses a
   secret without a value). Run 2026-12-01: one resource, two seconds. The brokers take the logins up a minute or
   two later, not all at once (2026-12-04: the admin refused as "invalid credentials" for a minute, then by one
   broker once more): before step 3, wait until `kafka-topics.sh --list` with the admin's login answers.
3. **The admin's own rights.** `allow.everyone.if.no.acl.found` is still `true` (`kafka_acls_enforced = false`), so
   the admin user can give itself rights before ACLs are enforced. From a pod in `sdh-infra` with the mirrored
   `apache/kafka` image (as the `psql` pod above, `runAsUser: 1000`, its Kafka at `/opt/kafka`), with the admin's
   login in `/tmp/admin.properties`, written from standard input. Copy files into this pod with a command after
   `cat` (`sh -c 'cat > /tmp/f; wc -c < /tmp/f'`) and check the size: in the Alpine-based `apache/kafka` image,
   `kubectl exec -i … -- sh -c 'cat > /tmp/f'` alone left the file empty (2026-12-01), which surfaces later as
   "No matching CERTIFICATE entries in PEM file". The broker list is `KAFKA_BROKERS` in `values.env`.

   ```properties
   security.protocol=SASL_SSL
   sasl.mechanism=SCRAM-SHA-512
   sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin-claims" password="…";
   ssl.truststore.type=PEM
   ssl.truststore.location=/tmp/kafka-ca.crt
   ```

   ```sh
   # run 2026-12-01: inside the pod
   A="/opt/kafka/bin/kafka-acls.sh --bootstrap-server $KAFKA_BOOTSTRAP --command-config /tmp/admin.properties"
   $A --add --allow-principal User:admin-claims --operation All --cluster
   $A --add --allow-principal User:admin-claims --operation All --topic '*' --group '*'
   ```

4. **The topics,** with `deploy/reference/kafka-topics.sh` copied into the pod (`kubectl exec -i … -- sh -c 'cat >
   /tmp/kafka-topics.sh'`): each stage's input and the two dead-letter topics, 12 partitions (3 for a DLQ),
   replication factor 3, `min.insync.replicas` 2, 30 days' retention.

   ```sh
   # run 2026-12-01: inside the pod (bash, not sh)
   PIPELINE=claims KAFKA_BOOTSTRAP="$KAFKA_BOOTSTRAP" KAFKA_ADMIN_CONFIG=/tmp/admin.properties bash /tmp/kafka-topics.sh
   ```

   Its first run on an empty broker ended at once with no output and exit 1: under `set -euo pipefail`, the
   `--describe` of a topic not there yet (exit 1) ended the script before the first `--create`. Fixed
   2026-12-01; a second run reports each topic "there".

5. **The stages' rights:** `deploy/reference/kafka-acls.sh` the same way, with `GOLD_READERS` for each approved
   reader. Run 2026-12-01, no gold reader yet.
6. **Enforce:** `kafka_acls_enforced = true`, then `terraform apply` (a new configuration revision, applied to the
   brokers one at a time). Run 2026-12-01: 29 minutes 37 seconds for three brokers.

Check, from the same pod with a stage's login (its `SDH_KAFKA_JAAS` line as `sasl.jaas.config` in a properties file
copied in as above): `convert-claims` may describe `claims.split` and not `claims.landed`. Use
`kafka-get-offsets.sh --topic claims.split`, which needs DESCRIBE only; `kafka-topics.sh --describe` also reads the
topic's settings, which takes DESCRIBE_CONFIGS, so it is refused ("Topic authorization failed") for every stage,
rightly. For `claims.landed` the stage is told no such topic exists: a topic it may not describe is hidden.
`kafka-topics.sh --list` with its login shows its three topics only. An unauthenticated client on 9092, 9094 or
9098 gets no answer (no such listener); as the administrator, `kafka-topics.sh --describe` shows
`ReplicationFactor: 3` for each topic and `kafka-configs.sh --describe --entity-type topics` shows
`min.insync.replicas=2` (with `=1` among the synonyms: Kafka's built-in default, overridden at every level).
Run 2026-12-01, all as said.

Broker logs are in `/sdh/claims/msk-brokers` (HARDENING.md §4.2), but **not the authorizer's denials**
(2026-12-01): after the refusals above, the group held some 10,000 lines in 15 minutes and none from the
authorizer, nor any "Denied". Kafka writes its authorizer's decisions to a logger of its own, which MSK's broker
log delivery doesn't seem to include. A refused stage is seen in its own logs, and in the MSK metrics; a finding for
HARDENING.md §4.2.

**`queue-retention` must match.** The reference settings set each record stage's
`sdh.stage.retention.queue-retention` to `30d`, as the topics keep (since 2026-11-30); a stage checks its registry
retention against it. Change both together.

### 3.4 The images and the platform services

**The images.** Verify each of the vendor's images against `cosign.pub` (each kit's README, "Verify what you
received"), then copy it by digest into the account's ECR, so the nodes pull through the ECR endpoints:

```sh
# run 2026-12-01 (the test's own images, built and signed as below; the mirror as here)
ecr=<account>.dkr.ecr.us-east-2.amazonaws.com
aws ecr get-login-password | crane auth login "$ecr" -u AWS --password-stdin
cosign verify --key cosign.pub --insecure-ignore-tlog=true registry.example.org/sdh/landing-connector@sha256:<digest>
crane copy registry.example.org/sdh/landing-connector@sha256:<digest> "$ecr/sdh/landing-connector"
#   ... split-stage, convert-stage, transform-stage; and into sdh/mirror/: postgres:18.4, apache/kafka:4.2.2, KEDA's
#   three images, cert-manager's four (only with cert-manager, §2.2), otel/opentelemetry-collector-contrib:0.162.0
#   and, for the test only, prom/prometheus:v3.5.0 and an image with curl (§1.4), each by its digest. The nodes are
#   arm64: copy that image alone, its digest the source's own arm64 manifest's, a fraction of the whole index:
#     crane copy --platform linux/arm64 docker.io/library/postgres:18.4@sha256:<index> "$ecr/sdh/mirror/postgres:18.4"
```

`--insecure-ignore-tlog=true`: the vendor's signatures aren't in Sigstore's public log (scripts/sign-release.sh).
`ecr.tf` has no repository for the test's Prometheus or the curl image: make them as the others are (immutable,
under the platform key), with a tag saying they are the test's.

**In the install test** (2026-12-01) the images were this repository's, built for arm64 and pushed with
`SDH_ECR_REGISTRY=$ecr SDH_ECR_PREFIX=sdh SDH_POC_STATE=out/run/images deploy/aws/build-images.sh`, then signed with
a throwaway key standing in for the vendor's. cosign 3 signs without the public log only with
`--use-signing-config=false --tlog-upload=false`; a verify with another key is refused, as it should be:

```sh
# run 2026-12-01
COSIGN_PASSWORD= cosign generate-key-pair
COSIGN_PASSWORD= cosign sign --yes --key cosign.key --use-signing-config=false --tlog-upload=false "$ecr/sdh/landing-connector@sha256:<digest>"
```

The digests go in `values.env` (`LANDING_IMAGE` and the others) with the ECR names. The WSTL set kit's image
(`wstl-set-kit`) isn't copied: the pipeline never runs it. It is for the team that makes WSTL sets, on its own
machines (the kit's guide, `wstl-set guide`).

**KEDA** 2.21.0, from its chart, with its images from the mirror:

```sh
# run 2026-12-01
helm repo add kedacore https://kedacore.github.io/charts
helm install keda kedacore/keda --version 2.21.0 --namespace keda --create-namespace \
  --set image.keda.registry="$ecr" --set image.keda.repository=sdh/mirror/keda \
  --set image.metricsApiServer.registry="$ecr" --set image.metricsApiServer.repository=sdh/mirror/keda-metrics-apiserver \
  --set image.webhooks.registry="$ecr" --set image.webhooks.repository=sdh/mirror/keda-admission-webhooks
```

**Storage.** EKS's own StorageClass, `gp2`, is the in-tree provisioner, which since Kubernetes 1.27 works only
with the EBS CSI driver; `platform/ebs-csi.tf` adds the driver (its role by Pod Identity, the platform key through
EC2 only). Make the default StorageClass, gp3 under the platform key, before anything claims a volume:

```sh
# run 2026-12-01
PLATFORM_KEY_ARN="$(terraform -chdir=deploy/reference/aws/terraform/platform output -raw platform_key_arn)" \
  envsubst '$PLATFORM_KEY_ARN' < deploy/reference/aws/storageclass-gp3.yaml | kubectl apply -f -
```

**The collector** in `sdh-infra`, from `deploy/reference/collector/` (`collector.yaml`'s header): `collector.yaml` with
`collector-base.yaml` and `audit-cloudwatch.yaml`, at `otel-collector.sdh-infra.svc:4318`, where the reference
settings send to. `platform/collector.tf` makes the audit events' log group under the platform key, kept
`audit_log_retention_days` (2192, six years: counsel's period), and the collector's role by Pod Identity, allowed
only to add to it (`iam-cloudwatch.json`); the group's name is `terraform output -raw audit_log_group`, given to
the collector as `SDH_AUDIT_LOG_GROUP` with `AWS_REGION` (the Secret `otel-collector-audit`).
`sdh-infra` is labelled `sdh.smiledigitalhealth.com/infra-client` for the pipeline's namespace to reach it
(`network-policies.yaml`, `to-platform`). On AWS the collector also needs the Pod Identity agent, which its own
policy doesn't allow: `collector-to-pod-identity`, the last policy of `network-policies-aws.yaml`.

```sh
# run 2026-12-01
T="terraform -chdir=deploy/reference/aws/terraform/platform"; C=deploy/reference/collector
kubectl create namespace sdh-infra
kubectl label namespace sdh-infra pod-security.kubernetes.io/enforce=restricted sdh.smiledigitalhealth.com/infra-client=true
kubectl -n sdh-infra create configmap otel-collector --from-file=$C/collector-base.yaml --from-file=audit.yaml=$C/audit-cloudwatch.yaml
kubectl -n sdh-infra create secret generic otel-collector-audit \
  --from-literal=SDH_AUDIT_LOG_GROUP="$($T output -raw audit_log_group)" --from-literal=AWS_REGION=us-east-2
sed -n '/^# The collector.s credentials for CloudWatch/,$p' deploy/reference/aws/network-policies-aws.yaml | kubectl apply -f -
PLATFORM_NAMESPACE=sdh-infra MONITORING_NAMESPACE=sdh-monitoring \
AUDIT_STORE_CIDR="$($T output -raw values_env | sed -n 's/^ENDPOINT_CIDR=//p')" \
  envsubst '$PLATFORM_NAMESPACE $AUDIT_STORE_CIDR $MONITORING_NAMESPACE' < $C/collector.yaml \
  | sed "s|image: otel/opentelemetry-collector-contrib:0.162.0 .*|image: $ecr/sdh/mirror/opentelemetry-collector-contrib@sha256:<digest>|" \
  | kubectl apply -f -
kubectl -n sdh-infra rollout status statefulset/otel-collector
```

Check: an OTLP log posted to `otel-collector.sdh-infra.svc:4318/v1/logs` from a namespace with the label reaches
the audit group. The exporter writes the record's body, attributes and resource, not OTLP's event name; the
stages put the event's name in the body too.

**A Prometheus, for this test only.** `collector-base.yaml` sends metrics to `prometheus.sdh-monitoring.svc`, which
a buyer's monitoring provides (OBSERVABILITY.md §4, §5); nothing in this guide makes one, so without it the metrics
are dropped. For §7 step 8, run one in `sdh-monitoring` before the pipeline starts: `prom/prometheus:v3.5.0` (an
LTS release), copied by digest into `sdh/mirror/` with the others above. It takes the collector's OTLP, holds the
reference rules and their tests, and keeps a week in an `emptyDir`:

```sh
# run 2026-12-01: 4 groups, 9 rules loaded; promtool test rules passes in the pod
kubectl create namespace sdh-monitoring
kubectl label namespace sdh-monitoring pod-security.kubernetes.io/enforce=restricted
cat > out/run/prometheus.yml <<'EOF'
global: { evaluation_interval: 1m }
otlp:
  promote_resource_attributes: [service.namespace, service.instance.id, k8s.pod.name]
rule_files: [/etc/prometheus/rules/prometheus-rules.yaml]
EOF
kubectl -n sdh-monitoring create configmap prometheus --from-file=out/run/prometheus.yml
kubectl -n sdh-monitoring create configmap prometheus-rules \
  --from-file=deploy/reference/prometheus-rules.yaml --from-file=deploy/reference/prometheus-rules.test.yaml
kubectl -n sdh-monitoring apply -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata: { name: prometheus }
spec:
  replicas: 1
  selector: { matchLabels: { app: prometheus } }
  template:
    metadata: { labels: { app: prometheus } }
    spec:
      securityContext: { runAsNonRoot: true, runAsUser: 65534, seccompProfile: { type: RuntimeDefault } }
      containers:
        - name: prometheus
          image: $ecr/sdh/mirror/prometheus@sha256:<digest>
          args: [--config.file=/etc/prometheus/prometheus.yml, --web.enable-otlp-receiver,
                 --storage.tsdb.path=/prometheus, --storage.tsdb.retention.time=7d]
          ports: [{ containerPort: 9090 }]
          resources: { requests: { cpu: 200m, memory: 1Gi }, limits: { memory: 1Gi } }
          securityContext: { allowPrivilegeEscalation: false, capabilities: { drop: [ALL] } }
          volumeMounts:
            - { name: config, mountPath: /etc/prometheus/prometheus.yml, subPath: prometheus.yml }
            - { name: rules, mountPath: /etc/prometheus/rules }
            - { name: data, mountPath: /prometheus }
      volumes:
        - { name: config, configMap: { name: prometheus } }
        - { name: rules, configMap: { name: prometheus-rules } }
        - { name: data, emptyDir: {} }
---
apiVersion: v1
kind: Service
metadata: { name: prometheus }
spec: { selector: { app: prometheus }, ports: [{ port: 9090 }] }
EOF
kubectl -n sdh-monitoring rollout status deploy/prometheus
```

It is the test's, not the reference's: a buyer's monitoring replaces it, and it goes with the cluster at the end.

**Not here, and still owed** (HARDENING.md §6): admission of signed images by digest only (a policy controller,
or Kyverno, with `cosign.pub`), and a CIS benchmark run on the nodes. D17 gate 3 needs both.

## 4. Identity and keys

### 4.1 The stages' identities

`platform/stages.tf` makes a role a stage, `sdh-claims-landing`, `-splitter`, `-convert` and `-transform`, each
associated by Pod Identity with the service account of the same name in `sdh-claims`
(`deploy/reference/k8s/service-accounts.yaml`). Each trust policy takes only Pod Identity, for this cluster, that
namespace and that service account. Each role reaches its own buckets (`stages.tf` lists them) and the platform key
through S3 alone; its rights on the KEKs and signing keys are in those keys' policies (§4.3).

```sh
# run 2026-12-01: landing, splitter, convert, transform (and, outside sdh-claims, otel-collector and the EBS driver)
aws eks list-pod-identity-associations --cluster-name sdh-claims --namespace sdh-claims \
  --query 'associations[].[serviceAccount,associationArn]' --output text
```

### 4.2 People: Cognito and the cluster

`platform/cognito.tf` makes a user pool for the pipeline's staff: MFA required (an authenticator app), no
self-sign-up, recovery by an administrator only, 14-character passwords, a group a permission of
`control-application.yml` (`sdh-viewers`, `sdh-operators` and the others), and one public app client for the
operators' tool, by authorization code with PKCE, its access tokens valid an hour.

```sh
# run 2026-12-01 (the test's own operator; the pool signs in by email, so the user's name is a UUID): by the
# security official's delegate, not the user
pool="$(terraform output -raw cognito_user_pool_id)"
aws cognito-idp admin-create-user --user-pool-id "$pool" --username alex@example.org \
  --user-attributes Name=email,Value=alex@example.org Name=email_verified,Value=true --desired-delivery-mediums EMAIL
aws cognito-idp admin-add-user-to-group --user-pool-id "$pool" --username alex@example.org --group-name sdh-operators
```

The user enrols an authenticator at their first sign-in, at the managed login domain (`terraform output
cognito_login_domain`). The temporary password lasts a day (the pool's setting); to send another, `admin-create-user`
again with `--message-action RESEND` (and the same username), which voids the one before (2026-12-04: twice for the
operator, once for the second data admin). Cognito's access tokens carry `client_id`, not `aud` (IDENTITY-PROVIDER.md §4.4), so the
control APIs' settings change from `control-application.yml`'s, a difference for the change record (§5.1):

```yaml
sdh:
  control:
    auth:
      jwt:
        issuer-uri: "https://cognito-idp.us-east-2.amazonaws.com/<user-pool-id>"   # IDP_ISSUER_URI
        audience: "<operators' app client ID>"                                     # IDP_AUDIENCE
        audience-claim: client_id
        principal-claim: sub
        roles-claim: "cognito:groups"
        mfa: { amr: [mfa] }
```

The pods fetch the issuer's keys through the firewall (`egress_domains`), and the control pods need the network
policy `control-to-issuer` for it (§5.3). Cluster access is by EKS access entries (`cluster_admin_role_arns`), for
roles assumed through SSO with MFA; `kubectl exec` into `sdh-claims` for named staff only (IDENTITY.md §3.2).

### 4.3 The key ceremony

It makes the pipeline's KMS keys, and fills the folder `deploy/reference/k8s/secrets.sh` reads, which that script's
header lists. **Who:** two key custodians (one applies, one witnesses) and the platform administrator, who makes
the inbox key pairs and the passwords and runs `secrets.sh`. **Where:** a managed workstation with no other use
that day, its disk encrypted, the folder on a volume that is wiped afterwards; nothing goes to a shared drive or a
chat. The record of the ceremony (who, when, each key's ARN and each public key's fingerprint, never a private key
or password) goes with the change record. KEYS.md §2 lists every key; §4 the policies.

**Step 1, the KMS keys,** as the custodians' role, assumed with MFA. `keys/` makes the three KEKs (symmetric,
rotation yearly) and the four stages' signing keys (`ECC_NIST_P256`, sign only), with policies that name the
stages' roles (they must exist: `platform/` first) and leave out the account root. A pipeline that keeps the access
log or the lockbox (`sdh.compliance.jurisdictions` set) needs two more KEKs, `access-subjects` and `restrictions`:
set `privacy_keks = true` in `terraform.tfvars` (added 2026-12-22, not yet applied on the test account):

The custodians' role reads no IAM and has no S3 of its own (on the test account, the permission set
`AWSKeyManagementServicePowerUser`): `keys/` takes the stages' roles from `platform/`'s output, and its state is in
a bucket of its own whose policy lets the custodians' role alone write it, made first by the platform
administrator (`<cust>` is the custodians' role ARN, with its path):

```sh
# run 2026-12-01: as the platform administrator's role
b=<org>-sdh-keys-state
aws s3api create-bucket --bucket "$b" --create-bucket-configuration LocationConstraint=us-east-2
aws s3api put-bucket-versioning --bucket "$b" --versioning-configuration Status=Enabled
aws s3api put-public-access-block --bucket "$b" --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws s3api put-bucket-policy --bucket "$b" --policy '{"Version":"2012-10-17","Statement":[
  {"Sid":"TLSOnly","Effect":"Deny","Principal":"*","Action":"s3:*","Resource":["arn:aws:s3:::'"$b"'","arn:aws:s3:::'"$b"'/*"],
   "Condition":{"Bool":{"aws:SecureTransport":"false"}}},
  {"Sid":"CustodiansList","Effect":"Allow","Principal":{"AWS":"<cust>"},"Action":["s3:ListBucket","s3:GetBucketVersioning"],
   "Resource":"arn:aws:s3:::'"$b"'"},
  {"Sid":"CustodiansState","Effect":"Allow","Principal":{"AWS":"<cust>"},"Action":["s3:GetObject","s3:PutObject","s3:DeleteObject"],
   "Resource":"arn:aws:s3:::'"$b"'/*"},
  {"Sid":"OnlyCustodiansWriteState","Effect":"Deny","Principal":"*","Action":["s3:PutObject","s3:DeleteObject","s3:DeleteObjectVersion"],
   "Resource":"arn:aws:s3:::'"$b"'/*","Condition":{"ArnNotEquals":{"aws:PrincipalArn":"<cust>"}}}]}'
terraform -chdir=deploy/reference/aws/terraform/platform output -json stage_role_arns   # for keys' tfvars
```

An administrator with `s3:PutBucketPolicy` can still change that policy: the separation is as good as the
platform administrator's own rights allow.

```sh
# run 2026-12-01: as the key custodians' role. gold_reader_role_arns: the same list as in platform's tfvars, since
# 2026-12-23, where it also decides who may read the gold bucket's objects
cd deploy/reference/aws/terraform/keys
cat > <record>/keys.tfvars <<'EOF'
pipeline                = "claims"
account_id              = "<account>"
key_custodians_role_arn = "arn:aws:iam::<account>:role/<path>/<key-custodians>"
gold_reader_role_arns   = []
stage_role_arns = {
  landing   = "arn:aws:iam::<account>:role/sdh-claims-landing"
  splitter  = "arn:aws:iam::<account>:role/sdh-claims-splitter"
  convert   = "arn:aws:iam::<account>:role/sdh-claims-convert"
  transform = "arn:aws:iam::<account>:role/sdh-claims-transform"
}
EOF
printf '%s\n' 'bucket = "<org>-sdh-keys-state"' 'key = "sdh-claims/keys.tfstate"' 'region = "us-east-2"' \
  'use_lockfile = true' 'encrypt = true' > <record>/keys.backend.hcl
terraform init -backend-config=<record>/keys.backend.hcl
terraform plan -var-file=<record>/keys.tfvars -out <record>/keys.plan && terraform apply <record>/keys.plan
aws kms list-aliases --query "Aliases[?starts_with(AliasName, 'alias/sdh-claims-')].AliasName" --output text
```

Check: the platform administrator is refused `kms:DescribeKey` on a KEK (no root statement), and the custodians
`kms:Encrypt`.

Eight aliases: `alias/sdh-claims-landed-items`, `-records`, `-fhir`, `alias/sdh-claims-<stage>-signing` for
`landing`, `splitter`, `convert` and `transform`, and `alias/sdh-claims-accounting`, the accounting key, which the
landing node alone signs closed accounting periods' reports with (HIPAA-OPERATIONS.md §3.5; the run of
2026-12-04 made seven: the accounting key came after it). Export its public half into the ceremony's record, with
its fingerprint: it is what anyone checks a closed period's report with.

```sh
# not yet run: as the key custodians' role
aws kms get-public-key --key-id alias/sdh-claims-accounting --query PublicKey --output text \
  | base64 -d | openssl pkey -pubin -inform DER -out <record>/accounting-public.pem
openssl pkey -pubin -in <record>/accounting-public.pem -outform DER | sha256sum
```

**When the aliases are still taken** by an earlier `keys/` whose keys are pending deletion (`AlreadyExistsException`;
a key policy from before `kms:DeleteAlias` was given leaves them for the 30 days), move them onto the new keys
instead of waiting. KMS allows `UpdateAlias` from a key pending deletion; it needs `kms:UpdateAlias` on the alias in
the custodians' IAM policy (`AWSKeyManagementServicePowerUser` has `DeleteAlias` but not `UpdateAlias`; part 3 of
the test added it inline on the permission set, for `alias/sdh-claims-*` only). The aliases' `for_each` is over the
keys, so make the keys first, then import the aliases, then apply the rest, which updates each in place:

```sh
# run 2026-12-04 (part 3): as the key custodians' role
terraform plan -var-file=<record>/keys.tfvars -target=aws_kms_key.kek -target=aws_kms_key.signing -out <record>/keys-a.plan
terraform apply <record>/keys-a.plan                                         # 7 keys
for k in landed-items records fhir; do
  terraform import -var-file=<record>/keys.tfvars "aws_kms_alias.kek[\"$k\"]" "alias/sdh-claims-$k"; done
for s in landing splitter convert transform; do
  terraform import -var-file=<record>/keys.tfvars "aws_kms_alias.signing[\"$s\"]" "alias/sdh-claims-$s-signing"; done
terraform plan -var-file=<record>/keys.tfvars -out <record>/keys-b.plan      # 7 to change: target_key_id only
terraform apply <record>/keys-b.plan
```

**Steps 2 to 8 in the install test** (2026-12-01) ran as one script, `out/run/ceremony.sh` (not in the repository):
each password and passphrase from `aws secretsmanager get-random-password --exclude-punctuation` (no quote or
backslash to break the JAAS line) straight into its secret, `sdh-claims/ceremony/<name>` under the platform key,
and its file, never printed; the private keys (inbox keys, control keys, the test CA's) kept as secrets too, so
the folder can be made again from them; the folder under `out/run/secure/`, git-ignored. It refused to start if
the folder or any of those secrets existed. 22 secrets; 28 files, as step 8 counts. The commands below are as
run there.

**Step 2, the folder:**

```sh
# run 2026-12-01
umask 077
d=/secure/claims
mkdir -p "$d"/{ca,control,landing,splitter,convert,transform}
```

**Step 3, the signing keys' public halves,** exported once (a custodian may read a public half; KEYS.md §4.1: no
stage reads another's), each into the next stage's keys:

```sh
# run 2026-12-01: as the key custodians' role
pub() {  # <signing alias stage> <file>
  aws kms get-public-key --key-id "alias/sdh-claims-$1-signing" --query PublicKey --output text \
    | base64 -d | openssl pkey -pubin -inform DER -out "$2"
}
pub landing   "$d/splitter/landing-signer.pem"
pub splitter  "$d/convert/split-signer.pem"
pub convert   "$d/transform/convert-signer.pem"
```

The transform stage's public half is for the gold readers and `audit-verify`: `pub transform transform-signer.pem`,
given to the data consumer owner.

**Step 4, the inbox key pairs** of the split, convert and transform stages (EC P-256, the private half encrypted
PKCS#8 under a passphrase), and the gold readers' public key from the data consumer owner, who keeps its private
half (in the test, a key pair made at the ceremony stands in, its private half kept as a secret for §7). Each passphrase is new, from the secret store's generator, kept there, and put in the stage's `.env`:

```sh
# run 2026-12-01
inbox() {  # <stage>: reads the passphrase on standard input
  local pass; read -rs pass
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 \
    | openssl pkcs8 -topk8 -v2 aes-256-cbc -v2prf hmacWithSHA256 -passout fd:3 -out "$d/$1/inbox.pem" 3<<<"$pass"
  openssl pkey -in "$d/$1/inbox.pem" -passin fd:3 -pubout -out "$d/$1/inbox-public.pem" 3<<<"$pass"
  printf 'SDH_CRYPTO_KEYS_INBOX_PASSPHRASE=%s\n' "$pass" >> "$d/$1.env"
}
for s in splitter convert transform; do inbox "$s" < <(<read stage $s's passphrase from the secret store>); done
# Each sender seals to the next stage's inbox:
cp "$d/splitter/inbox-public.pem"  "$d/landing/splitter-inbox.pem"
cp "$d/convert/inbox-public.pem"   "$d/splitter/recipient.pem"
cp "$d/transform/inbox-public.pem" "$d/convert/recipient.pem"
cp <gold readers' public key>      "$d/transform/recipient.pem"
fp() { openssl pkey -pubin -in "$1" -outform DER | sha256sum | cut -d' ' -f1; }
printf 'INBOX_SHA256=%s\nCONVERT_INBOX_SHA256=%s\nRECIPIENT_SHA256=%s\nCONSUMER_SHA256=%s\n' \
  "$(fp "$d/splitter/inbox-public.pem")" "$(fp "$d/convert/inbox-public.pem")" \
  "$(fp "$d/transform/inbox-public.pem")" "$(fp "$d/transform/recipient.pem")" > /secure/claims-fingerprints.env
```

The four fingerprints go in `values.env` (they are public), and in the ceremony's record.

**Step 5, the logins.** A database password for each stage's role and a Kafka password for each Kafka user, each
new from the secret store's generator and kept there. Each goes three places: the database (`\password`, §3.2) or
MSK's secret (§3.3), and the stage's `.env`:

```sh
# run 2026-12-01: for each stage, with its database role and Kafka user
#   landing:   landing_claims,  landing-claims
#   splitter:  splitter_claims, splitter-claims
#   convert:   convert_claims,  convert-claims
#   transform: fhir_claims,     transform-claims
env_login() {  # <stage> <kafka user>: reads the database password, then the Kafka password, on standard input
  local db kafka; read -rs db; read -rs kafka
  printf 'SDH_LEASE_JDBC_PASSWORD=%s\n' "$db" >> "$d/$1.env"
  printf 'SDH_KAFKA_JAAS=org.apache.kafka.common.security.scram.ScramLoginModule required username="%s" password="%s";\n' \
    "$2" "$kafka" >> "$d/$1.env"
}
env_login landing landing-claims < <(<read both from the secret store, one a line>)
#   ... and splitter, convert, transform; then KEDA's login, which only describes (kafka-acls.sh):
printf 'username=keda-claims\npassword=%s\n' "$(<read keda's Kafka password from the secret store>)" > "$d/keda.env"
```

Each stage's `.env` then holds exactly what `secrets.sh` checks for: `SDH_LEASE_JDBC_PASSWORD` and `SDH_KAFKA_JAAS`,
and for the three stages with an inbox, `SDH_CRYPTO_KEYS_INBOX_PASSPHRASE`.

**Step 6, the CAs:** RDS's bundle as `ca/postgres-ca.crt`, Amazon's roots as `ca/kafka-ca.crt` (§2.2). AWS
publishes no fingerprint file for either; Amazon's roots were checked against the workstation's own trust store
(`/etc/ssl/certs/Amazon_Root_CA_<n>.pem`, `openssl x509 -noout -fingerprint -sha256`), and RDS's bundle (three CAs on
2026-12-01) by `verify-full` against the server (§3.2).

**Step 7, the control APIs' certificates,** one a control API, `control/landing`, `split`, `convert` and
`transform` (`.crt`, `.key`), each for its Service's name, `sdh-control-<stage>.sdh-claims.svc`, and the name the
ingress reaches it by. From the customer's internal CA; on the test account, from a CA made here, whose key goes
to the secret store and whose certificate the operators' tool trusts:

```sh
# run 2026-12-01: test account only
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 365 \
  -subj "/O=<org> test/CN=sdh-claims test CA" -keyout /secure/claims-ca.key -out /secure/claims-ca.crt
for s in landing split convert transform; do
  n="sdh-control-$s.sdh-claims.svc"
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=$n" -keyout "$d/control/$s.key.tmp" \
    -out "$d/control/$s.csr"
  openssl pkcs8 -topk8 -nocrypt -in "$d/control/$s.key.tmp" -out "$d/control/$s.key" && rm "$d/control/$s.key.tmp"
  openssl x509 -req -in "$d/control/$s.csr" -CA /secure/claims-ca.crt -CAkey /secure/claims-ca.key \
    -CAcreateserial -days 90 -out "$d/control/$s.crt" \
    -extfile <(printf 'extendedKeyUsage=serverAuth\nsubjectAltName=DNS:%s,DNS:%s.cluster.local\n' "$n" "$n")
  rm "$d/control/$s.csr"
done
```

Each certificate goes in the certificate register (D17 §2 step 3), with its expiry.

**Step 8, check and load.** Every file readable by its owner alone; then `secrets.sh` (§5.2) checks the folder
again before it applies anything. Afterwards, the folder is wiped: every secret in it is in the secret store, and
`secrets.sh` can be run again from a new folder filled from there.

```sh
# run 2026-12-01
find "$d" -type f ! -perm 600 -exec chmod 600 {} +
find "$d" -type f | sort     # as secrets.sh's header lists: 2 CAs, 13 key files, 4 .env, 8 control files, keda.env
```

**Not in this ceremony:** the operators' sealing keys, made by each operator on their own workstation and
registered by someone else (CONTROL-API-DEPLOYMENT.md §7), and the producers' result keys (the onboarding
checklist, KNOWN-GAPS.md §8).

### 4.4 Break-glass

The break-glass users of IDENTITY.md §6: a Cognito user in `sdh-break-glass`, its password and authenticator seed
sealed, its sign-in alerting; and the RDS master secret, whose reads alert likewise. Try each once, then reseal it.

`platform/break-glass.tf` makes the alerts, both to the SNS topic `security_alerts_topic_arn`, which the SIEM or
pager subscribes to (or `security_alert_emails`):

- **A sign-in by a member of `sdh-break-glass`:** Cognito's post-authentication trigger looks up the user's groups and
  logs the member's sub to `/sdh/<pipeline>/break-glass-sign-ins`, where a metric filter and alarm publish it. Not
  from CloudTrail: Cognito's managed login events there (`login_POST`, `mfa_totp_POST`, `Token_POST`) don't name the
  user (found 2026-12-01). A failed lookup alerts too and lets the sign-in through, as every sign-in runs the trigger.
- **A read of the RDS master secret:** an EventBridge rule on CloudTrail's `GetSecretValue` for it. EventBridge
  passes read-only events only to a rule in state `ENABLED_WITH_ALL_CLOUDTRAIL_MANAGEMENT_EVENTS`, and a new rule
  may miss the first minute or two.

```sh
# run 2026-12-01: by the security official's delegate; the holder signs in once, then seals what they set
pool="$(terraform output -raw cognito_user_pool_id)"
aws cognito-idp admin-create-user --user-pool-id "$pool" --username break-glass@example.org \
  --user-attributes Name=email,Value=break-glass@example.org Name=email_verified,Value=true --desired-delivery-mediums EMAIL
aws cognito-idp admin-add-user-to-group --user-pool-id "$pool" --username break-glass@example.org --group-name sdh-break-glass
```

The holder's first sign-in sets the password and enrols the authenticator (by its key, typed in, so no copy stays in
a phone's backup); both are then sealed, and the authenticator entry deleted. Sign in with `prompt=login` on the
authorize request (the test's `out/run/gate5.sh` does): otherwise a browser holding someone's Cognito session signs
that person in again without asking, and no trigger runs.

**Run 2026-12-01: both alerted.** The break-glass user's sign-ins (20:21 and 20:24 UTC) were each logged by sub; the
alarm went to ALARM 97 seconds after the first and published to the topic. Its control API calls were refused
(`control.compliance … permission=pipeline.view decision=denied`: it holds `phi.break-glass` only). The operator's
fresh sign-in ran the trigger too and logged nothing. A read of the master secret: matched, published, no failure.
Limits, for the change record: the alarm publishes once per ALARM state, so a second sign-in while it is in ALARM
(the 20:24 one) sends nothing new, though both are in the log; and a sign-in by an existing Cognito session (an
hour by default) runs no trigger, so only the session's first sign-in alerts.

## 5. The pipeline

### 5.1 The settings and values

Fill in `values.env` (`deploy/reference/README.md`, "Deploying"): `terraform output -raw values_env` gives the
platform's lines, the key ceremony the four fingerprints, the image copy (§3.4) the images by digest; retention and
the WSTL set are the change record's. The set comes as the bundle its reviewers signed: verify it (UPGRADES.md
§3.4), then give it as `WSTL_BUNDLE` and the reviewers' public keys as `WSTL_SIGNERS`, so each transform pod checks
the signature at every start. The rest stays as the reference has it, except, each recorded with why:

- **the control APIs' JWT settings** for Cognito (§4.2), in `k8s/control-application.yml`;
- **`AUDIT_BUCKET`**, from `values_env` (§3.1's `audit` bucket, or the separate account's): each stage's settings
  name it as `sdh.telemetry.journal.archive.location`, `s3://${AUDIT_BUCKET}/${PIPELINE}`. Under the hipaa profile
  a stage refuses to start without it (`audit-archive`), or if the bucket has no Object Lock with a default
  retention (`audit-archive-lock`);
- **the accounting settings** (`sdh.accounting.*`, HIPAA-OPERATIONS.md §3.5): the reference counts UTC days every
  15 minutes, each stage into `control_${PIPELINE}` (`sdh.control.shared-schema`, also on its workers). A buyer who
  reconciles by its own time zone, or wants a loss seen within the hour, sets `zone` or `length`, **the same in
  every stage's settings**, and records why. The landing node's settings also name the accounting key
  (`sdh.accounting.key`, `alias/sdh-${PIPELINE}-accounting`, §4.3), which closes each period with a signed report
  kept in the audit bucket: **its Object Lock retention must be at least six years** (2,190 days), or the buyer's
  longer rule;
- **the data boundary,** if you set one: the block of DATA-BOUNDARY-GUIDE.md §5, the same in the four stages'
  settings. Here only `cluster` needs declaring, with this region: RDS's, MSK's and Cognito's host names tell theirs.
  Add any collector or source outside the cluster that isn't AWS's. The rights it needs are in `platform/` and
  `keys/`;
- **security labels and the lockbox,** if the pipeline needs them (PRIVACY-RUNBOOK.md §3, in that order): the
  jurisdictions on the transform stage; `sdh.crypto.keys.restrictions-kek` (`alias/sdh-${PIPELINE}-restrictions`)
  on the transform stage and its control Deployment; `restrictions-schema` uncommented on split and convert (the
  reference's `postgres-layout.sql` already grants their logins the register's reader role); `sdh.labels` the same
  on the three stages. For a consent feed: a prefix the consent system alone writes (in a bucket of the buyer's or
  the custodian's, the transform role given read on that prefix only), the consent system's public key in a
  Secret mounted for `consent-feed.signers`, and `consent-feed` uncommented. Each gold reader's login is
  granted `restrictions_reader_${PIPELINE}`;
- **`network-policies.yaml`'s `to-platform`** keeps its ports: the collector in `sdh-infra` is the only platform
  service in the cluster here, and §5.3 adds what RDS, MSK and S3 need.

`control-application.yml` is filled in by `render.sh` like the rest, so the Cognito lines of §4.2 go into the
rendered copy (`out/claims/control-application.yml`) before the apply, and that copy is the change record's.

**In the install test** (2026-12-01) the values were made from those sources (30 names, the same as `values.env`'s),
with these the test's own: retention 2190d for each stage and as the maximum (the reference's example; the test has
no records policy); the transformer's US Core test set (`transform-stage/target/test-sets/us-core.tar.gz`) as
`WSTL_SET` with its `set-digest`, unsigned, so pinned by digest only; `INGRESS_NAMESPACE` the reference's
`ingress-internal`, since the guide makes no ingress ("Findings while writing", "Not covered").

### 5.2 Render, the Secrets, apply

As `deploy/reference/README.md`, "Deploying", steps 2 to 7:

```sh
# run 2026-12-01
deploy/reference/k8s/render.sh claims.env out/claims
kubectl apply -f out/claims/namespace.yaml
deploy/reference/k8s/secrets.sh claims /secure/claims
kubectl apply -k out/claims
```

Step 5 there, associating the service accounts, was done by `platform/` (§4.1). Apply §5.3 straight after: until
then the stages can't reach RDS, MSK or S3.

Found in the install test (2026-12-01), both fixed:

- **`secrets.sh` stopped at KEDA's Secret:** `kubectl create secret` takes `--from-env-file` alone, with no
  `--from-file` or `--from-literal` beside it. It now writes the login's two values to files in a private temporary
  folder.
- **The transform stage and its control API didn't start:** "KEK alias/sdh-claims-records is not usable: AWS KMS
  Encrypt failed". `keys/` gives the transform role Decrypt only on the records KEK, as KEYS.md §1 says, but every
  record stage probed the records KEK with a wrap at startup, and the control API wrapped break-glass results with
  it. Each now uses the stage's own KEK, the sink's (the FHIR KEK for transform), and only unwraps with the records
  KEK. The AWS PoC never met this: its transform role may Encrypt with both KEKs.

Found 2026-12-04 (part 3), fixed since (DESIGN.md (hm)): **the transform pod failed its first start and restarted once.** It opened
its input table in silver before convert had made it, so it tried to create it, and S3 refused the write (transform
may only read silver). On the restart convert had made it; no error since. A reader shouldn't create a table its
writer owns. Now a reader waits for its input table ("Waiting for table …" in its log) and isn't ready until its
writer has made it.

With both fixed, the four images rebuilt and applied: landing's two pods (active and standby), one pod of each scaled
stage, two of each control API, all ready with no restarts, and the three ScaledObjects ready.

### 5.3 The network policies on AWS

`network-policies.yaml` lets the stages reach Postgres and the broker as pods of the platform namespace, on 9094,
and AWS's services through interface endpoints. Here RDS and MSK are in the private subnets on 5432 and 9096, S3 is
reached by its gateway endpoint at S3's own addresses, and the control APIs fetch Cognito's keys through the
firewall. `deploy/reference/aws/network-policies-aws.yaml` adds the first and the last; `to-s3` is made from S3's
prefix list in the region, as the AWS PoC's harness does:

```sh
# run 2026-12-01
eval "$(terraform -chdir=deploy/reference/aws/terraform/platform output -json network_policy_values \
  | jq -r 'to_entries[] | "export \(.key)=\(.value)"')"
PIPELINE=claims envsubst '$PIPELINE $PRIVATE_CIDR $VPC_CIDR' < deploy/reference/aws/network-policies-aws.yaml \
  | kubectl apply -f -
pl="$(aws ec2 describe-managed-prefix-lists --filters Name=prefix-list-name,Values=com.amazonaws.us-east-2.s3 \
  --query 'PrefixLists[0].PrefixListId' --output text)"
aws ec2 get-managed-prefix-list-entries --prefix-list-id "$pl" --query 'Entries[].Cidr' --output json \
  | jq '{apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy",
         metadata: {name: "to-s3", namespace: "sdh-claims"},
         spec: {podSelector: {}, policyTypes: ["Egress"],
                egress: [{to: [.[] | {ipBlock: {cidr: .}}], ports: [{port: 443}]}]}}' \
  | kubectl apply -f -
```

S3's prefix list can change; recheck it at each review of the network map.

### 5.4 Gate 5

D17 §5's: `GET /api/v1/compliance` on each stage shows no finding and no waiver. Through a port-forward to each
control Service, with a token from Cognito (IDENTITY-PROVIDER.md §6):

Cognito has no device authorization grant (IDENTITY-PROVIDER.md §6.1's way): the token comes by the operators'
client's code flow with PKCE, to its loopback callback (`http://localhost:8400/callback`). With the browser on
another machine than the shell, the callback page fails to load but its address holds the code, which the shell
takes, pasted, once, within minutes. In the install test `out/run/gate5.sh` did that, kept the token in memory, and
made each call below with and without it.

```sh
# run 2026-12-01 (by gate5.sh, for each of the four stages)
kubectl -n sdh-claims port-forward svc/sdh-control-landing 9443:8443 &
curl -sS --cacert /secure/claims-ca.crt --resolve sdh-control-landing.sdh-claims.svc:9443:127.0.0.1 \
  -H "Authorization: Bearer $TOKEN" https://sdh-control-landing.sdh-claims.svc:9443/api/v1/compliance | jq
```

**Run 2026-12-01: passed.** Each stage's startup log says "Compliance profile hipaa: passed, 0 waived". Each
control API answered the operator's call (`control.compliance … permission=pipeline.view decision=allowed
result=ok`) and refused the call without a token (`control.unauthenticated … reason=no-credential`), both in its
audit. The first sign-in got "Login pages unavailable" until the client had a managed login branding style (fixed
in `cognito.tf`). `admin-get-user` then lists no MFA setting for the user, though the pool requires an authenticator
and the control APIs, which require `amr` `mfa`, took the token.

**Run 2026-12-04 (part 3): passed** the same way, on a pool made afresh: each control API audited one allowed
`control.compliance` and one refused `control.unauthenticated`. The first temporary password went unused and was
sent again (`admin-create-user --message-action RESEND`, which voids the first).

**With a data boundary, not yet run on this platform:** the same call to `/api/v1/locations` at any one stage lists
all four (`missing` empty, `sameBoundary` true), each bucket and key `found` in this region and `inside`. Then follow
DATA-BOUNDARY-GUIDE.md §6: RDS's backups, the collector's audit store and the logs' region are yours to add.

### 5.5 Accounting, before real documents

The pipeline accounts for every document by period on its own once the settings of §5.1 and the key of §4.3 are
in place (HIPAA-OPERATIONS.md §3.5). Before real documents, the buyer also decides and sets up:

1. **The reviewers.** Put the operations lead and the privacy official, or a named delegate, in
   `sdh-accounting-reviewers` (§4.2): at least two people, or a period with an unexplained line can never be signed
   off. Write down who does the daily review, and who stands in for them.
2. **The producers.** For each intake, agree with its producer what it declares (a manifest beside files, batch
   headers on pushes, attributes on queue messages; HIPAA-OPERATIONS.md §3.5) and set `sdh.landing.declarations` on
   the landing node: `allowed` (the default) or `required`. Record each agreement with the intake.
3. **The loader.** If the buyer's FHIR loader will report what its server accepted, give it a service identity of
   its own: a client certificate, on the transform stage's mTLS control Deployment (CONTROL-API-DEPLOYMENT.md
   §2.3), since a Cognito token without a person's MFA is refused. Map it to `sdh-fhir-loader`
   (`accounting.deliver` only) in that Deployment's `control-application.yml`, and set `sdh.accounting.receipts` on
   the transform stage: `optional` until it reports, then `required`.
4. **The alerts.** Route `SdhAccountingPeriodLate` and `SdhAccountingPeriodUnacknowledged` (§6) to the operations
   lead, and record who.
5. **The duties.** Put the daily and weekly reviews and the quarterly drill in the buyer's calendar
   (HIPAA-OPERATIONS.md §1.1, ACCOUNTING-RUNBOOK.md).
6. **Proof, after §7's load:** a period of the load closes `CLOSED` within about half an hour of its end
   (`GET /api/v1/accounting/periods`), its signed report is in the audit bucket under `accounting/`, and the first
   drill (ACCOUNTING-RUNBOOK.md §7) on that period answers `CAUGHT`. Keep the answers with the install record.

## 6. Observability and the audit trail

As D17 §6 and OBSERVABILITY.md: the collector of §3.4 with its three pipelines, the audit events to a store the
pipeline's staff can't change, `prometheus-rules.yaml`'s alerts (or their equivalent in the SIEM), and the weekly
`audit-verify --archive` (HIPAA-OPERATIONS.md §3.2). The audit archive (§3.1's `audit` bucket) is the locked copy
of the journal the stages make themselves; the SIEM stays the daily watch. Route `SdhAuditArchiveBehind` (a page:
the archive more than 10 minutes behind) to the people the security official names, and the accounting alerts as
§5.5 says, and record who. On AWS, the control plane's, RDS's, MSK's, the firewall's and the VPC's logs are already in
CloudWatch (§1.5); the SIEM takes those too. An export to a collector over `https://` with a private CA is untried
(KNOWN-GAPS.md §6).

**Run 2026-12-01: `audit-verify` passed** on every stage, through the control API (`GET /api/v1/audit/verify`) by
the operator signed in with `sdh-auditors` (`audit.read`), during §7 step 6's load: `changed: 0` and seals
checked on all four, over 31,864 entries (landing, 12 chains), 74,330 (split, 25), 10,748 (convert, 32) and 22,905
(transform, 22). The warnings were the expected ones (HIPAA-OPERATIONS.md §2.7): `UNSEALED_TAIL` on each running
pod's chain (entries since its last seal) and on each CLI run's chain, which is unsealed by design (40 of them,
the load's sampler running `status`), and `UNCLOSED` on the quiet control pods' chains and on the two landing
pods lost with §7 step 2's terminated node. No tampering kind on any chain.

## 7. Acceptance, with synthetic data

D17 §7's steps, on AWS:

1. **Land synthetic documents** into the intake bucket: `aws s3 cp <sample> s3://<org>-sdh-claims-intake/claims/`
   (the intake's `path`, `/${PIPELINE}`), then follow each to gold (`sdh-admin status` in a stage's pod, the
   stages' metrics). A file is landed once unchanged for `settle` (2 minutes by default).

   **Run 2026-12-01** with `load-inputs.py … smoke1 1 1 …` (the 33 test documents once, one of each error input:
   38 files). All 38 landed within 4 minutes; split 36 complete and 2 failed (the truncated batch, the UTF-16
   document); convert 1 record failed (the bad-doc batch); transform 19 failed records (the 15 test documents with
   an error in mapping's baseline, the 3-document batch, one of the bad-doc batch's two), the rest complete. An item
   with an open failure shows "in progress" in `status` until an operator acts on it.
2. **Operations, resilience and capacity** as D17 §7 steps 3, 4 and 6: delete a stage's pod, then drain and
   terminate a node (`aws ec2 terminate-instances`: the node group replaces it), while documents land; nothing is
   lost or duplicated. Delete §3.2's and §3.3's tools pods first (or drain with `--force`): a bare pod stops
   `kubectl drain`.

   **Run 2026-12-01** with 670 files (`load-inputs.py … resil1 20 2 …`): a transform pod deleted while they landed;
   then the us-east-2c node, whose drain was refused by the Kafka tools pod, terminated undrained with convert,
   splitter, a landing pod and two control pods on it, a harder loss than a drain. The replacement node was ready in
   3 minutes 15 seconds, every pod running a minute later. All 708 items (with step 1's) reached every stage, once,
   with exactly the failures the inputs make. **Capacity:** KEDA asked for 3 split, 3 convert and 4 transform pods
   (1.6 CPU each) and 3 transform pods stayed `Pending`: three m7g.xlarge don't hold the KEDA maxima, there is no
   node autoscaler, and a new account's 16 vCPUs (§1.2) allow no fourth node.
3. **The restore drill** (HIPAA-OPERATIONS.md §7): restore RDS to a point in time into a new instance
   (`aws rds restore-db-instance-to-point-in-time --source-db-instance-identifier sdh-claims
   --target-db-instance-identifier sdh-claims-restore --use-latest-restorable-time`, into the same subnet group and
   security group), point a scratch copy of the stages at it, run the restore check and repair, and time it
   against the RTO.

   **Run 2026-12-01: passed,** with T 21:25 UTC, in the middle of step 6's load (its slice 01 being worked), on a
   scratch copy: each stage's control API alone (`sdh-control-<stage>-restore`, one replica, the stage's own service
   account, Secret and settings with the database host replaced; its own label, Service and a policy to the token
   issuer, so nothing live selects it; no workers, whose work would land in the live buckets), on the restored
   instance (single-AZ, deletion protection off). The two data admins were the operator and a second test user.
   - RDS restored in 8 min 13 s; the scratch control APIs were up 30 s after they were applied.
   - The first `GET /restore/check` was `whole: false` on every stage: every stage's main table `unloadable` (and
     its own KEK "not found", read from the table's metadata). The tables keep 100 metadata files and delete the
     older at each commit (`IngestTables`), so on a pipeline committing every few seconds T's were deleted minutes
     after T: **on a busy pipeline every table is unloadable for any T more than minutes back.** HIPAA-OPERATIONS.md
     §7 step 4 treats that as the rare case (an erasure since T), with a step by hand per table: the catalog's
     `metadata_location` (one `iceberg_tables` in `public`, gold under its own catalog name) read with a stage's
     login, read-only, from a short-lived psql pod (the mirrored postgres image, the password from the stage's
     Secret); each object's delete marker removed (`aws s3api delete-object --version-id <marker>`), which brings
     back the version as it was. Five of six were gone. About 10 minutes by hand. Fixed since (DESIGN.md (hh)): the
     check reports such a table `metadata-missing` and the repair brings its file back itself: tried in the second
     drill, below.
   - The check again: `whole: true` everywhere, nothing missing, every KEK usable, no control changes since T;
     landing in seconds, transform 47 s, convert 70 s, split about 10 minutes (11,723 files referenced, 59,958
     orphans: the work since T).
   - `POST /restore/repair` (ticket `DRILL-20261201`) answered `202` and waited (`awaiting-approval`); the other data
     admin approved it; the runners ran it 41 s to 9 min 54 s later (split the longest); each report `whole: true`,
     `repaired: true`, nothing to redo. No `restore-release`: a scratch copy must never release (its catalog doesn't
     name the live work since T). Step 8 of the procedure, the stages catching up, wasn't run, for the same reason.
   - So the RTO's parts on this platform at about 34,000 items: the database 8 minutes; the metadata by hand 10; the
     check and the repair about 10 each (split's), run stage by stage; then the catching up, untimed. Remove the
     scratch copy and the restored instance after.

   **Run 2026-12-02 again: passed,** to try DESIGN.md (hh) and the control APIs' priority class, both built after
   the first drill (images rebuilt and signed, rendered again; the render's only change the images and
   `priority-class.yaml`; the control pods at priority 1000, the workers at 0). The same scratch copy and two data
   admins.
   - **A T before the last upgrade can't be checked.** Restored first to 2026-12-01 22:30 UTC, before the new
     release was let in (03:52): the scratch control APIs, of the new release, were held (`control.version_held`,
     `/readyz` `503`) and took no calls. A control pod serves only a release its workers have let in, and the
     procedure stops the workers first; `version --accept` lets in a worker, not a control pod. HIPAA-OPERATIONS.md
     §7 step 4 now says to run the control APIs of the release that ran at T (`version`, in a control pod, lists
     them; under hipaa with `--break-glass`, since a held pod's API can't be reached), and to upgrade again after.
     Fixed since (DESIGN.md (hi), not tried on AWS): an acceptance made on the restored database serves the
     current release's control pods, and §7 step 4 now says to accept it.
   - So restored again, to T 04:07:01 UTC, after the release was let in, with 1,980 test documents fed after T so
     that T's metadata files were deleted: split's and convert's were (landing's and gold's weren't). RDS 9 min.
   - `GET /restore/check`: split's and convert's tables `metadata-missing`, the one file `missing` each, in 3 s;
     landing `whole: true`, forward; transform `whole: true` in 15 min 20 s (about 20,000 files referenced, 45 ms a
     file).
   - `POST /restore/repair` (ticket `DRILL-20261202`), approved by the other data admin. Within 2 minutes both
     metadata files were back in S3; landing done in 50 s, convert in 7 min (`recovered: 1`, 12,771 files),
     transform in 10 min 34 s. **Split's control API was killed for memory** (OOMKilled at the reference's 768Mi;
     the heap there is 384 MiB, half of it) 32 minutes into the repair of its table, now 68,337 files
     (six times the first drill's). The runner takes the operation up again when its lease runs out, so at that
     size it would be killed again each time; with the scratch copy given 2Gi, split's repair ran again and was done
     in 36 min 27 s (at most 652 MiB). Every report `whole: true`, `repaired: true`, nothing to redo. The reference's
     control pods now have 1.5 GiB (below); check their memory in your own drill (KNOWN-GAPS.md).
   - The RTO's parts at about 36,000 items: the database 9 minutes; no metadata by hand; split's repair about 36
     minutes, once it had the memory (its check, with the metadata gone, is seconds, but a check after a repair
     walks as long).
   - Not the drill: during it a live landing pod was killed at its 1Gi in its table maintenance's orphan removal
     (04:52 UTC), the other pod active; nothing was lost, and the drill's 1,980 documents reached every stage.
     The other pod ran the next maintenance to the end at 828 MiB (KNOWN-GAPS.md §5).
   - After the drill (06:40 UTC) the reference's memory was raised and applied here: each control API pod 1.5 GiB
     (from 768 MiB, transform's from 1 GiB), the landing node 2 GiB (from 1 GiB); every pod ready, none held; the
     control pods' heap 768 MiB. Then measured: split's full `restore-check` (by the CLI, `--break-glass`, in a one-shot
     pod of the scratch copy's spec at 1536Mi, on a database restored to 06:52 UTC) over 72,011 files in 37 min 11 s,
     resident memory at most 642 MiB; a second pod with `MALLOC_ARENA_MAX=2` beside it, 600 MiB. Landing's next
     maintenance at 2 GiB finished with its heap at 240 MiB (a light run).

   **Run 2026-12-04 (part 3): passed,** on a platform installed afresh with (hh), (hi), (hj) and (hk) built, T
   12:55 UTC in step 6's load (slice 00's 3,300 items in flight), the drill about an hour after with about 12,000
   items worked since T; the same scratch copy, ticket `DRILL-20261204`.
   - RDS restored in 7 min 12 s (asked 13:01, once the latest restorable time passed T), available 16 min after the
     ask (its first backup in between). The scratch control APIs up within 30 s, none held.
   - `GET /restore/check`, all four stages in 8 s: every main table `metadata-missing` (landing's too, which part
     2's second drill kept), its KEK "not found" (read from the missing metadata), the aliases usable.
   - **(hi) couldn't be tried:** `version` in each scratch control pod (by the CLI, `--break-glass`) listed one
     release, the pod's own, and `version --accept` refused it as "the stage's current one already" (exit 2). A T
     after the last upgrade needs no acceptance; trying (hi) needs an upgrade between T and the drill.
   - `POST /restore/repair` by the operator; the approvals by the same user refused `403` `own-request`; approved
     by the second data admin. From approval to done: landing 36 s, transform 73 s, convert 87 s, split 5 min 46 s,
     each `whole: true`, `repaired: true`, nothing to redo; 836 files brought back in all (`recovered` counts each
     file of the tree at T that was gone: the metadata file, manifest lists, manifests, data files). The control
     pods at most 1,052 MiB (transform) of 1.5 GiB, no restart.
   - The runner audits an approved operation's run as the operation (`control.restore_repair`, with
     `requested_by`, `approved_by` and the result), not as `control.operation_result`, which is a break-glass
     result's fetch: watch for that line, or `GET /operations/{id}`. (This run's watcher looked for the other, so
     the run's own line went unchecked.)
   - The RTO's parts at T an hour back: the database 7 minutes (16 to available); the check seconds; the repairs
     under 6 minutes. Then the catching up, untimed (not on a scratch copy).
4. **An identity's reach:** from a debug pod as the convert stage's service account, its role can't read bronze,
   can't use the landed-items or FHIR KEK, and can't sign with another stage's key (D17 gate 4).

   **Run 2026-12-01: passed,** from an AWS CLI pod (`public.ecr.aws/aws-cli/aws-cli`, arm64, mirrored to a test
   repository) with `serviceAccountName: convert`, the namespace's restricted profile, and a script that prints
   only allowed or refused: allowed to encrypt with the records KEK (only with its `sdh:purpose` context), sign
   with convert's key and reach silver; refused the landed-items and FHIR KEKs, the other three stages' signing keys,
   and listing, reading or writing bronze and gold.
5. **The egress guard** with the stages running: the firewall's alert log shows no drop for the stages' own traffic
   (only the tests' of §1.4).

   **Run 2026-12-01: none from the stages.** Two other kinds are logged: UDP 123 from every node to public NTP
   servers (the AMI's chrony asks public pools beside Amazon Time Sync, which is link-local and keeps the clocks),
   and one TCP 443 packet to `cognito-idp` with no TLS name for each control API pod at each sign-in's first call,
   though every token check succeeded (most likely a kept-alive JWKS connection outliving the firewall's flow, and
   the client reconnecting). Both are noise to tell the SIEM's rule about, or to quiet.
6. **The patient lookup at size** (DESIGN.md (ha); KNOWN-GAPS.md §5), its own phase after the steps above. On the
   sandbox it was measured over 10,767 records only (SANDBOX.md, Checked).
   - Make 33,000 documents with no PHI: `python3 -I deploy/aws/k8s/pipeline/load-inputs.py out/run/load <run>
     1000 0 <transformer>/transform-stage/target/test-documents/documents connector-core/src/test/resources/ccda`
     (mapping's 33 test documents, 1,000 copies each, each made unique). The `documents` folder, not the one above
     it, which also holds `baseline/`: given that, the script fails (`ZeroDivisionError`, 2026-12-01). Copy them into the intake bucket in
     slices (`aws s3 cp --recursive`), detached (§0.5), a journal line before and after each slice, and check
     each slice's count with `aws s3 ls` after: the
     CLI has said it wrote objects it hadn't (PERFORMANCE.md §10, runs 55 to 59). Wait for every item to end at every stage.
   - Time, with the transform stage's pod as the operator would run it (no heap option): a lookup of one test
     patient, over the whole span and over one day (each test patient's records number about a thousand); a
     listing of one day (the scan); `patients-index` over the whole span (it reads every record again: its rate
     gives a year's backfill time); then the lookup again once the stage's table maintenance has compacted the index (it runs on its own interval;
     its log says when).
   - Watch the transform pod's memory while each command runs (`kubectl top pod`, and the stage's
     `jvm_memory_*` metrics): an operator command is a second JVM in the pod, which didn't fit in the sandbox's
     1,088 MiB. Note any pod restart.
   - Record in PERFORMANCE.md (a new section: the conditions, the counts and times, extrapolated to 15M records a
     year) and the KNOWN-GAPS.md §5 lookup row; if the lookup or the backfill won't meet the 15-day deadline at a
     year's records, say what would.

   **Run 2026-12-01** (`out/run/load/feed.sh`: 10 slices of 3,300, one every 10 minutes, each counted after; 33,000
   files, 3.6 GB). Every slice copied, 0 errors. Every item ended at every stage, 33,708 with steps 1 and 2's: the
   documents landed once; open at the end exactly the failures the inputs make (15,328 at transform: 15 of the 33
   test documents fail mapping's baseline, times 1,000, and step 2's; 9 at convert). First slice 21:09 UTC, last
   record stored 23:33: **3.8 documents a second** over 145 minutes. The stages kept up with the feed (5.5 a second)
   for the first 50 minutes, then didn't: 3.5 to 4 a second on two or three splitters. At 22:18 the node group's Auto
   Scaling group **rebalanced zones on its own** (step 2's lost 2c node had been replaced in 2a): it launched a node
   in 2b and terminated one in 2a mid-load. The pods came back, but the nodes' CPU requests were then 90–98%
   allocated: a splitter, a transform pod and the second replica of three control APIs stayed `Pending` until the
   load ended. Expect a zone rebalance after a node is lost: the node group's Auto Scaling group is EKS's, which
   suspends `AZRebalance` itself only during a zonal shift, and a rebalance drains the node first. Since then the
   reference control APIs run at a priority class above the workers (`priority-class.yaml`, DESIGN.md (hh)), so a
   full node can't keep them out; not yet tried here.
   - **The lookup,** with the transform stage's pod and `--break-glass` (under the hipaa profile the CLI can't
     check `phi.export`; the control API's sealed route needs a sealing key registered by someone else), the key on
     standard input a throwaway one whose private half was never kept: one test patient through the patient index
     (it holds every record from the stage's start), all time **1,023 records in 177.5 s**, one day the same in
     169.2 s (about 0.15 s each record read; the sandbox's 894 took 17 s); the day's listing (a scan) **33,711
     records** (18,383 FHIR, 15,328 failures stored as plain JSON) **in 36.7 minutes**, about 15 a second. Pod
     memory at most 1,515, 1,514 and 1,713 MiB of its 2 GiB, no restart. **`patients-index` over the day
     (2026-12-02): the same 33,711 records in 2,222 s (37 minutes, 15 a second, so a year's 15 million in about 11.4
     days), the pod at most 1,819 MiB (89% of its limit)**, and the index then holds every record from the day's
     start. The lookup after it: 1,024 records in 169.4 s, no faster (the stage's log says nothing of the index's
     compaction, so whether it had run isn't known): the time is in reading each record, not finding it.

   **Run 2026-12-04 (part 3),** the same feed (`feed-p3.sh`), 12:46 to 14:17 UTC. Every slice copied, 0 errors;
   every item ended at every stage; **4.2 documents a second** over about 130 minutes, with the drill's check and
   repairs in the middle. Its launcher slept until `date -d 07:46` meaning 07:46 UTC, but `date -d` reads local time
   (here UTC-5), so the load began five hours late: give a launcher's time with its zone (`date -d '07:46 UTC'`).
   **Latency,** first measured here (PERFORMANCE.md §14.1): landed → gold p50 387 s, **p99 2,292 s**, nearly all
   of it the wait for split, whose reference settings take one batch at a time a pod; with `sdh.split.consumers`
   4 split kept pace and the queue moved to transform (KNOWN-GAPS.md §5); the reference settings say 4 since. The
   lookup wasn't run again.
7. **What a document costs** ([COST-OF-OWNERSHIP.md](../COST-OF-OWNERSHIP.md) §8, "Still to measure"), measured
   on step 6's load, so it adds no load of its own. It needs one setting made **before step 6's first slice**:
   - Turn on S3's request metrics for the intake, bronze, silver and gold buckets (CloudWatch metrics, about $20
     a month while kept, prorated: under a dollar a day; removed at the end of the session):

     ```bash
     # run 2026-12-01, before step 6's first slice (removed at the end of the session)
     for b in intake bronze silver gold; do
       aws s3api put-bucket-metrics-configuration --bucket <org>-sdh-claims-$b --id EntireBucket \
         --metrics-configuration Id=EntireBucket
     done
     ```

   Then, with the load's window from the journal (its first slice copied to its last item in gold):
   - **S3 requests a document:** each bucket's `AllRequests`, `PutRequests`, `GetRequests` and `ListRequests`
     (`AWS/S3`, dimensions `BucketName` and `FilterId=EntireBucket`), summed over the window
     (`aws cloudwatch get-metric-statistics --statistics Sum --period 3600`), divided by the documents landed.
     The metrics appear about 15 minutes after the setting; a slice copied before then isn't counted.
   - **KMS requests a document:** the KMS calls in CloudTrail's event history over the window, by name
     (`aws cloudtrail lookup-events --lookup-attributes AttributeKey=EventSource,AttributeValue=kms.amazonaws.com
     --start-time … --end-time …`, paged; count `Encrypt`, `Decrypt`, `GenerateDataKey` and `Sign`), divided by
     the documents. Event history keeps 90 days and is free; it allows 2 lookups a second, so page slowly.
   - **The reference platform's rate:** documents a second from first landed to last in gold, with
     `kubectl top nodes` and `kubectl top pods` (the metrics-server add-on, `platform/eks.tf` since 2026-12-01:
     the cluster had none) every few minutes while the slices are worked, the stages' pod
     counts (KEDA's), and whether any pod stayed `Pending` for want of room on the three nodes.
   - **Storage a document:** each bucket's size before and after (`aws s3 ls --recursive --summarize`, or the
     daily `BucketSizeBytes`), and the database's (`select pg_database_size('sdh_claims')`) and each topic's
     (`kafka-log-dirs.sh --describe`), divided by the documents.
   - **Cross-check:** a day after the load, Cost Explorer's usage by usage type for S3 (`Requests-Tier1`,
     `Requests-Tier2`) and KMS (`KMS-Requests`) on the load's day (`aws ce get-cost-and-usage --granularity DAILY
     --group-by Type=DIMENSION,Key=USAGE_TYPE`; each call costs $0.01).
   - Record the figures in the journal, then replace the estimates in COST-OF-OWNERSHIP.md §3 ("What it carries")
     and §6.1 with them, saying they were measured on 30,000 C-CDA documents on the reference platform, and remove
     them from its §8 list. Remove the request metrics before the account is torn down:
     `aws s3api delete-bucket-metrics-configuration --bucket <bucket> --id EntireBucket`.

   **Run 2026-12-01** over 21:09 to 23:34 UTC, divided by 33,000 documents (figures in `out/run/load/big-run/`,
   ignored; the request metrics were removed at 00:47):
   - **S3 requests a document:** intake 1.00 PUT, 1.01 GET, 2.00 HEAD, 1.00 DELETE; bronze 0.04 PUT, 4.80 GET;
     silver 3.27 PUT, 12.61 GET, 1.14 HEAD, 0.63 DELETE; gold 0.82 PUT, 1.26 GET, 0.52 HEAD, 0.21 DELETE. In all 5.2
     of the PUT/LIST kind and 23.4 of the GET/HEAD kind: about **$35 a million documents** at us-east-2's prices.
     Bronze served 193 GB of GETs (5.8 MB a document, 1.2 MB a GET) for the 0.7 GB it was given, and silver took
     17.9 GB of PUTs for 3.6 GB of input. Free within the region (the gateway endpoint), but time and CPU. Since
     2026-12-02 (DESIGN.md (hj)) pages are 64 KiB, not Parquet's 1 MiB, which a read by position fetched whole: in
     a test a 22 KB record's read fell from 1.36 MB to 263 KB (PERFORMANCE.md §3.2). Silver's PUTs were Iceberg's
     metadata files, not compaction (corrected 2026-12-02, DESIGN.md (hk)): each commit wrote one listing every
     snapshot of the last 24 hours, so it grew with each commit. Snapshots are now kept an hour. Both to measure on
     the next run: bronze's GET bytes a document, and silver's PUT bytes against its data.
   - **KMS requests a document** (CloudTrail's event history, 10-minute chunks, adaptive retry: it throttles at its
     limit): 1.75 Decrypt, 1.25 Encrypt, 0.21 GenerateDataKey, 0.003 Sign; 3.2 in all (85% by the pods, the rest by
     AWS services for them), about **$9.60 a million documents**.
   - **Storage a document,** current: bronze 22 KB, silver 113 KB, gold 87 KB; noncurrent versions kept besides:
     silver **441 KB** (14.6 GB, old metadata files, about 560 KB each, which each commit deletes once a table
     has 100; DESIGN.md (hk)), gold 31 KB; the topics about 20 KB a copy, three
     copies, for their retention (each broker's `KafkaDataLogsDiskUsed` from 0.02% to 0.66% of 100 GB:
     `kafka-log-dirs.sh` needs the admin's login, CloudWatch doesn't); the database about 15 KB (its free space
     down 509 MB). Silver's noncurrent versions are the largest part: their expiry is the lifecycle rule's. With
     an hour's snapshots they should shrink to a fraction; to measure on the next run.
   - **Rate:** above (step 6). CPU waited about 4% of the CPU used (`sdh_process_cpu_wait_seconds_total`).
   - **Cross-check** (Cost Explorer by usage type, read 2026-12-06; `out/run/cost/`, ignored): on 2026-12-01,
     S3 `Requests-Tier1` 176,355 against 171,600 measured over the load (5.2 × 33,000: 3% more), `Requests-Tier2`
     919,467 against 772,200 (23.4 × 33,000: 19% more), the difference being the rest of the day (install, checks,
     the gold check); KMS `KMS-Requests` 98,801 and 174 asymmetric against about 106,000 counted in CloudTrail over
     the load alone (6% fewer billed than recorded: not traced; some recorded calls may not be billed). So the
     measured rates stand. The day's first 20,000 KMS requests were free (its cost, $0.24, is for about 79,000).

   **Run 2026-12-04 (part 3)** over 12:40 to 15:00 UTC (the drill's requests included), divided by 33,000:
   - **S3 requests a document:** 4.8 of the PUT/LIST kind and 24.2 of the GET/HEAD kind (silver 3.2 and 14.5),
     about **$34 a million**: (hj) and (hk) cut bytes, not requests. **Bronze served 69.76 GB in 129,552 GETs: 538
     KB a GET, 2.11 MB a document** (part 2: 1.2 MB and 5.8 MB). **Silver uploaded 15.83 GB** (17.9) and kept
     **10.65 GB of noncurrent versions** (14.6; about 320 KB a document): 9.63 GB of metadata files, 527 KB each
     (560), 1.02 GB of manifests, no Parquet. An hour of snapshots at this commit rate is thousands, so the hour
     bounds a metadata file only on a load longer than an hour. Gold kept 0.31 GB noncurrent.
   - **Held files** ((hk)'s `replaced_file` and `replaced_record` in each stage's schema, counted every 10 minutes
     with each stage's login): only rising through the day, as a 24-hour hold means; no item failed on a missing
     file.
   - KMS and storage weren't measured again (nothing changed them).
   - **Cross-check** (read 2026-12-06): on 2026-12-04, S3 `Requests-Tier1` 189,792 against 158,400 measured over
     the load (4.8 × 33,000: 20% more), `Requests-Tier2` 1,023,825 against 798,600 (24.2 × 33,000: 28% more);
     the rest of the day held the install, the checks, the drill's restore and the teardown's emptying of the
     buckets (its listings are Tier1). S3's requests for the whole day cost $1.36 before tax, against $1.12 for
     the load at the measured rate. KMS `KMS-Requests` 105,418 (and 208 asymmetric) for the day, about 3.2 a
     document, as part 2's measured. The per-document rates stand.
8. **The alerts on AWS** (DESIGN.md (hg); SANDBOX.md, "Checked"), with §3.4's test Prometheus, on step 6's load.
   The sandbox couldn't show three things: a listed intake's gauges (its intake is HTTP push; this one lists S3),
   `sdh.process.cpu_wait` (it needs the kernel's PSI, which minikube lacks), and an alert firing on a real outage.
   With `kubectl -n sdh-monitoring port-forward svc/prometheus 9090` running:
   - **The rules' own tests,** in the image's `promtool`:
     `kubectl -n sdh-monitoring exec deploy/prometheus -- promtool test rules
     /etc/prometheus/rules/prometheus-rules.test.yaml` must print `SUCCESS`.
   - **While the slices are worked,** a few times: `python3 -I scripts/alert-rules-check.py http://localhost:9090
     --pipeline claims`, with its output in the journal. Expected:
     - Every metric `present` except, with no failures, the failure counters. In particular
       `sdh_intake_up_ratio`, `sdh_intake_last_poll_age_seconds`, `sdh_intake_outage_seconds` and
       `sdh_landing_oldest_waiting_age_seconds` (the S3 intake's), and `sdh_process_cpu_wait_seconds_total` for
       each stage. If `cpu_wait` is missing, the nodes' kernel has PSI off: say so in KNOWN-GAPS.md §5 (the CPU
       alert can't fire there) and record the nodes' AMI.
     - `sdh_records_stored_total` from the split, convert and transform stages alike.
     - Every rule `ok`. `SdhSourceUnreachable`, `SdhLandingStalled`, `SdhTelemetryMissing` and `SdhHeapNearFull`
       `inactive`. Record what `SdhBacklogGrowing` and `SdhCpuThrottled` did: a slice waiting past 15 minutes, or a
       stage waiting for CPU over a quarter of its run time, fires them, which is the alert working, not a fault.
       Note the CPU ratio itself (`rate(sdh_process_cpu_wait_seconds_total[10m]) /
       rate(sdh_process_cpu_time_seconds_total[10m])`) per stage for PERFORMANCE.md.
   - **A real outage, after step 7's measurements** (it stops a stage): hold the convert stage at no pods with
     `kubectl -n sdh-claims annotate scaledobject convert autoscaling.keda.sh/paused-replicas=0`, copy in one
     small slice, and wait. Within about 11 minutes `SdhTelemetryMissing` must fire for the convert stage
     (`curl -s localhost:9090/api/v1/alerts`), and so must `SdhStageDown`; `SdhNoProgress` fires as well if the
     other stages still store 15 minutes after (rules since 2026-12-30, DESIGN.md (lw)). Then remove the annotation
     (`kubectl -n sdh-claims annotate scaledobject convert autoscaling.keda.sh/paused-replicas-`), and check that
     the slice's items reach gold, none lost or twice, and the alert clears within 10 minutes. Journal the times.

   **Run 2026-12-01:** `promtool test rules` printed `SUCCESS`. `alert-rules-check.py`, nine times during
   the load: every metric present, the S3 intake's gauges (`sdh_intake_up_ratio`, `…_last_poll_age_seconds`,
   `…_outage_seconds`, `sdh_landing_oldest_waiting_age_seconds`) and `sdh_process_cpu_wait_seconds_total` among them
   (the nodes' kernel has PSI), `sdh_records_stored_total` from split, convert and transform; only `target_info`
   missing. Every rule `ok`; `SdhFailuresOpen` and `SdhFailuresRising` firing for the failures the inputs make;
   `SdhSourceUnreachable`, `SdhLandingStalled`, `SdhBacklogGrowing`, `SdhNoProgress`, `SdhTelemetryMissing`,
   `SdhCpuThrottled` and `SdhHeapNearFull` inactive throughout.

   **The real outage, run 2026-12-02: passed.** Convert held at no pods at 01:02:45 UTC, then 33 new files (the
   test documents once, `load-inputs.py … outage1 1 0 …`) copied in. `SdhTelemetryMissing` fired for convert between
   01:12:41 and 01:13:12, about 10.5 minutes after. `SdhNoProgress` was pending for convert (until 01:18, its
   series gone stale) and for transform (until 01:20) and never fired, transform's by about a minute: it ends once
   split has stored nothing for 15 minutes. **With documents still arriving, a stage behind the stopped one would page
   `SdhNoProgress` 15 minutes after the stop:** expect two pages for one outage. Resumed at 01:23:51, convert's pod
   was ready 13 seconds later; the 33 reached every stage once (33,741 at each, the 15 more open at transform those
   that fail mapping's baseline), and the alert cleared within about 2 minutes.

9. **The audit archive** (DESIGN.md (jc); HIPAA-OPERATIONS.md §3.4), on step 6's load. Not yet run on this
   guide's platform; run on the PoC is owed (KNOWN-GAPS.md §5).
   - Each stage's log shows no `audit.archive_failed`, and `sdh_audit_archive_lag_seconds` stays under a minute and
     a half for each stage during the load (with the port-forward of step 8).
   - `GET /api/v1/audit/verify?archive=true` on each stage, by an operator with `audit.read`: `changed: 0`, and no
     `ARCHIVE_MISSING`, `ARCHIVE_AHEAD` or `UNARCHIVED_TAIL` once the load has been quiet for two minutes.
   - The lock: as the convert stage's role (a debug pod with its service account), `aws s3api delete-object` of
     one archived object's version, and a `put-object` over its key with `--object-lock-mode`, both refused;
     `aws s3api get-object-retention` shows the retention until the period's end.
   - `POST /api/v1/audit/find` on the convert stage for one of step 1's items, sealed to the operator's key:
     the item's events, each with the hash `GET /api/v1/audit/events` gives for it. Journal the count and the time
     the call took over the load's span.

**At the end of the test account's session** (part 2): `terraform destroy` is refused by `prevent_destroy` and the
deletion protections, as meant. Tearing it down, as done 2026-12-02 (about 1 h 15 min, most of it emptying buckets):

1. **The cluster's namespaces first,** while the cluster is up. KEDA's operator goes with its namespace, so its
   `ScaledObject` and `TriggerAuthentication` finalizers are never cleared and the namespaces hang in
   `Terminating`; clear them by hand, then delete the dead `v1beta1.external.metrics.k8s.io` APIService, which
   holds every namespace in `Terminating` until it goes. The collector's two volumes are `Retain`: delete the PVs,
   then their EBS volumes, or they outlive the cluster.
2. **A working copy of `platform/` and `keys/`** with `prevent_destroy` false, the deletion protections off (RDS
   false with no final snapshot and its automated backups deleted, EKS, the firewall's delete and subnet-change
   protections, Cognito `INACTIVE`), ECR `force_delete`, and the Kafka secrets' recovery window 0. Its plan should be
   only those attributes changed in place (24 here); apply it.
3. **The buckets emptied** of every version and delete marker, 1,000 at a time. Pass
   `--bypass-governance-retention` (with `s3:BypassGovernanceRetention`) only to the Object Lock buckets, bronze,
   backups and audit: S3 refuses the header on a bucket without Object Lock. **The audit bucket of a production
   pipeline is never emptied at teardown:** its copies stay locked to the end of their period, and the contract says
   who holds the bucket, and the stages' public signing keys to check it, after the pipeline is gone
   (HIPAA-OPERATIONS.md §3.4, "Retiring the pipeline"). At this test's size (33,708 items, three drills)
   that was 252,440 deletions, about 30 minutes.
4. **`terraform destroy` for `platform/`** as the platform administrator (188 resources, about 15 minutes), **then
   `keys/`** as the custodians: the aliases go first (the key policy gives the custodians `kms:DeleteAlias`), then
   each key is scheduled for deletion (30 days). Part 2's key policy had no `kms:DeleteAlias`, so its destroy failed
   on the aliases; they were `terraform state rm`'d and stayed, pointing at the keys pending deletion, until KMS
   deleted them with the keys at the end of the window, and a new `keys/` couldn't take the names until then
   (part 3's way round it: §4.3).
5. **What Terraform doesn't hold:** the ECR repositories pushed in §3.4 (`sdh/mirror/*`, `--force`), the ceremony's
   secrets (`sdh-claims/ceremony/*`, `--force-delete-without-recovery`), the GuardDuty detector from §1.1, and the
   log group of any restored RDS instance (`/aws/rds/instance/<restore>/postgresql`). The account's public access
   block and default EBS encryption can stay.
6. **The state buckets last.** The platform's empties like any other. The keys' policy allows nobody to list or
   delete its versions (the custodians have `s3:ListBucket` and `s3:DeleteObject` only, and everyone else is
   denied `s3:DeleteObjectVersion`), so the platform administrator has to remove that policy first: a deliberate
   step, the separation's known limit (§4.3); done 2026-12-02 on the owner's approval (20 versions).

**Done again 2026-12-04** (part 3, about 1 h 35 min): KEDA's `ScaledObject`s and `TriggerAuthentication` deleted
first, while its operator ran, so no finalizer needed clearing by hand (the APIService still held the `keda`
namespace until deleted); the buckets 298,297 deletions in 30 minutes; `platform/` 188 resources; `keys/`'s
aliases deleted with the keys this time (`kms:DeleteAlias` in the custodians' statement), none left; the state
buckets 52 and 40 versions. RDS's last automated snapshot was listed for about 4 minutes after the instance went,
then removed by RDS itself (automated snapshots can't be deleted by hand). The key custodians' inline
`kms:UpdateAlias` policy (§4.3, part 3's way round part 2's aliases) can come off their permission set after.

The tagging API lists deleted resources for some time after; check each kind directly. Synthetic data only, so
nothing here needs HIPAA-OPERATIONS.md §7.3's care, but read it before doing the same to anything that held PHI.

## Findings while writing

Found while drafting, before anything was run; each is to be checked on the run:

- **`network-policies.yaml` assumes in-cluster Postgres and Kafka, and an S3 interface endpoint.** On RDS, MSK and
  the S3 gateway endpoint the stages would be refused all three; §5.3 adds the policies, from a file beside it.
- **`queue-retention` didn't match the decided topic retention:** the reference settings left it at 7 days; the
  topics keep 30 (PERFORMANCE.md §12). Fixed 2026-11-30: the reference settings say 30 days (§3.3).
- **`control-application.yml` is written for a provider with `aud` in its access tokens;** Cognito needs four more
  settings (§4.2).
- **`postgres.sql` on RDS** needs `createrole_self_grant` for the admin to act as the roles it makes (§3.2).
- **MSK's ACLs can only be bootstrapped** with `allow.everyone.if.no.acl.found` on, so the broker starts open to
  authenticated users until §3.3 step 6; nothing of the pipeline's runs before then.
- **The brokers' 100 GiB (`kafka_volume_gib`) is enough for this test,** not for a 30-day retention at a large
  population's flow: a broker holds about 22 KB a document for 30 days, so 216 GB at 30 million people and 288 GB
  at 40 million (COST-OF-OWNERSHIP.md §5.3). The default stays for the test; the guide's buyers size it first.
- **No Prometheus for the collector's metrics:** `collector-base.yaml` sends them to `prometheus.sdh-monitoring.svc`,
  the buyer's monitoring; the guide makes none, so they would be dropped. §3.4 adds one for the test only.
- **One firewall and NAT gateway in one zone:** if that zone fails, the control APIs can't refresh the issuer's
  keys and the nodes can't pull from outside AWS until it is back; S3, KMS, RDS and MSK go on.
- **Not covered:** admission of signed images and the CIS check (§3.4), and the control API's ingress on AWS
  (KNOWN-GAPS.md §8, "The perimeter"). A reference PgBouncer and collector exist since 2026-11-30, not yet run
  in their reference form, and so do the push perimeter's files (`deploy/reference/perimeter/`, `push_waf` in
  `platform/`), not yet run on AWS.
- **The egress firewall dropped OCSP and non-HTTPS sources** (found 2026-11-30): its list matches TLS names only.
  Set `egress_ocsp_hosts` for a client CA's OCSP responder and `egress_sources` for an SFTP or SMB source outside
  the VPC (NETWORK.md §9).
