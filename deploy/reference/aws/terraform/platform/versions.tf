# The platform for one pipeline on AWS (docs/security/INSTALL-AWS.md): its network, egress firewall, EKS, RDS,
# MSK, buckets, the platform's own KMS key, a role per stage and Cognito for the control APIs. The pipeline's own
# keys (its KEKs and signing keys) are ../keys, applied afterwards by a key custodian, so the platform's
# administrators never hold the keys' administration (KEYS.md §3).
#
# A reference, separate from the PoC's deploy/aws/terraform, which has public subnets and looser policies
# (KNOWN-GAPS.md §7). Drafted 2026-11-29 and NOT YET APPLIED to any account: INSTALL-AWS.md says what each phase
# should show when it is.
#
# Applied by the platform administrator's role (var.platform_admin_role_arn), from a workstation with the
# account's credentials, into an account that has the baseline of ENVIRONMENT-SETUP.md §1 step 1.

terraform {
  required_version = ">= 1.10"
  required_providers {
    aws     = { source = "hashicorp/aws", version = "~> 6.0" }
    archive = { source = "hashicorp/archive", version = "~> 2.7" } # break-glass.tf's trigger
  }
  # Keep the state in a versioned, encrypted bucket of the account, never on a workstation. It holds no password
  # (nothing here makes one), but it names every resource. A partial backend: the deployment's values go in a file
  # kept with terraform.tfvars, passed as terraform init -backend-config=<file> (INSTALL-AWS.md §1.3):
  #   bucket       = "<state-bucket>"
  #   key          = "sdh-<pipeline>/platform.tfstate"
  #   region       = "us-east-2"
  #   use_lockfile = true
  #   encrypt      = true
  backend "s3" {}
}

provider "aws" {
  region              = var.region
  allowed_account_ids = [var.account_id]
  default_tags {
    tags = { "sdh:pipeline" = var.pipeline, "sdh:managed-by" = "terraform-reference" }
  }
}

data "aws_availability_zones" "zones" {
  state = "available"
}

locals {
  name  = "sdh-${var.pipeline}"
  zones = slice(data.aws_availability_zones.zones.names, 0, 3)
}
