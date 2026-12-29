# One pipeline's keys (KEYS.md §2, §4; INSTALL-AWS.md §4.3, the key ceremony), the aliases the reference settings
# name (deploy/reference/*-application.yml):
#
#   alias/sdh-<pipeline>-landed-items        symmetric KEK   landing wraps and unwraps; splitter unwraps
#   alias/sdh-<pipeline>-records             symmetric KEK   splitter and convert wrap and unwrap; transform unwraps
#   alias/sdh-<pipeline>-fhir                symmetric KEK   transform wraps and unwraps; gold readers unwrap
#   alias/sdh-<pipeline>-access-subjects     symmetric KEK   with privacy_keks: splitter and transform wrap and
#                                            unwrap the access log's subject register (ACCESS-LOG.md §5)
#   alias/sdh-<pipeline>-restrictions        symmetric KEK   with privacy_keks: transform (and its control API)
#                                            seals the lockbox register's Consents (LOCKBOX.md §6.1)
#   alias/sdh-<pipeline>-<stage>-signing     ECC_NIST_P256, SIGN_VERIFY, for landing, splitter, convert, transform:
#                                            that stage alone signs
#   alias/sdh-<pipeline>-accounting          ECC_NIST_P256, SIGN_VERIFY: the landing node alone signs a closed
#                                            accounting period's report (PIPELINE-ACCOUNTING.md §4.2, §12)
#
# Applied by a key custodian, as the custodians' role (assumed with MFA), after ../platform has made the stages'
# roles, which each policy names (KMS refuses a principal that doesn't exist). Each policy leaves out the account
# root's kms:* statement, so the custodians' role is the only way to the key's administration, and an IAM policy
# written later can't widen who uses it (KEYS.md §4.2). KMS refuses a policy that would lock its caller out, so the
# custodians' role must be able to change it: keep a second custodian able to assume that role.
#
# The custodians administer and read public halves only: the policies give them no Encrypt, Decrypt or Sign.
# Drafted 2026-11-29; NOT YET APPLIED.

terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.0" }
  }
  # A state of its own, which the platform's administrators can't write: a partial backend, its values in a file
  # kept with terraform.tfvars, passed as terraform init -backend-config=<file> (INSTALL-AWS.md §4.3, step 1):
  #   bucket       = "<custodians-state-bucket>"
  #   key          = "sdh-<pipeline>/keys.tfstate"
  #   region       = "us-east-2"
  #   use_lockfile = true
  #   encrypt      = true
  backend "s3" {}
}

provider "aws" {
  region              = var.region
  allowed_account_ids = [var.account_id]
  default_tags {
    tags = { "sdh:pipeline" = var.pipeline, "sdh:managed-by" = "terraform-reference-keys" }
  }
}

locals {
  # From ../platform's output stage_role_arns, not looked up: the custodians' role can't read IAM.
  role = var.stage_role_arns

  # Who wraps and unwraps (Encrypt and Decrypt), and who only unwraps (Decrypt), each KEK (KEYS.md §4.1).
  keks = {
    landed-items = { wrap = [local.role.landing], unwrap = [local.role.splitter] }
    records      = { wrap = [local.role.splitter, local.role.convert], unwrap = [local.role.transform] }
    fhir         = { wrap = [local.role.transform], unwrap = var.gold_reader_role_arns }
  }
  # The access log's and the lockbox's keys (PRIVACY-RUNBOOK.md §3), when the pipeline keeps either. No reader of
  # gold needs them: readers read the register's plain columns through restrictions_reader_<p>, never a Consent.
  privacy_keks = !var.privacy_keks ? {} : {
    access-subjects = { wrap = [local.role.splitter, local.role.transform], unwrap = [] }
    restrictions    = { wrap = [local.role.transform], unwrap = [] }
  }

  # DeleteAlias, so that destroying keys/ removes its aliases. Without it they outlive the keys by the 30-day
  # deletion window, and a new keys/ can't take the names (the AWS install test, 2026-12-02). Removing an alias
  # neither uses nor deletes a key.
  custodians = {
    Sid       = "KeyCustodiansAdministerOnly"
    Effect    = "Allow"
    Principal = { AWS = var.key_custodians_role_arn }
    Action = ["kms:Describe*", "kms:Get*", "kms:List*", "kms:Create*", "kms:Put*", "kms:Update*",
      "kms:Enable*", "kms:Disable*", "kms:Revoke*", "kms:TagResource", "kms:UntagResource",
    "kms:DeleteAlias", "kms:ScheduleKeyDeletion", "kms:CancelKeyDeletion", "kms:RotateKeyOnDemand"]
    Resource = "*"
  }

  # The stages that use a KEK may ask where it is, and a multi-Region key's replicas, for the data boundary
  # (data-boundary, CONFIGURATION.md §1.1). It tells of the key, never of what it wrapped, and takes no context.
  stage_roles = values(local.role)

  # Every Encrypt and Decrypt the stages make carries this context; the key can't be used without it.
  purpose = { StringEquals = { "kms:EncryptionContext:sdh:purpose" = "sdh-batch-data-key" } }
}

resource "aws_kms_key" "kek" {
  for_each                 = merge(local.keks, local.privacy_keks)
  description              = "sdh-${var.pipeline}: ${each.key} KEK"
  key_usage                = "ENCRYPT_DECRYPT"
  customer_master_key_spec = "SYMMETRIC_DEFAULT"
  enable_key_rotation      = true
  rotation_period_in_days  = 365
  deletion_window_in_days  = 30
  lifecycle { prevent_destroy = true }
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      [local.custodians],
      [{
        Sid       = "StagesWrapAndUnwrap"
        Effect    = "Allow"
        Principal = { AWS = each.value.wrap }
        Action    = ["kms:Encrypt", "kms:Decrypt"]
        Resource  = "*"
        Condition = local.purpose
        }, {
        Sid    = "StagesAskWhereItIs"
        Effect = "Allow"
        Principal = { AWS = [for r in distinct(concat(each.value.wrap, each.value.unwrap)) : r
        if contains(local.stage_roles, r)] }
        Action   = "kms:DescribeKey"
        Resource = "*"
      }],
      length(each.value.unwrap) == 0 ? [] : [{
        Sid       = "ReadersUnwrap"
        Effect    = "Allow"
        Principal = { AWS = each.value.unwrap }
        Action    = "kms:Decrypt"
        Resource  = "*"
        Condition = local.purpose
      }],
    )
  })
}

resource "aws_kms_alias" "kek" {
  for_each      = aws_kms_key.kek
  name          = "alias/sdh-${var.pipeline}-${each.key}"
  target_key_id = each.value.key_id
}

# Signing keys: asymmetric, so KMS doesn't rotate them; a replacement is a new key, its public half pinned in the
# next stage's Secret beside the old during the overlap (KEYS.md §2, sdh.crypto.keys.overlap.landing-signer).
resource "aws_kms_key" "signing" {
  for_each                 = local.role
  description              = "sdh-${var.pipeline}: the ${each.key} stage's signing key"
  key_usage                = "SIGN_VERIFY"
  customer_master_key_spec = "ECC_NIST_P256"
  deletion_window_in_days  = 30
  lifecycle { prevent_destroy = true }
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      local.custodians,
      {
        Sid       = "OwnStageSigns"
        Effect    = "Allow"
        Principal = { AWS = each.value }
        # DescribeKey: where the key is, for the data boundary (CONFIGURATION.md §1.1).
        Action   = ["kms:Sign", "kms:GetPublicKey", "kms:DescribeKey"]
        Resource = "*"
      },
    ]
  })
}

resource "aws_kms_alias" "signing" {
  for_each      = aws_kms_key.signing
  name          = "alias/sdh-${var.pipeline}-${each.key}-signing"
  target_key_id = each.value.key_id
}

# The pipeline's accounting key (PIPELINE-ACCOUNTING.md §4.2, §12): the landing node, which closes periods, alone signs
# their reports with it. Kept apart from the landing node's message signing key, so that a report's signature says
# what signed it, and either can be replaced alone. Its public half is what a buyer or auditor checks a report with.
resource "aws_kms_key" "accounting" {
  description              = "sdh-${var.pipeline}: the accounting key, which signs closed periods' reports"
  key_usage                = "SIGN_VERIFY"
  customer_master_key_spec = "ECC_NIST_P256"
  deletion_window_in_days  = 30
  lifecycle { prevent_destroy = true }
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      local.custodians,
      {
        Sid       = "LandingSignsReports"
        Effect    = "Allow"
        Principal = { AWS = local.role.landing }
        # DescribeKey: where the key is, for the data boundary (CONFIGURATION.md §1.1).
        Action   = ["kms:Sign", "kms:GetPublicKey", "kms:DescribeKey"]
        Resource = "*"
      },
    ]
  })
}

resource "aws_kms_alias" "accounting" {
  name          = "alias/sdh-${var.pipeline}-accounting"
  target_key_id = aws_kms_key.accounting.key_id
}
