# The pipeline's buckets (INSTALL-AWS.md §3.1 lists them; HARDENING.md §4.3; DEPLOYMENT.md "Object store
# versions"), each <bucket_prefix>-sdh-<pipeline>-<name>:
#
#   intake   what producers deliver, which the landing node takes (values.env INTAKE_BUCKET)
#   bronze   the landing node's tables: every item as received, encrypted; once landed, the only copy
#   silver   the split and convert stages' tables
#   gold     the transform stage's FHIR resources
#   backups  copies made outside RDS's own backups: a pg_dump before an upgrade or a contract's end, the stages'
#            audit exports (HIPAA-OPERATIONS.md §7, "Protecting the backups"). RDS keeps the database's
#            point-in-time backups itself (rds.tf).
#   audit    the audit journal's archive (DESIGN.md §12.3, revision (jc); HIPAA-OPERATIONS.md §3.4): every stage
#            copies its journal's entries here as they are written. Object Lock with its own retention,
#            audit_archive_retention_days (counsel's period), so no one can change or delete a copy before it ends.
#
# Every bucket: versioned, SSE-KMS under the platform key with a bucket key, public access blocked, ACLs off,
# plaintext and TLS below 1.2 refused, and versioning, lifecycle and Object Lock changeable by the platform
# administrator alone. bronze and backups also have Object Lock, so no version can be removed before
# recovery_window_days, by anyone (an erasure's noncurrent versions included: RETENTION.md says so). Noncurrent
# versions expire after the same window, the database's point-in-time window, which a restore's repair needs.

locals {
  buckets = toset(["intake", "bronze", "silver", "gold", "backups", "audit"])
  # The audit archive keeps its copies for counsel's period, not the database's recovery window.
  retention = { bronze = var.recovery_window_days, backups = var.recovery_window_days,
  audit = var.audit_archive_retention_days }
}

resource "aws_s3_bucket" "this" {
  for_each            = local.buckets
  bucket              = "${var.bucket_prefix}-sdh-${var.pipeline}-${each.key}"
  object_lock_enabled = contains(keys(local.retention), each.key)
  lifecycle { prevent_destroy = true }
}

resource "aws_s3_bucket_public_access_block" "this" {
  for_each                = aws_s3_bucket.this
  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "this" {
  for_each = aws_s3_bucket.this
  bucket   = each.value.id
  rule { object_ownership = "BucketOwnerEnforced" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "this" {
  for_each = aws_s3_bucket.this
  bucket   = each.value.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.platform.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_versioning" "this" {
  for_each = aws_s3_bucket.this
  bucket   = each.value.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_object_lock_configuration" "this" {
  for_each   = local.retention
  bucket     = aws_s3_bucket.this[each.key].id
  depends_on = [aws_s3_bucket_versioning.this]
  rule {
    default_retention {
      mode = var.object_lock_mode
      days = each.value
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "this" {
  for_each   = aws_s3_bucket.this
  bucket     = each.value.id
  depends_on = [aws_s3_bucket_versioning.this]
  rule {
    id     = "abort-incomplete-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload { days_after_initiation = 1 }
  }
  rule {
    id     = "noncurrent-versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration { noncurrent_days = var.recovery_window_days }
    expiration { expired_object_delete_marker = true }
  }
}

resource "aws_s3_bucket_policy" "this" {
  for_each   = aws_s3_bucket.this
  bucket     = each.value.id
  depends_on = [aws_s3_bucket_public_access_block.this]
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      {
        Sid       = "TlsOnly"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:*"
        Resource  = [each.value.arn, "${each.value.arn}/*"]
        Condition = { Bool = { "aws:SecureTransport" = "false" } }
      },
      {
        Sid       = "Tls12AtLeast"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:*"
        Resource  = [each.value.arn, "${each.value.arn}/*"]
        Condition = { NumericLessThan = { "s3:TlsVersion" = "1.2" } }
      },
      {
        # HIPAA-OPERATIONS.md §7, "Protecting the backups": who may suspend versioning or shorten the lifecycle
        # decides how safe the versions are. The account's root can still change the policy itself.
        Sid       = "ProtectionChangedByPlatformAdminOnly"
        Effect    = "Deny"
        Principal = "*"
        Action = ["s3:PutBucketVersioning", "s3:PutLifecycleConfiguration", "s3:PutBucketObjectLockConfiguration",
        "s3:PutEncryptionConfiguration", "s3:DeleteBucket"]
        Resource  = each.value.arn
        Condition = { ArnNotEquals = { "aws:PrincipalArn" = var.platform_admin_role_arn } }
      },
      ],
      # Gold's objects are read by the transform stage and the approved readers alone, whatever another role's own
      # policy allows. A second barrier: the FHIR KEK's policy (../keys) already keeps the rest to ciphertext.
      # Neither tells whether an approved reader reads through connector-queue-reader (LOCKBOX.md §6.4).
      each.key != "gold" ? [] : [{
        Sid       = "GoldReadByApprovedReadersOnly"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:GetObject", "s3:GetObjectVersion"]
        Resource  = "${each.value.arn}/*"
        Condition = { ArnNotEquals = { "aws:PrincipalArn" = concat([aws_iam_role.stage["transform"].arn],
        var.gold_reader_role_arns) } }
    }])
  })
}
