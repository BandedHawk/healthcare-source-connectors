# A role a stage (IDENTITY.md §2.1; ENVIRONMENT-SETUP.md §4 step 1), sdh-<pipeline>-<stage>, for the service
# account of the same name in sdh-<pipeline> (deploy/reference/k8s/service-accounts.yaml), by EKS Pod Identity: no
# static key, no IRSA annotation. Each role reaches its own buckets and the platform key through S3 alone. Its KMS
# rights on the pipeline's KEKs and signing keys are in those keys' own policies (../keys), made by a key custodian,
# so nothing here grants them and an IAM policy can't widen them (KEYS.md §4.2).
#
#   landing    intake and bronze, read and write
#   splitter   bronze read; silver read and write
#   convert    silver read and write
#   transform  silver read; gold read and write

locals {
  stages = {
    landing   = { rw = ["intake", "bronze"], ro = [] }
    splitter  = { rw = ["silver"], ro = ["bronze"] }
    convert   = { rw = ["silver"], ro = [] }
    transform = { rw = ["gold"], ro = ["silver"] }
  }
  namespace = "sdh-${var.pipeline}"
}

resource "aws_iam_role" "stage" {
  for_each = local.stages
  name     = "${local.name}-${each.key}"
  # Only Pod Identity, for this account's cluster, may assume it; the association below says which pods.
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "pods.eks.amazonaws.com" }
      Action    = ["sts:AssumeRole", "sts:TagSession"]
      Condition = {
        StringEquals = {
          "aws:SourceAccount"                         = var.account_id
          "aws:RequestTag/kubernetes-namespace"       = local.namespace
          "aws:RequestTag/kubernetes-service-account" = each.key
        }
        ArnEquals = { "aws:SourceArn" = aws_eks_cluster.this.arn }
      }
    }]
  })
}

resource "aws_iam_role_policy" "stage" {
  for_each = local.stages
  name     = "buckets"
  role     = aws_iam_role.stage[each.key].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      [{
        # GetBucketVersioning: under the hipaa profile a stage asks whether its buckets keep versions, and won't
        # start if they don't (store-versioning, DESIGN.md §7.6).
        # GetReplicationConfiguration: where a bucket is copied to, for the data boundary (data-boundary,
        # CONFIGURATION.md §1.1).
        Sid    = "ListBuckets"
        Effect = "Allow"
        Action = ["s3:ListBucket", "s3:GetBucketLocation", "s3:GetBucketVersioning",
        "s3:GetReplicationConfiguration"]
        Resource = [for b in concat(each.value.rw, each.value.ro) : aws_s3_bucket.this[b].arn]
      }],
      length(each.value.ro) == 0 ? [] : [{
        Sid      = "ReadObjects"
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = [for b in each.value.ro : "${aws_s3_bucket.this[b].arn}/*"]
      }],
      [{
        # PutObject with If-None-Match / If-Match is how the bucket intake claims and the table commits fence.
        Sid    = "ReadWriteObjects"
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload",
        "s3:ListMultipartUploadParts"]
        Resource = [for b in each.value.rw : "${aws_s3_bucket.this[b].arn}/*"]
        }, {
        # The restore repair (HIPAA-OPERATIONS.md §7) lists a deleted file's versions and copies the newest back,
        # on the stage's own buckets only. No DeleteObjectVersion: no stage removes a version.
        Sid      = "ListVersions"
        Effect   = "Allow"
        Action   = ["s3:ListBucketVersions"]
        Resource = [for b in each.value.rw : aws_s3_bucket.this[b].arn]
        }, {
        Sid      = "ReadVersions"
        Effect   = "Allow"
        Action   = ["s3:GetObjectVersion"]
        Resource = [for b in each.value.rw : "${aws_s3_bucket.this[b].arn}/*"]
      }],
      [{
        # The audit journal's archive (DESIGN.md §12.3, revision (jc)): each stage writes new copies and reads them
        # for audit-verify --archive; GetBucketObjectLockConfiguration is the hipaa profile's check that the bucket
        # locks them (audit-archive-lock). No DeleteObject: no stage removes a copy, and the lock forbids it anyway.
        # GetReplicationConfiguration as above.
        Sid    = "AuditArchiveBucket"
        Effect = "Allow"
        Action = ["s3:ListBucket", "s3:GetBucketLocation", "s3:GetBucketObjectLockConfiguration",
        "s3:GetReplicationConfiguration"]
        Resource = aws_s3_bucket.this["audit"].arn
        }, {
        Sid      = "AuditArchiveObjects"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject"]
        Resource = "${aws_s3_bucket.this["audit"].arn}/*"
      }],
      [{
        # S3 encrypts the objects under the platform key on the stage's behalf, and only S3 may.
        Sid       = "BucketEncryption"
        Effect    = "Allow"
        Action    = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource  = aws_kms_key.platform.arn
        Condition = { StringEquals = { "kms:ViaService" = "s3.${var.region}.amazonaws.com" } }
      }],
    )
  })
}

resource "aws_eks_pod_identity_association" "stage" {
  for_each        = local.stages
  cluster_name    = aws_eks_cluster.this.name
  namespace       = local.namespace
  service_account = each.key
  role_arn        = aws_iam_role.stage[each.key].arn
}
