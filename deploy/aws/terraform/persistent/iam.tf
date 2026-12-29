# Every role is under /sdh-poc/ and carries the permissions boundary (deploy/aws/iam), as the deployer's policy
# requires. Roles cost nothing, so they stay while the PoC is shut down.

locals {
  boundary = "arn:aws:iam::${var.account_id}:policy/sdh-poc-admin/sdh-poc-boundary"
  path     = "/sdh-poc/"

  # Pod Identity: the pods' credentials come through the EKS Pod Identity agent.
  pods_trust = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "pods.eks.amazonaws.com" }
      Action    = ["sts:AssumeRole", "sts:TagSession"]
      Condition = { StringEquals = { "aws:SourceAccount" = var.account_id } }
    }]
  })

  bucket_arn = { for k, b in aws_s3_bucket.layer : k => b.arn }
  kek_arn    = { for k, v in aws_kms_key.kek : k => v.arn }
  sign_arn   = { for k, v in aws_kms_key.signing : k => v.arn }

  # What each stage reads and writes (docs/AWS-POC.md §7), for every pipeline, and for the control harness's
  # pipeline (main.tf, harness_keks), whose stages have the same roles (compute: aws_eks_pod_identity_association
  # .harness): each stage its pipeline's KEKs, the harness's second ones too, and its own signing key.
  stage_access = {
    landing = {
      rw_buckets = ["intake", "bronze"], ro_buckets = []
      keks = concat([for p in var.pipelines : "${p}-landed-items"],
      ["harness-landed-items", "harness-landed-items-2"])
      signing = concat([for p in var.pipelines : "${p}-landing-signing"], ["harness-landing-signing"],
      [for p in var.pipelines : "${p}-accounting"], ["harness-accounting"])
    }
    splitter = {
      rw_buckets = ["silver"], ro_buckets = ["bronze"]
      keks = concat(flatten([for p in var.pipelines : ["${p}-landed-items", "${p}-records", "${p}-access-subjects"]]),
      ["harness-landed-items", "harness-landed-items-2", "harness-records", "harness-records-2"])
      signing = concat([for p in var.pipelines : "${p}-splitter-signing"], ["harness-splitter-signing"])
    }
    convert = {
      rw_buckets = ["silver"], ro_buckets = []
      keks       = concat([for p in var.pipelines : "${p}-records"], ["harness-records", "harness-records-2"])
      signing    = concat([for p in var.pipelines : "${p}-convert-signing"], ["harness-convert-signing"])
    }
    transform = {
      # The intake bucket read-only for the lockbox's consent feed, under consents/<pipeline>/ (LOCKBOX.md §6.2).
      rw_buckets = ["gold"], ro_buckets = ["silver", "intake"]
      keks = flatten([for p in var.pipelines : ["${p}-records", "${p}-fhir", "${p}-access-subjects",
      "${p}-restrictions", "${p}-restrictions-2"]])
      signing    = [for p in var.pipelines : "${p}-transform-signing"]
    }
  }
}

# --- Cluster and nodes -------------------------------------------------------------------------------------------

resource "aws_iam_role" "cluster" {
  name                 = "${var.cluster_name}-cluster"
  path                 = local.path
  permissions_boundary = local.boundary
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "eks.amazonaws.com" }
      Action    = ["sts:AssumeRole", "sts:TagSession"]
    }]
  })
}

resource "aws_iam_role_policy_attachment" "cluster" {
  role       = aws_iam_role.cluster.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKSClusterPolicy"
}

resource "aws_iam_role" "node" {
  name                 = "${var.cluster_name}-node"
  path                 = local.path
  permissions_boundary = local.boundary
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "node" {
  for_each = toset([
    "arn:aws:iam::aws:policy/AmazonEKSWorkerNodePolicy",
    "arn:aws:iam::aws:policy/AmazonEKS_CNI_Policy",
    "arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryReadOnly",
  ])
  role       = aws_iam_role.node.name
  policy_arn = each.value
}

# --- EBS CSI driver: attaches the state volumes, which are encrypted under the infra key --------------------------

resource "aws_iam_role" "ebs_csi" {
  name                 = "${var.cluster_name}-ebs-csi"
  path                 = local.path
  permissions_boundary = local.boundary
  assume_role_policy   = local.pods_trust
}

resource "aws_iam_role_policy_attachment" "ebs_csi" {
  role       = aws_iam_role.ebs_csi.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonEBSCSIDriverPolicy"
}

resource "aws_iam_policy" "ebs_csi_kms" {
  name = "${var.cluster_name}-ebs-csi-kms"
  path = local.path
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Action    = ["kms:CreateGrant", "kms:ListGrants", "kms:RevokeGrant"]
        Resource  = aws_kms_key.infra.arn
        Condition = { Bool = { "kms:GrantIsForAWSResource" = "true" } }
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Encrypt", "kms:Decrypt", "kms:ReEncrypt*", "kms:GenerateDataKey*", "kms:DescribeKey"]
        Resource = aws_kms_key.infra.arn
      },
    ]
  })
}

resource "aws_iam_role_policy_attachment" "ebs_csi_kms" {
  role       = aws_iam_role.ebs_csi.name
  policy_arn = aws_iam_policy.ebs_csi_kms.arn
}

# --- Cluster Autoscaler: adds and removes Spot burst nodes --------------------------------------------------------

resource "aws_iam_role" "autoscaler" {
  name                 = "${var.cluster_name}-cluster-autoscaler"
  path                 = local.path
  permissions_boundary = local.boundary
  assume_role_policy   = local.pods_trust
}

resource "aws_iam_policy" "autoscaler" {
  name = "${var.cluster_name}-cluster-autoscaler"
  path = local.path
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "autoscaling:DescribeAutoScalingGroups", "autoscaling:DescribeAutoScalingInstances",
          "autoscaling:DescribeLaunchConfigurations", "autoscaling:DescribeScalingActivities",
          "autoscaling:DescribeTags", "ec2:DescribeImages", "ec2:DescribeInstanceTypes",
          "ec2:DescribeLaunchTemplateVersions", "ec2:GetInstanceTypesFromInstanceRequirements",
          "eks:DescribeNodegroup",
        ]
        Resource = "*"
      },
      {
        Effect    = "Allow"
        Action    = ["autoscaling:SetDesiredCapacity", "autoscaling:TerminateInstanceInAutoScalingGroup"]
        Resource  = "*"
        Condition = { StringEquals = { "aws:ResourceTag/k8s.io/cluster-autoscaler/${var.cluster_name}" = "owned" } }
      },
    ]
  })
}

resource "aws_iam_role_policy_attachment" "autoscaler" {
  role       = aws_iam_role.autoscaler.name
  policy_arn = aws_iam_policy.autoscaler.arn
}

# --- The stages ---------------------------------------------------------------------------------------------------

resource "aws_iam_role" "stage" {
  for_each             = local.stage_access
  name                 = "${var.cluster_name}-${each.key}"
  path                 = local.path
  permissions_boundary = local.boundary
  assume_role_policy   = local.pods_trust
}

resource "aws_iam_policy" "stage" {
  for_each = local.stage_access
  name     = "${var.cluster_name}-${each.key}"
  path     = local.path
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
        Resource = [for b in concat(each.value.rw_buckets, each.value.ro_buckets) : local.bucket_arn[b]]
      }],
      length(each.value.ro_buckets) == 0 ? [] : [{
        Sid      = "ReadObjects"
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = [for b in each.value.ro_buckets : "${local.bucket_arn[b]}/*"]
      }],
      [{
        Sid    = "ReadWriteObjects"
        Effect = "Allow"
        # PutObject with If-None-Match / If-Match is how the bucket intake claims and the table commits fence.
        Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload",
        "s3:ListMultipartUploadParts"]
        Resource = [for b in each.value.rw_buckets : "${local.bucket_arn[b]}/*"]
      }],
      [{
        # The restore repair (HIPAA-OPERATIONS.md §7) brings a deleted table file back from its versions, through
        # Iceberg's S3FileIO.recoverFile: it lists the key's versions, then copies the newest back over the delete
        # marker. Only on the stage's own buckets, the ones it writes.
        Sid      = "ListVersions"
        Effect   = "Allow"
        Action   = ["s3:ListBucketVersions"]
        Resource = [for b in each.value.rw_buckets : local.bucket_arn[b]]
        }, {
        Sid      = "ReadVersions"
        Effect   = "Allow"
        Action   = ["s3:GetObjectVersion"]
        Resource = [for b in each.value.rw_buckets : "${local.bucket_arn[b]}/*"]
      }],
      [{
        # The audit journal's archive (DESIGN.md §12.3, revision (jc)): new copies written and read back by
        # audit-verify --archive; GetBucketObjectLockConfiguration is the hipaa profile's audit-archive-lock check.
        # No DeleteObject.
        # GetReplicationConfiguration as above.
        Sid    = "AuditArchiveBucket"
        Effect = "Allow"
        Action = ["s3:ListBucket", "s3:GetBucketLocation", "s3:GetBucketObjectLockConfiguration",
        "s3:GetReplicationConfiguration"]
        Resource = local.bucket_arn["audit"]
        }, {
        Sid      = "AuditArchiveObjects"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject"]
        Resource = "${local.bucket_arn["audit"]}/*"
      }],
      [{
        Sid      = "Keks"
        Effect   = "Allow"
        Action   = ["kms:Encrypt", "kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"]
        Resource = [for k in each.value.keks : local.kek_arn[k]]
      }],
      [{
        Sid      = "OwnSigningKey"
        Effect   = "Allow"
        Action   = ["kms:Sign", "kms:GetPublicKey", "kms:DescribeKey"]
        Resource = [for k in each.value.signing : local.sign_arn[k]]
      }],
      [{
        # Every stage checks the others' signatures.
        Sid      = "OthersPublicKeys"
        Effect   = "Allow"
        Action   = ["kms:GetPublicKey", "kms:Verify"]
        Resource = values(local.sign_arn)
      }],
      [{
        # S3 encrypts the bronze, silver and gold objects under the infra key (SSE-KMS).
        Sid       = "BucketEncryption"
        Effect    = "Allow"
        Action    = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource  = aws_kms_key.infra.arn
        Condition = { StringEquals = { "kms:ViaService" = "s3.${var.region}.amazonaws.com" } }
      }],
    )
  })
}

resource "aws_iam_role_policy_attachment" "stage" {
  for_each   = local.stage_access
  role       = aws_iam_role.stage[each.key].name
  policy_arn = aws_iam_policy.stage[each.key].arn
}

# --- The gold check: a reader after the transform stage (deploy/aws/k8s/pipeline/gold-check.sh) ----------------
#
# What a downstream reader of gold needs, and nothing to write: it reads each bundle from gold (the fhir KEK) and its
# source document from silver's split_records (the records KEK), and checks the transform stage's signatures. The
# messages themselves are sealed to the consumer key, which the check is given as a secret.

resource "aws_iam_role" "gold_reader" {
  name                 = "${var.cluster_name}-gold-reader"
  path                 = local.path
  permissions_boundary = local.boundary
  assume_role_policy   = local.pods_trust
}

resource "aws_iam_policy" "gold_reader" {
  name = "${var.cluster_name}-gold-reader"
  path = local.path
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ListBuckets"
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation"]
        Resource = [local.bucket_arn["gold"], local.bucket_arn["silver"]]
      },
      {
        Sid      = "ReadObjects"
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = ["${local.bucket_arn["gold"]}/*", "${local.bucket_arn["silver"]}/*"]
      },
      {
        Sid      = "UnwrapOnly"
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:DescribeKey"]
        Resource = flatten([for p in var.pipelines : [local.kek_arn["${p}-fhir"], local.kek_arn["${p}-records"]]])
      },
      {
        Sid      = "VerifySignatures"
        Effect   = "Allow"
        Action   = ["kms:GetPublicKey", "kms:Verify"]
        Resource = values(local.sign_arn)
      },
      {
        Sid       = "BucketEncryption"
        Effect    = "Allow"
        Action    = ["kms:Decrypt"]
        Resource  = aws_kms_key.infra.arn
        Condition = { StringEquals = { "kms:ViaService" = "s3.${var.region}.amazonaws.com" } }
      },
    ]
  })
}

resource "aws_iam_role_policy_attachment" "gold_reader" {
  role       = aws_iam_role.gold_reader.name
  policy_arn = aws_iam_policy.gold_reader.arn
}

# --- Postgres's backups (k8s/infra/state.yaml: the archiver sidecar) ----------------------------------------------
#
# The archiver ships Postgres's archived WAL and base backups to the backup bucket, and a restore reads them back
# (HIPAA.md §11.4 L4). Nothing else: no other bucket, and no pipeline key; the objects are encrypted by S3 under the
# infra key.

resource "aws_iam_role" "backup" {
  name                 = "${var.cluster_name}-postgres-backup"
  path                 = local.path
  permissions_boundary = local.boundary
  assume_role_policy   = local.pods_trust
}

resource "aws_iam_policy" "backup" {
  name = "${var.cluster_name}-postgres-backup"
  path = local.path
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ListBackups"
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation"]
        Resource = [local.bucket_arn["backup"]]
      },
      {
        Sid      = "ReadWriteBackups"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
        Resource = ["${local.bucket_arn["backup"]}/*"]
      },
      {
        Sid       = "BucketEncryption"
        Effect    = "Allow"
        Action    = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource  = aws_kms_key.infra.arn
        Condition = { StringEquals = { "kms:ViaService" = "s3.${var.region}.amazonaws.com" } }
      },
    ]
  })
}

resource "aws_iam_role_policy_attachment" "backup" {
  role       = aws_iam_role.backup.name
  policy_arn = aws_iam_policy.backup.arn
}
