# The platform's key, alias/sdh-<pipeline>-platform: what AWS services encrypt at rest for the pipeline, below the
# product's own encryption (KEYS.md §4.1, "The bucket encryption key"): the buckets (SSE-KMS), EKS's Secrets, the
# nodes' disks, RDS, MSK, the SCRAM secrets, the firewall and the log groups. It protects no more than each
# service's own access control does, so, unlike the KEKs (../keys), it is governed by IAM: the account's root
# statement delegates it, and each service uses it on the caller's behalf (kms:ViaService) or as itself (logs).
# The pipeline's KEKs and signing keys are not here.

data "aws_iam_role" "autoscaling" {
  name = "AWSServiceRoleForAutoScaling"
}

resource "aws_kms_key" "platform" {
  description             = "sdh-${var.pipeline}: platform encryption at rest"
  enable_key_rotation     = true
  rotation_period_in_days = 365
  deletion_window_in_days = 30
  lifecycle { prevent_destroy = true }
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "AccountIamDelegation"
        Effect    = "Allow"
        Principal = { AWS = "arn:aws:iam::${var.account_id}:root" }
        Action    = "kms:*"
        Resource  = "*"
      },
      {
        Sid       = "Administrators"
        Effect    = "Allow"
        Principal = { AWS = [var.platform_admin_role_arn, var.key_custodians_role_arn] }
        Action = ["kms:Describe*", "kms:Get*", "kms:List*", "kms:Create*", "kms:Put*", "kms:Update*",
          "kms:Enable*", "kms:Disable*", "kms:Revoke*", "kms:TagResource", "kms:UntagResource",
        "kms:ScheduleKeyDeletion", "kms:CancelKeyDeletion"]
        Resource = "*"
      },
      {
        # CloudWatch Logs encrypts as itself, only for this account's log groups.
        Sid       = "CloudWatchLogs"
        Effect    = "Allow"
        Principal = { Service = "logs.${var.region}.amazonaws.com" }
        Action    = ["kms:Encrypt", "kms:Decrypt", "kms:ReEncrypt*", "kms:GenerateDataKey*", "kms:Describe*"]
        Resource  = "*"
        Condition = {
          ArnLike = {
            "kms:EncryptionContext:aws:logs:arn" = "arn:aws:logs:${var.region}:${var.account_id}:log-group:*"
          }
        }
      },
      {
        # The security alerts' topic (break-glass.tf): its alarm and its EventBridge rule publish to it, and SNS
        # encrypts each message under this key on their behalf.
        Sid       = "SecurityAlertsPublishers"
        Effect    = "Allow"
        Principal = { Service = ["cloudwatch.amazonaws.com", "events.amazonaws.com"] }
        Action    = ["kms:GenerateDataKey*", "kms:Decrypt"]
        Resource  = "*"
        Condition = { StringEquals = { "kms:EncryptionContext:aws:sns:topicArn" = local.security_alerts_topic_arn } }
      },
      {
        # The managed node group's disks: Auto Scaling launches the nodes, as its service-linked role, which must
        # exist first (INSTALL-AWS.md §1.2: aws iam create-service-linked-role --aws-service-name
        # autoscaling.amazonaws.com).
        Sid       = "AutoScalingNodeDisks"
        Effect    = "Allow"
        Principal = { AWS = data.aws_iam_role.autoscaling.arn }
        Action    = ["kms:Encrypt", "kms:Decrypt", "kms:ReEncrypt*", "kms:GenerateDataKey*", "kms:DescribeKey"]
        Resource  = "*"
      },
      {
        Sid       = "AutoScalingNodeDiskGrants"
        Effect    = "Allow"
        Principal = { AWS = data.aws_iam_role.autoscaling.arn }
        Action    = "kms:CreateGrant"
        Resource  = "*"
        Condition = { Bool = { "kms:GrantIsForAWSResource" = "true" } }
      },
    ]
  })
}

resource "aws_kms_alias" "platform" {
  name          = "alias/sdh-${var.pipeline}-platform"
  target_key_id = aws_kms_key.platform.key_id
}
