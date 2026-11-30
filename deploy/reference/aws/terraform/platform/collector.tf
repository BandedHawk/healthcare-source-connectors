# The audit store on AWS (HIPAA-OPERATIONS.md §2.7, "By provider"): a CloudWatch log group the collector writes the
# pipeline's audit events to, under the platform key, kept for counsel's period, and the collector's role, which
# may only add to it (deploy/reference/collector/iam-cloudwatch.json). The collector runs in sdh-infra as service
# account otel-collector (deploy/reference/collector/collector.yaml, audit-cloudwatch.yaml), by EKS Pod Identity.
# No pipeline role may delete the group or change its retention; for a locked archive beyond the group, subscribe
# it to Firehose and an S3 bucket with Object Lock (the customer's).

resource "aws_cloudwatch_log_group" "audit" {
  name              = "/sdh/${local.name}/audit"
  retention_in_days = var.audit_log_retention_days
  kms_key_id        = aws_kms_key.platform.arn
  lifecycle { prevent_destroy = true }
}

resource "aws_iam_role" "collector" {
  name = "${local.name}-otel-collector"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "pods.eks.amazonaws.com" }
      Action    = ["sts:AssumeRole", "sts:TagSession"]
      Condition = {
        StringEquals = {
          "aws:SourceAccount"                         = var.account_id
          "aws:RequestTag/kubernetes-namespace"       = "sdh-infra"
          "aws:RequestTag/kubernetes-service-account" = "otel-collector"
        }
        ArnEquals = { "aws:SourceArn" = aws_eks_cluster.this.arn }
      }
    }]
  })
}

resource "aws_iam_role_policy" "collector" {
  name = "write-the-audit-log-group-only"
  role = aws_iam_role.collector.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "WriteTheAuditLogGroupOnly"
      Effect   = "Allow"
      Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
      Resource = "${aws_cloudwatch_log_group.audit.arn}:*"
    }]
  })
}

resource "aws_eks_pod_identity_association" "collector" {
  cluster_name    = aws_eks_cluster.this.name
  namespace       = "sdh-infra"
  service_account = "otel-collector"
  role_arn        = aws_iam_role.collector.arn
}
