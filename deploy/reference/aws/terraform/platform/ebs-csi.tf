# The EBS CSI driver, for the cluster's persistent volumes (the collector's audit queue, collector.yaml). EKS has no
# working storage without it: its gp2 StorageClass is the in-tree provisioner, which since Kubernetes 1.27 needs
# this driver (INSTALL-AWS.md §3.4, found 2026-12-01). The volumes are under the platform key, by the StorageClass
# of ../../storageclass-gp3.yaml.
#
# The driver's controller takes this role by Pod Identity: AWS's managed policy for the volumes, and the platform
# key through EC2 only.

resource "aws_iam_role" "ebs_csi" {
  name = "${local.name}-ebs-csi"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "pods.eks.amazonaws.com" }
      Action    = ["sts:AssumeRole", "sts:TagSession"]
      Condition = {
        StringEquals = {
          "aws:SourceAccount"                         = var.account_id
          "aws:RequestTag/kubernetes-namespace"       = "kube-system"
          "aws:RequestTag/kubernetes-service-account" = "ebs-csi-controller-sa"
        }
      }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "ebs_csi" {
  role       = aws_iam_role.ebs_csi.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonEBSCSIDriverPolicy"
}

resource "aws_iam_role_policy" "ebs_csi_key" {
  name = "platform-key"
  role = aws_iam_role.ebs_csi.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Action    = ["kms:Encrypt", "kms:Decrypt", "kms:ReEncrypt*", "kms:GenerateDataKey*", "kms:DescribeKey"]
        Resource  = aws_kms_key.platform.arn
        Condition = { StringEquals = { "kms:ViaService" = "ec2.${var.region}.amazonaws.com" } }
      },
      {
        Effect   = "Allow"
        Action   = "kms:CreateGrant"
        Resource = aws_kms_key.platform.arn
        Condition = {
          StringEquals = { "kms:ViaService" = "ec2.${var.region}.amazonaws.com" }
          Bool         = { "kms:GrantIsForAWSResource" = "true" }
        }
      },
    ]
  })
}

resource "aws_eks_addon" "ebs_csi" {
  cluster_name                = aws_eks_cluster.this.name
  addon_name                  = "aws-ebs-csi-driver"
  resolve_conflicts_on_create = "OVERWRITE"
  resolve_conflicts_on_update = "OVERWRITE"
  pod_identity_association {
    role_arn        = aws_iam_role.ebs_csi.arn
    service_account = "ebs-csi-controller-sa"
  }
  depends_on = [aws_eks_node_group.base, aws_eks_addon.pod_identity,
  aws_iam_role_policy_attachment.ebs_csi, aws_iam_role_policy.ebs_csi_key]
}
