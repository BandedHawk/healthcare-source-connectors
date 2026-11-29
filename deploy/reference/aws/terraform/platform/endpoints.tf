# Private endpoints (NETWORK.md §3; ENVIRONMENT-SETUP.md §1 step 3), so the AWS APIs the pipeline calls never pass
# the firewall or leave AWS's network:
#
#   kms                       the stages' KEKs and signing keys
#   sts                       Pod Identity's and the SDKs' credentials
#   eks-auth                  the Pod Identity agent's AssumeRoleForPodIdentity
#   ecr.api, ecr.dkr          image pulls from this account's ECR (ecr.tf); the layers come from S3, below
#   logs                      CloudWatch Logs
#   ec2                       the nodes' and the VPC CNI's EC2 calls
#   ssm, ssmmessages,         Session Manager to the nodes and the bastion: ssm alone isn't enough for a session
#   ec2messages
#
# Private DNS on, so the usual service names resolve to the endpoints. Each endpoint takes HTTPS from the VPC only.
# The EKS API itself needs none: its private endpoint is in the cluster's subnets.

locals {
  interface_endpoints = ["kms", "sts", "eks-auth", "ecr.api", "ecr.dkr", "logs", "ec2", "ssm", "ssmmessages",
  "ec2messages"]
}

resource "aws_security_group" "endpoints" {
  name        = "${local.name}-endpoints"
  description = "HTTPS from the pipeline's VPC to the interface endpoints"
  vpc_id      = aws_vpc.this.id
  ingress {
    description = "HTTPS from the VPC"
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = [var.vpc_cidr]
  }
}

resource "aws_vpc_endpoint" "interface" {
  for_each            = toset(local.interface_endpoints)
  vpc_id              = aws_vpc.this.id
  service_name        = "com.amazonaws.${var.region}.${each.key}"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = aws_subnet.endpoints[*].id
  security_group_ids  = [aws_security_group.endpoints.id]
  private_dns_enabled = true
  tags                = { Name = "${local.name}-${each.key}" }
}

# S3 by the gateway endpoint, on the private subnets' route table. Its policy lets the VPC reach the pipeline's
# buckets and ECR's layer bucket only: with S3 off the firewall's path, this is what stops a pod copying data to
# another bucket. The buckets' own policies (buckets.tf) still decide who may use each.
resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.this.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.private.id]
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "PipelineBuckets"
        Effect    = "Allow"
        Principal = "*"
        Action    = "s3:*"
        Resource = concat(
          flatten([for b in aws_s3_bucket.this : [b.arn, "${b.arn}/*"]]),
          var.extra_s3_arns,
        )
      },
      {
        Sid       = "EcrLayers"
        Effect    = "Allow"
        Principal = "*"
        Action    = "s3:GetObject"
        Resource  = "arn:aws:s3:::prod-${var.region}-starport-layer-bucket/*"
      },
    ]
  })
  tags = { Name = "${local.name}-s3" }
}
