# The pipeline's network (NETWORK.md §1 to §6; ENVIRONMENT-SETUP.md §1 steps 3, 4 and 6). Nothing has a public
# address. From the VPC's /16:
#
#   private    10.0.0.0/20, 10.0.16.0/20, 10.0.32.0/20   nodes, pods, RDS, MSK, the bastion; one a zone
#   endpoints  10.0.64.0/22, 10.0.68.0/22, 10.0.72.0/22  the interface endpoints (values.env ENDPOINT_CIDR
#                                                         10.0.64.0/20)
#   firewall   10.0.96.0/28                              Network Firewall's endpoint, in the first zone only
#   egress     10.0.96.16/28                             the NAT gateway: the one subnet routed to the internet
#                                                         gateway
#
# The private subnets' one way out is the firewall, then the NAT gateway: private -> firewall -> NAT -> internet
# gateway, and back the same way (the egress subnet routes the private ranges to the firewall). S3 is reached by
# the gateway endpoint, and the AWS APIs the pods and nodes call by interface endpoints (endpoints.tf), so neither
# passes the firewall. One firewall and one NAT gateway, in one zone, as agreed for cost: if that zone fails,
# egress (the identity provider's keys, image pulls from outside) stops until it is back, while S3, KMS and the rest
# go on.

locals {
  private_cidrs  = [for i in range(3) : cidrsubnet(var.vpc_cidr, 4, i)]
  endpoint_cidrs = [for i in range(3) : cidrsubnet(var.vpc_cidr, 6, 16 + i)]
  endpoint_cidr  = cidrsubnet(var.vpc_cidr, 4, 4)
  firewall_cidr  = cidrsubnet(var.vpc_cidr, 12, 1536)
  egress_cidr    = cidrsubnet(var.vpc_cidr, 12, 1537)
}

resource "aws_vpc" "this" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true # needed by the interface endpoints' private DNS
  tags                 = { Name = local.name }
}

# The default security group allows nothing: every resource here has a group of its own.
resource "aws_default_security_group" "none" {
  vpc_id = aws_vpc.this.id
}

resource "aws_subnet" "private" {
  count             = 3
  vpc_id            = aws_vpc.this.id
  cidr_block        = local.private_cidrs[count.index]
  availability_zone = local.zones[count.index]
  tags              = { Name = "${local.name}-private-${local.zones[count.index]}" }
}

resource "aws_subnet" "endpoints" {
  count             = 3
  vpc_id            = aws_vpc.this.id
  cidr_block        = local.endpoint_cidrs[count.index]
  availability_zone = local.zones[count.index]
  tags              = { Name = "${local.name}-endpoints-${local.zones[count.index]}" }
}

resource "aws_subnet" "firewall" {
  vpc_id            = aws_vpc.this.id
  cidr_block        = local.firewall_cidr
  availability_zone = local.zones[0]
  tags              = { Name = "${local.name}-firewall" }
}

resource "aws_subnet" "egress" {
  vpc_id            = aws_vpc.this.id
  cidr_block        = local.egress_cidr
  availability_zone = local.zones[0]
  tags              = { Name = "${local.name}-egress" }
}

resource "aws_internet_gateway" "this" {
  vpc_id = aws_vpc.this.id
  tags   = { Name = local.name }
}

resource "aws_eip" "nat" {
  domain = "vpc"
  tags   = { Name = "${local.name}-nat" }
}

resource "aws_nat_gateway" "this" {
  subnet_id     = aws_subnet.egress.id
  allocation_id = aws_eip.nat.id
  tags          = { Name = local.name }
  depends_on    = [aws_internet_gateway.this]
}

locals {
  firewall_endpoint = one([
    for s in aws_networkfirewall_firewall.egress.firewall_status[0].sync_states : s.attachment[0].endpoint_id
  ])
}

# The private subnets: everything not in the VPC, and not S3 (the gateway endpoint's prefix list), to the firewall.
resource "aws_route_table" "private" {
  vpc_id = aws_vpc.this.id
  route {
    cidr_block      = "0.0.0.0/0"
    vpc_endpoint_id = local.firewall_endpoint
  }
  tags = { Name = "${local.name}-private" }
}

resource "aws_route_table_association" "private" {
  count          = 3
  subnet_id      = aws_subnet.private[count.index].id
  route_table_id = aws_route_table.private.id
}

# The endpoints' subnets need no route out.
resource "aws_route_table" "endpoints" {
  vpc_id = aws_vpc.this.id
  tags   = { Name = "${local.name}-endpoints" }
}

resource "aws_route_table_association" "endpoints" {
  count          = 3
  subnet_id      = aws_subnet.endpoints[count.index].id
  route_table_id = aws_route_table.endpoints.id
}

# What the firewall passes goes to the NAT gateway.
resource "aws_route_table" "firewall" {
  vpc_id = aws_vpc.this.id
  route {
    cidr_block     = "0.0.0.0/0"
    nat_gateway_id = aws_nat_gateway.this.id
  }
  tags = { Name = "${local.name}-firewall" }
}

resource "aws_route_table_association" "firewall" {
  subnet_id      = aws_subnet.firewall.id
  route_table_id = aws_route_table.firewall.id
}

# The NAT gateway's subnet: out to the internet gateway, and replies to the private subnets back through the
# firewall, so it sees both directions of every flow.
resource "aws_route_table" "egress" {
  vpc_id = aws_vpc.this.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.this.id
  }
  dynamic "route" {
    for_each = local.private_cidrs
    content {
      cidr_block      = route.value
      vpc_endpoint_id = local.firewall_endpoint
    }
  }
  tags = { Name = "${local.name}-egress" }
}

resource "aws_route_table_association" "egress" {
  subnet_id      = aws_subnet.egress.id
  route_table_id = aws_route_table.egress.id
}

# --- Network logs (ENVIRONMENT-SETUP.md §1 step 6): to CloudWatch, under the platform key, for the SIEM ---------

resource "aws_cloudwatch_log_group" "flow" {
  name              = "/sdh/${var.pipeline}/vpc-flow"
  retention_in_days = var.log_retention_days
  kms_key_id        = aws_kms_key.platform.arn
}

resource "aws_iam_role" "flow_logs" {
  name = "${local.name}-flow-logs"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "vpc-flow-logs.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = {
        StringEquals = { "aws:SourceAccount" = var.account_id }
        ArnLike      = { "aws:SourceArn" = "arn:aws:ec2:${var.region}:${var.account_id}:vpc-flow-log/*" }
      }
    }]
  })
}

resource "aws_iam_role_policy" "flow_logs" {
  name = "write-flow-logs"
  role = aws_iam_role.flow_logs.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["logs:CreateLogStream", "logs:PutLogEvents", "logs:DescribeLogStreams"]
      Resource = "${aws_cloudwatch_log_group.flow.arn}:*"
    }]
  })
}

# Every subnet's traffic, accepted and rejected, with a minute's aggregation.
resource "aws_flow_log" "vpc" {
  vpc_id                   = aws_vpc.this.id
  traffic_type             = "ALL"
  log_destination_type     = "cloud-watch-logs"
  log_destination          = aws_cloudwatch_log_group.flow.arn
  iam_role_arn             = aws_iam_role.flow_logs.arn
  max_aggregation_interval = 60
}

# DNS queries from the VPC's resolver.
resource "aws_cloudwatch_log_group" "dns" {
  name              = "/sdh/${var.pipeline}/dns-queries"
  retention_in_days = var.log_retention_days
  kms_key_id        = aws_kms_key.platform.arn
}

resource "aws_route53_resolver_query_log_config" "this" {
  name            = local.name
  destination_arn = aws_cloudwatch_log_group.dns.arn
}

resource "aws_route53_resolver_query_log_config_association" "this" {
  resolver_query_log_config_id = aws_route53_resolver_query_log_config.this.id
  resource_id                  = aws_vpc.this.id
}
