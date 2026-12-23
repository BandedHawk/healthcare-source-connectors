# The deployment's own values. Those without a default must be set, in a terraform.tfvars kept with the change
# record (ENVIRONMENT-SETUP.md §0). None is a secret.

variable "pipeline" {
  description = "The pipeline's name, as values.env's PIPELINE: lower-case letters and digits."
  type        = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9]{0,30}$", var.pipeline))
    error_message = "A pipeline's name is lower-case letters and digits, starting with a letter."
  }
}

variable "region" {
  type    = string
  default = "us-east-2"
}

variable "account_id" {
  description = "The account this is applied to; the provider refuses any other."
  type        = string
}

variable "bucket_prefix" {
  description = "Makes the bucket names unique across S3: <prefix>-sdh-<pipeline>-<bucket>."
  type        = string
}

variable "platform_admin_role_arn" {
  description = <<-EOT
    The role this configuration is applied as. The buckets' policies let only it change versioning, lifecycle and
    Object Lock.
  EOT
  type        = string
}

variable "cluster_admin_role_arns" {
  description = <<-EOT
    Roles given cluster admin on EKS (access entries), assumed through SSO with MFA (IDENTITY.md §3.2).
  EOT
  type        = list(string)
}

variable "key_custodians_role_arn" {
  description = <<-EOT
    The key custodians' role (KEYS.md §3): administers the platform key too, beside the platform administrator.
  EOT
  type        = string
}

# --- Network -------------------------------------------------------------------------------------------------

variable "vpc_cidr" {
  description = <<-EOT
    The pipeline's VPC. The subnets are carved from it as network.tf says; values.env's ENDPOINT_CIDR is the
    endpoints' /20.
  EOT
  type        = string
  default     = "10.0.0.0/16"
}

variable "egress_domains" {
  description = <<-EOT
    The only names the firewall lets out, by TLS SNI (NETWORK.md §3): the identity provider's issuer and the
    container registry. A leading dot allows the subdomains.
  EOT
  type        = list(string)
  # Cognito's issuer in us-east-2, and the vendor's registry (none published yet: KNOWN-GAPS.md §3). Drop the
  # registry if the images are copied into this account's ECR (ecr.tf), which the endpoints reach.
  default = ["cognito-idp.us-east-2.amazonaws.com", "registry.example.org"]
}

variable "push_waf" {
  description = "Make the WAF web ACL for an OAuth2 push intake behind an ALB (push-waf.tf)."
  type        = bool
  default     = false
}

variable "producer_cidrs" {
  description = "The producers' address ranges, the only ones the push intake's edge lets in (push-waf.tf)."
  type        = list(string)
  default     = []
}

variable "push_rate_limit" {
  description = <<-EOT
    Requests from one address in five minutes past which WAF refuses it (push-waf.tf). The landing node's own limit
    is 600 a minute a sender (pushes-per-minute); this is the edge's coarser one.
  EOT
  type        = number
  default     = 3000
}

variable "egress_ocsp_hosts" {
  description = <<-EOT
    The client CAs' OCSP responders the firewall lets out on plain HTTP, by Host (firewall.tf), for control pods or
    a push intake with ocsp: true. Empty when every client CA's revocation comes as CRL files.
  EOT
  type        = list(string)
  default     = []
}

variable "egress_sources" {
  description = <<-EOT
    Polled sources outside the VPC the landing node reaches through the firewall, by address and port: an SFTP
    server (22) or SMB share (445). SSH and SMB carry no name to match, so the rule is by address. Narrow each to
    the source's own address.
  EOT
  type        = list(object({ cidr = string, port = number }))
  default     = []
}

variable "extra_s3_arns" {
  description = <<-EOT
    Buckets beyond the pipeline's that the S3 gateway endpoint lets the VPC reach (object ARNs, ending /*).
  EOT
  type        = list(string)
  default     = []
}

variable "audit_log_retention_days" {
  description = <<-EOT
    CloudWatch retention of the pipeline's audit events (collector.tf): counsel's period (HIPAA-OPERATIONS.md §3.3).
    One of CloudWatch's values; 2192 is six years.
  EOT
  type        = number
  default     = 2192
}

variable "log_retention_days" {
  description = <<-EOT
    CloudWatch retention of the flow, DNS, firewall, cluster, database and broker logs; the SIEM keeps them longer.
  EOT
  type        = number
  default     = 365
}

# --- EKS -----------------------------------------------------------------------------------------------------

variable "kubernetes_version" {
  description = "EKS version: the newest in standard support (support matrix, INSTALL-AWS.md §3.5)."
  type        = string
  default     = "1.37"
}

variable "node_instance_type" {
  type    = string
  default = "m7g.xlarge"
}

variable "node_count" {
  description = "On-demand nodes, spread over the three zones."
  type        = number
  default     = 3
}

variable "create_bastion" {
  description = <<-EOT
    An SSM-managed instance without a public address, for kubectl to reach the private API endpoint (INSTALL-AWS.md
    §1.6).
  EOT
  type        = bool
  default     = true
}

# --- RDS -----------------------------------------------------------------------------------------------------

variable "postgres_version" {
  description = "RDS PostgreSQL major version; the stages are tested on 18 (support matrix)."
  type        = string
  default     = "18"
}

variable "db_instance_class" {
  type    = string
  default = "db.t4g.medium"
}

variable "db_allocated_storage" {
  type    = number
  default = 100
}

variable "db_max_connections" {
  description = <<-EOT
    Each stage pod holds its pools; DEPLOYMENT.md "Sizing". Without PgBouncer, the sum of every pod's pools plus
    the control APIs', plus room.
  EOT
  type        = number
  default     = 400
}

variable "recovery_window_days" {
  description = <<-EOT
    The database's point-in-time window (RDS keeps at most 35), and so how long noncurrent object versions and
    Object Lock last (DEPLOYMENT.md, "Object store versions").
  EOT
  type        = number
  default     = 35
  validation {
    condition     = var.recovery_window_days >= 7 && var.recovery_window_days <= 35
    error_message = "RDS keeps automated backups for 1 to 35 days; the reference wants at least 7."
  }
}

# --- MSK -----------------------------------------------------------------------------------------------------

variable "kafka_version" {
  description = <<-EOT
    An MSK Kafka version of 4.0 or later (the stages use the consumer group protocol). Check with aws kafka list-
    kafka-versions.
  EOT
  type        = string
  default     = "4.1.x.kraft"
}

variable "kafka_instance_type" {
  description = <<-EOT
    MSK's standard brokers with Kafka 4.x (KRaft) are m5, m7g and m8g: kafka.t3.small is refused (2026-12-01).
  EOT
  type        = string
  default     = "kafka.m7g.large"
}

variable "kafka_volume_gib" {
  type    = number
  default = 100
}

variable "kafka_acls_enforced" {
  description = <<-EOT
    false until the admin user has its ACLs (INSTALL-AWS.md §3.3), then true: allow.everyone.if.no.acl.found=false.
  EOT
  type        = bool
  default     = false
}

variable "kafka_scram_associated" {
  description = <<-EOT
    true once every SCRAM secret has its value (INSTALL-AWS.md §3.3): MSK refuses a secret without one.
  EOT
  type        = bool
  default     = false
}

variable "gold_readers" {
  description = "Approved gold readers (kafka-acls.sh GOLD_READERS): each gets a SCRAM secret <reader>-<pipeline>."
  type        = list(string)
  default     = []
}

variable "gold_reader_role_arns" {
  description = <<-EOT
    Approved gold readers' roles, the same list as ../keys gold_reader_role_arns: beside the transform stage, only
    these may read the gold bucket's objects.
  EOT
  type        = list(string)
  default     = []
}

# --- Buckets -------------------------------------------------------------------------------------------------

variable "object_lock_mode" {
  description = <<-EOT
    COMPLIANCE in production (HARDENING.md §4.3); GOVERNANCE in a test account that must be emptied before its
    retention ends.
  EOT
  type        = string
  default     = "COMPLIANCE"
  validation {
    condition     = contains(["COMPLIANCE", "GOVERNANCE"], var.object_lock_mode)
    error_message = "COMPLIANCE or GOVERNANCE."
  }
}

variable "audit_archive_retention_days" {
  description = <<-EOT
    How long the audit bucket's Object Lock keeps each copy of the audit journal (buckets.tf; HIPAA-OPERATIONS.md
    §3.4): counsel's period for audit records. 2192 is six years.
  EOT
  type        = number
  default     = 2192
}

# --- Cognito -------------------------------------------------------------------------------------------------

variable "cognito_domain_prefix" {
  description = <<-EOT
    The user pool's managed login domain, <prefix>.auth.<region>.amazoncognito.com: unique in the region.
  EOT
  type        = string
}

variable "operator_callback_urls" {
  description = <<-EOT
    Where the operators' client tool receives the code (authorization code with PKCE): a loopback URL.
  EOT
  type        = list(string)
  default     = ["http://localhost:8400/callback"]
}

variable "security_alert_emails" {
  description = <<-EOT
    Who is told at once of a break-glass sign-in or a read of the RDS master secret (break-glass.tf), by email; each
    confirms the subscription. Usually empty, with the customer's SIEM or pager subscribing to the topic itself.
  EOT
  type        = list(string)
  default     = []
}
