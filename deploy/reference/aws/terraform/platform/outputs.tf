# What the next steps need. values_env is the part of deploy/reference/k8s/values.env this configuration decides;
# the rest (images, fingerprints, retention, the WSTL set) comes from the key ceremony and the change record.

output "values_env" {
  value = <<-EOT
    PIPELINE=${var.pipeline}
    INTAKE=${var.pipeline}
    AWS_REGION=${var.region}
    POSTGRES_HOST=${aws_db_instance.this.address}
    KAFKA_BROKERS=${aws_msk_cluster.this.bootstrap_brokers_sasl_scram}
    INTAKE_BUCKET=${aws_s3_bucket.this["intake"].id}
    BRONZE_BUCKET=${aws_s3_bucket.this["bronze"].id}
    SILVER_BUCKET=${aws_s3_bucket.this["silver"].id}
    GOLD_BUCKET=${aws_s3_bucket.this["gold"].id}
    AUDIT_BUCKET=${aws_s3_bucket.this["audit"].id}
    IDP_ISSUER_URI=https://${aws_cognito_user_pool.control.endpoint}
    IDP_AUDIENCE=${aws_cognito_user_pool_client.operators.id}
    ENDPOINT_CIDR=${local.endpoint_cidr}
  EOT
}

output "cluster_name" {
  value = aws_eks_cluster.this.name
}

output "cluster_endpoint" {
  value = aws_eks_cluster.this.endpoint
}

output "bastion_instance_id" {
  value = var.create_bastion ? aws_instance.bastion[0].id : null
}

output "db_master_secret_arn" {
  description = "RDS's own secret for sdh_admin: read it only to run postgres.sql (INSTALL-AWS.md §3.2)."
  value       = aws_db_instance.this.master_user_secret[0].secret_arn
}

output "kafka_secret_arns" {
  value = { for k, s in aws_secretsmanager_secret.kafka_user : k => s.arn }
}

output "audit_log_group" {
  description = "SDH_AUDIT_LOG_GROUP for the collector's audit-cloudwatch.yaml (INSTALL-AWS.md §3.4)."
  value       = aws_cloudwatch_log_group.audit.name
}

output "push_waf_acl_arn" {
  description = "The push intake's WAF web ACL, for its Ingress (perimeter/push-alb-oauth2-aws.yaml); null without push_waf."
  value       = var.push_waf ? aws_wafv2_web_acl.push[0].arn : null
}

output "stage_role_arns" {
  description = "For ../keys (stage_role_arns): the roles each key policy names."
  value       = { for k, r in aws_iam_role.stage : k => r.arn }
}

output "backups_bucket" {
  value = aws_s3_bucket.this["backups"].id
}

output "ecr_repositories" {
  value = { for k, r in aws_ecr_repository.this : k => r.repository_url }
}

output "cognito_user_pool_id" {
  value = aws_cognito_user_pool.control.id
}

output "cognito_login_domain" {
  value = "${aws_cognito_user_pool_domain.control.domain}.auth.${var.region}.amazoncognito.com"
}

output "network_policy_values" {
  description = "For ../../network-policies-aws.yaml."
  value = {
    PRIVATE_CIDR = cidrsubnet(var.vpc_cidr, 2, 0)
    VPC_CIDR     = var.vpc_cidr
  }
}

output "platform_key_arn" {
  description = "For ../../storageclass-gp3.yaml (PLATFORM_KEY_ARN): the platform key the cluster's volumes are under."
  value       = aws_kms_key.platform.arn
}

output "security_alerts_topic_arn" {
  description = "Break-glass sign-ins and RDS master secret reads (break-glass.tf), for the SIEM or pager to subscribe"
  value       = aws_sns_topic.security_alerts.arn
}
