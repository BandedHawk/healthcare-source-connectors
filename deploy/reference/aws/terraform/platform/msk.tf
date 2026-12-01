# The broker (ENVIRONMENT-SETUP.md §3 step 3; DEPLOYMENT.md "Broker rights"): MSK, three kafka.m7g.large brokers,
# one a zone, SASL/SCRAM over TLS on port 9096 and no other listener, encrypted under the platform key, reachable
# from the cluster's nodes only. Topics are made by kafka-topics.sh, never automatically, and rights by
# kafka-acls.sh, with nothing allowed where no ACL says so once kafka_acls_enforced is set (INSTALL-AWS.md §3.3).
#
# Each Kafka user is a SCRAM secret in Secrets Manager, AmazonMSK_sdh-<pipeline>_<user>, under the platform key (MSK
# refuses a secret under the default key). Terraform makes each secret empty; the key ceremony puts its value from
# the secret store, as {"username":"<user>-<pipeline>","password":"..."}, so no password is in this state. Then
# kafka_scram_associated = true associates them; MSK reads them through the association (no resource policy here).

locals {
  kafka_users = concat(
    ["admin", "landing", "splitter", "convert", "transform", "keda"],
    var.gold_readers,
  )
}

resource "aws_security_group" "kafka" {
  name        = "${local.name}-kafka"
  description = "Kafka SASL_SSL from the EKS nodes and pods"
  vpc_id      = aws_vpc.this.id
}

resource "aws_vpc_security_group_ingress_rule" "kafka_from_nodes" {
  security_group_id            = aws_security_group.kafka.id
  referenced_security_group_id = aws_eks_cluster.this.vpc_config[0].cluster_security_group_id
  ip_protocol                  = "tcp"
  from_port                    = 9096
  to_port                      = 9096
  description                  = "SASL/SCRAM over TLS from the EKS nodes and pods"
}

resource "aws_msk_configuration" "this" {
  name           = local.name
  kafka_versions = [var.kafka_version]
  server_properties = join("\n", [
    "auto.create.topics.enable=false",
    "default.replication.factor=3",
    "min.insync.replicas=2",
    "unclean.leader.election.enable=false",
    "delete.topic.enable=true",
    "allow.everyone.if.no.acl.found=${var.kafka_acls_enforced ? "false" : "true"}",
  ])
  lifecycle { create_before_destroy = true }
}

resource "aws_cloudwatch_log_group" "kafka" {
  name              = "/sdh/${var.pipeline}/msk-brokers"
  retention_in_days = var.log_retention_days
  kms_key_id        = aws_kms_key.platform.arn
}

resource "aws_msk_cluster" "this" {
  cluster_name           = local.name
  kafka_version          = var.kafka_version
  number_of_broker_nodes = 3

  broker_node_group_info {
    instance_type   = var.kafka_instance_type
    client_subnets  = aws_subnet.private[*].id
    security_groups = [aws_security_group.kafka.id]
    storage_info {
      ebs_storage_info { volume_size = var.kafka_volume_gib }
    }
    connectivity_info {
      public_access { type = "DISABLED" }
    }
  }

  client_authentication {
    unauthenticated = false
    sasl {
      scram = true
      iam   = false
    }
  }

  encryption_info {
    encryption_at_rest_kms_key_arn = aws_kms_key.platform.arn
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  configuration_info {
    arn      = aws_msk_configuration.this.arn
    revision = aws_msk_configuration.this.latest_revision
  }

  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.kafka.name
      }
    }
  }

  lifecycle { prevent_destroy = true }
}

resource "aws_secretsmanager_secret" "kafka_user" {
  for_each    = toset(local.kafka_users)
  name        = "AmazonMSK_${local.name}_${each.key}"
  description = "Kafka SCRAM login ${each.key}-${var.pipeline}"
  kms_key_id  = aws_kms_key.platform.arn
}

resource "aws_msk_scram_secret_association" "this" {
  count           = var.kafka_scram_associated ? 1 : 0
  cluster_arn     = aws_msk_cluster.this.arn
  secret_arn_list = [for s in aws_secretsmanager_secret.kafka_user : s.arn]
}
