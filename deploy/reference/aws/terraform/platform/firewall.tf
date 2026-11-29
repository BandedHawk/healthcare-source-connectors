# The egress guard (ENVIRONMENT-SETUP.md §1 step 4; NETWORK.md §3): AWS Network Firewall, in one zone, allowing
# out only TLS to the names in var.egress_domains, by SNI. Everything else is dropped and logged: plain HTTP, TLS to
# any other name, and anything that isn't TCP. Strict order, with drop_established as the default, so a TCP
# handshake passes to let the firewall read the SNI, and nothing after it does unless a rule passes it.
#
# SNI is what the client says it is connecting to: a client that lies about it reaches another address under an
# allowed name. The stages' clients don't, and an attacker in a pod would also need the TLS endpoint to accept the
# name; NETWORK.md §3 takes this as the limit of a name-based guard.

resource "aws_networkfirewall_rule_group" "egress" {
  name     = "${local.name}-egress"
  type     = "STATEFUL"
  capacity = 100
  rule_group {
    rule_variables {
      ip_sets {
        key = "HOME_NET"
        ip_set { definition = [var.vpc_cidr] }
      }
    }
    rules_source {
      rules_source_list {
        generated_rules_type = "ALLOWLIST"
        target_types         = ["TLS_SNI"]
        targets              = var.egress_domains
      }
    }
    stateful_rule_options { rule_order = "STRICT_ORDER" }
  }
  encryption_configuration {
    type   = "CUSTOMER_KMS"
    key_id = aws_kms_key.platform.arn
  }
}

resource "aws_networkfirewall_firewall_policy" "egress" {
  name = "${local.name}-egress"
  firewall_policy {
    stateless_default_actions          = ["aws:forward_to_sfe"]
    stateless_fragment_default_actions = ["aws:forward_to_sfe"]
    stateful_engine_options { rule_order = "STRICT_ORDER" }
    stateful_default_actions = ["aws:drop_established", "aws:alert_established"]
    stateful_rule_group_reference {
      priority     = 100
      resource_arn = aws_networkfirewall_rule_group.egress.arn
    }
  }
  encryption_configuration {
    type   = "CUSTOMER_KMS"
    key_id = aws_kms_key.platform.arn
  }
}

resource "aws_networkfirewall_firewall" "egress" {
  name                     = "${local.name}-egress"
  vpc_id                   = aws_vpc.this.id
  firewall_policy_arn      = aws_networkfirewall_firewall_policy.egress.arn
  delete_protection        = true
  subnet_change_protection = true
  subnet_mapping { subnet_id = aws_subnet.firewall.id }
  encryption_configuration {
    type   = "CUSTOMER_KMS"
    key_id = aws_kms_key.platform.arn
  }
}

# Alerts (every dropped connection, and every passed one by its rule) and flows, to CloudWatch for the SIEM.
resource "aws_cloudwatch_log_group" "firewall" {
  for_each          = toset(["alert", "flow"])
  name              = "/sdh/${var.pipeline}/firewall-${each.key}"
  retention_in_days = var.log_retention_days
  kms_key_id        = aws_kms_key.platform.arn
}

resource "aws_networkfirewall_logging_configuration" "egress" {
  firewall_arn = aws_networkfirewall_firewall.egress.arn
  logging_configuration {
    log_destination_config {
      log_type             = "ALERT"
      log_destination_type = "CloudWatchLogs"
      log_destination      = { logGroup = aws_cloudwatch_log_group.firewall["alert"].name }
    }
    log_destination_config {
      log_type             = "FLOW"
      log_destination_type = "CloudWatchLogs"
      log_destination      = { logGroup = aws_cloudwatch_log_group.firewall["flow"].name }
    }
  }
}
