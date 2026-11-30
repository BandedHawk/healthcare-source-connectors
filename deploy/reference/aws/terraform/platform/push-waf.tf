# The edge of an OAuth2 push intake on AWS (NETWORK.md §1, §2; deploy/reference/perimeter/): a regional WAF web
# ACL for the Application Load Balancer that the AWS Load Balancer Controller makes from the intake's Ingress
# (perimeter/push-alb-oauth2-aws.yaml names this ACL by its ARN). Made only with var.push_waf. An mTLS intake can't
# use it: the landing node must see the producer's certificate, so TLS passes through a Network Load Balancer
# (perimeter/push-envoyproxy-aws.yaml), and no WAF looks into that.
#
# In order: refuse any address not in the producers' ranges; refuse anything but POST to the intake's one path;
# refuse a sender past the rate; AWS's lists of known bad inputs and bad addresses. Whatever is left goes to the
# landing node, which checks the token, the size and its own per-sender limit. The common rule set isn't used: its
# body rules refuse an XML document of more than 8 KB, which is every C-CDA. WAF's own log goes to CloudWatch with
# the Authorization header redacted.

resource "aws_wafv2_ip_set" "producers" {
  count              = var.push_waf ? 1 : 0
  name               = "${local.name}-producers"
  scope              = "REGIONAL"
  ip_address_version = "IPV4"
  addresses          = var.producer_cidrs
}

resource "aws_wafv2_web_acl" "push" {
  count = var.push_waf ? 1 : 0
  name  = "${local.name}-push"
  scope = "REGIONAL"
  default_action {
    allow {}
  }

  rule {
    name     = "only-producers"
    priority = 10
    action {
      block {}
    }
    statement {
      not_statement {
        statement {
          ip_set_reference_statement { arn = aws_wafv2_ip_set.producers[0].arn }
        }
      }
    }
    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "only-producers"
      sampled_requests_enabled   = false
    }
  }

  rule {
    name     = "only-the-push-api"
    priority = 20
    action {
      block {}
    }
    statement {
      not_statement {
        statement {
          and_statement {
            statement {
              byte_match_statement {
                search_string         = "POST"
                positional_constraint = "EXACTLY"
                field_to_match {
                  method {}
                }
                text_transformation {
                  priority = 0
                  type     = "NONE"
                }
              }
            }
            statement {
              byte_match_statement {
                search_string         = "/intakes/${var.pipeline}/items"
                positional_constraint = "EXACTLY"
                field_to_match {
                  uri_path {}
                }
                text_transformation {
                  priority = 0
                  type     = "NONE"
                }
              }
            }
          }
        }
      }
    }
    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "only-the-push-api"
      sampled_requests_enabled   = false
    }
  }

  rule {
    name     = "rate"
    priority = 30
    action {
      block {}
    }
    statement {
      rate_based_statement {
        limit                 = var.push_rate_limit
        aggregate_key_type    = "IP"
        evaluation_window_sec = 300
      }
    }
    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "rate"
      sampled_requests_enabled   = false
    }
  }

  rule {
    name     = "known-bad-inputs"
    priority = 40
    override_action {
      none {}
    }
    statement {
      managed_rule_group_statement {
        vendor_name = "AWS"
        name        = "AWSManagedRulesKnownBadInputsRuleSet"
      }
    }
    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "known-bad-inputs"
      sampled_requests_enabled   = false
    }
  }

  rule {
    name     = "ip-reputation"
    priority = 50
    override_action {
      none {}
    }
    statement {
      managed_rule_group_statement {
        vendor_name = "AWS"
        name        = "AWSManagedRulesAmazonIpReputationList"
      }
    }
    visibility_config {
      cloudwatch_metrics_enabled = true
      metric_name                = "ip-reputation"
      sampled_requests_enabled   = false
    }
  }

  # No sampled requests anywhere: a sample keeps a request's headers, and WAF keeps samples outside these logs.
  visibility_config {
    cloudwatch_metrics_enabled = true
    metric_name                = "${local.name}-push"
    sampled_requests_enabled   = false
  }
}

# WAF's log group must be named aws-waf-logs-*.
resource "aws_cloudwatch_log_group" "push_waf" {
  count             = var.push_waf ? 1 : 0
  name              = "aws-waf-logs-${local.name}-push"
  retention_in_days = var.log_retention_days
  kms_key_id        = aws_kms_key.platform.arn
}

resource "aws_wafv2_web_acl_logging_configuration" "push" {
  count                   = var.push_waf ? 1 : 0
  resource_arn            = aws_wafv2_web_acl.push[0].arn
  log_destination_configs = [aws_cloudwatch_log_group.push_waf[0].arn]
  redacted_fields {
    single_header { name = "authorization" }
  }
}
