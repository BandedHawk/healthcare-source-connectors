# The site's scheduled check (PROVENANCE-MAINTENANCE.md §3, "on a schedule"; PROVENANCE-RUNBOOKS.md, Gaps 5): a
# stand-in on this account until the vendor's CI runs it. EventBridge runs a Lambda hourly that fetches every path
# and variant of the build last deployed and compares each with that build's digests (../../provenance-check.py,
# with provenance-site.py's own check). A failure is the function's error; an alarm sends it to the alert topic,
# and another says when the check hasn't run for three hours. R3 is the response to either.
#
# provenance-site.sh deploy replaces the function's package with each deploy (the deployed build's digests), so
# Terraform makes only the first, which has none: it fails, and alarms, until the first deploy after it is made.
# Who is told: `provenance-site.sh alerts EMAIL` subscribes an address (confirmed from the email AWS sends), kept
# out of Terraform so no address is in git.
#
# Costs under a dollar a month: two alarms ($0.10 each), the rest within free tiers (720 runs of a few seconds,
# about 20 CloudFront requests each, a few email notifications).

locals {
  check_name = "sdh-poc-provenance-check"
  check_at   = var.check_at != "" ? var.check_at : "https://${aws_cloudfront_distribution.site.domain_name}/${var.base_path}"
  boundary   = "arn:aws:iam::${var.account_id}:policy/sdh-poc-admin/sdh-poc-boundary"
}

resource "aws_cloudwatch_log_group" "check" {
  name              = "/sdh-poc/provenance-check"
  retention_in_days = var.keep_days
}

resource "aws_iam_role" "check" {
  name                 = local.check_name
  path                 = "/sdh-poc/"
  permissions_boundary = local.boundary
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
      Condition = { StringEquals = { "aws:SourceAccount" = var.account_id } }
    }]
  })
}

# Its log only: the check reads the site as any reader does, over HTTPS, and needs no other access.
resource "aws_iam_role_policy" "check" {
  name = "write-own-log"
  role = aws_iam_role.check.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
      Resource = "${aws_cloudwatch_log_group.check.arn}:*"
    }]
  })
}

# The first package, with no digests; deploy replaces it.
data "archive_file" "check_first" {
  type        = "zip"
  output_path = "${path.module}/.build/provenance-check-first.zip"
  source {
    content  = file("${path.module}/../../provenance-check.py")
    filename = "handler.py"
  }
  source {
    content  = file("${path.module}/../../../../scripts/provenance-site.py")
    filename = "provenance_site.py"
  }
  source {
    content  = jsonencode({ paths = {} })
    filename = "digests.json"
  }
}

resource "aws_lambda_function" "check" {
  function_name    = local.check_name
  role             = aws_iam_role.check.arn
  runtime          = "python3.13"
  architectures    = ["arm64"]
  handler          = "handler.handler"
  filename         = data.archive_file.check_first.output_path
  source_code_hash = data.archive_file.check_first.output_base64sha256
  memory_size      = 128
  timeout          = 300 # each fetch waits at most 30 s; a full check takes seconds
  environment {
    variables = { CHECK_AT = local.check_at }
  }
  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.check.name
  }
  lifecycle {
    ignore_changes = [filename, source_code_hash] # provenance-site.sh deploy owns the package
  }
  depends_on = [aws_iam_role_policy.check]
}

# A failed run isn't retried: the next hour's run is the retry, and an alarm already counts the failure.
resource "aws_lambda_function_event_invoke_config" "check" {
  function_name          = aws_lambda_function.check.function_name
  maximum_retry_attempts = 0
}

resource "aws_cloudwatch_event_rule" "check" {
  name                = local.check_name
  description         = "Runs the provenance site's check (PROVENANCE-MAINTENANCE.md §3)"
  schedule_expression = var.check_schedule
}

resource "aws_cloudwatch_event_target" "check" {
  rule = aws_cloudwatch_event_rule.check.name
  arn  = aws_lambda_function.check.arn
}

resource "aws_lambda_permission" "check" {
  statement_id  = "scheduled-check"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.check.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.check.arn
}

# --- Alerts ------------------------------------------------------------------------------------------------------

resource "aws_sns_topic" "alerts" {
  name = "sdh-poc-provenance-alerts"
}

# Only this account's alarms publish; only over TLS.
data "aws_iam_policy_document" "alerts" {
  statement {
    sid       = "OwnAccount"
    actions   = ["sns:GetTopicAttributes", "sns:SetTopicAttributes", "sns:Subscribe", "sns:ListSubscriptionsByTopic"]
    resources = [aws_sns_topic.alerts.arn]
    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${var.account_id}:root"]
    }
  }
  statement {
    sid       = "CloudWatchAlarms"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]
    principals {
      type        = "Service"
      identifiers = ["cloudwatch.amazonaws.com"]
    }
    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = ["arn:aws:cloudwatch:${var.region}:${var.account_id}:alarm:${local.check_name}-*"]
    }
  }
  statement {
    sid       = "TlsOnly"
    effect    = "Deny"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_sns_topic_policy" "alerts" {
  arn    = aws_sns_topic.alerts.arn
  policy = data.aws_iam_policy_document.alerts.json
}

resource "aws_cloudwatch_metric_alarm" "check_failed" {
  alarm_name          = "${local.check_name}-failed"
  alarm_description   = "The provenance site doesn't serve what was deployed, or didn't answer: run PROVENANCE-RUNBOOKS.md R3. The check's log (${aws_cloudwatch_log_group.check.name}) lists each FAILED path."
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.check.function_name }
  statistic           = "Sum"
  period              = 3600
  evaluation_periods  = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  threshold           = 1
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  ok_actions          = [aws_sns_topic.alerts.arn]
}

resource "aws_cloudwatch_metric_alarm" "check_not_run" {
  alarm_name          = "${local.check_name}-not-run"
  alarm_description   = "The provenance site's check hasn't run for three hours: see its EventBridge rule ${aws_cloudwatch_event_rule.check.name} and function ${aws_lambda_function.check.function_name}."
  namespace           = "AWS/Lambda"
  metric_name         = "Invocations"
  dimensions          = { FunctionName = aws_lambda_function.check.function_name }
  statistic           = "Sum"
  period              = 3600
  evaluation_periods  = 3
  comparison_operator = "LessThanThreshold"
  threshold           = 1
  treat_missing_data  = "breaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
  ok_actions          = [aws_sns_topic.alerts.arn]
}
