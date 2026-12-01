# The break-glass accounts' alerts (INSTALL-AWS.md §4.4; IDENTITY.md §6): a sign-in by a member of the Cognito group
# sdh-break-glass, and any read of the RDS master secret, each published to the topic <name>-security-alerts, which
# the customer's SIEM or pager subscribes to (security_alert_emails, for a test or a small team).
#
# The sign-in can't be found in CloudTrail: Cognito's managed login events there (login_POST, mfa_totp_POST,
# Token_POST) don't name the user (found 2026-12-01). So a post-authentication trigger looks up the signed-in user's
# groups and, for a member of sdh-break-glass, writes a line to its log group, by sub and client, never the email;
# a metric filter and alarm on that line publish to the topic. A failed lookup is logged and alerts too, and never
# stops the sign-in: the trigger is in every sign-in's path, so it must not fail one. The master secret's reads come
# from CloudTrail through EventBridge, which matches read-only events (GetSecretValue) only with
# ENABLED_WITH_ALL_CLOUDTRAIL_MANAGEMENT_EVENTS.

locals {
  security_alerts_topic = "${local.name}-security-alerts"
  # Built, not referenced, so the platform key's policy can name it without a cycle.
  security_alerts_topic_arn = "arn:aws:sns:${var.region}:${var.account_id}:${local.security_alerts_topic}"
  break_glass_group         = "sdh-break-glass"
  master_secret_name = regex("^(.*)-[A-Za-z0-9]{6}$",
  element(split(":secret:", aws_db_instance.this.master_user_secret[0].secret_arn), 1))[0]
}

# --- The topic --------------------------------------------------------------------------------------------------

resource "aws_sns_topic" "security_alerts" {
  name              = local.security_alerts_topic
  kms_master_key_id = aws_kms_key.platform.arn
}

resource "aws_sns_topic_policy" "security_alerts" {
  arn = aws_sns_topic.security_alerts.arn
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "AlarmPublishes"
        Effect    = "Allow"
        Principal = { Service = "cloudwatch.amazonaws.com" }
        Action    = "sns:Publish"
        Resource  = aws_sns_topic.security_alerts.arn
        Condition = { ArnEquals = { "aws:SourceArn" = aws_cloudwatch_metric_alarm.break_glass_sign_in.arn } }
      },
      {
        Sid       = "RulePublishes"
        Effect    = "Allow"
        Principal = { Service = "events.amazonaws.com" }
        Action    = "sns:Publish"
        Resource  = aws_sns_topic.security_alerts.arn
        Condition = { ArnEquals = { "aws:SourceArn" = aws_cloudwatch_event_rule.master_secret_read.arn } }
      },
    ]
  })
}

resource "aws_sns_topic_subscription" "security_alerts" {
  for_each  = toset(var.security_alert_emails)
  topic_arn = aws_sns_topic.security_alerts.arn
  protocol  = "email"
  endpoint  = each.value
}

# --- A break-glass sign-in --------------------------------------------------------------------------------------

resource "aws_cloudwatch_log_group" "break_glass" {
  name              = "/sdh/${var.pipeline}/break-glass-sign-ins"
  retention_in_days = var.audit_log_retention_days
  kms_key_id        = aws_kms_key.platform.arn
}

data "archive_file" "break_glass_sign_in" {
  type        = "zip"
  output_path = "${path.module}/.build/break-glass-sign-in.zip"
  source {
    filename = "index.py"
    content  = <<-PY
      # A Cognito post-authentication trigger (deploy/reference/aws/terraform/platform/break-glass.tf): logs a sign-in
      # by a member of the break-glass group, by sub, for the alarm. Never fails a sign-in.
      import json, os
      import boto3

      cognito = boto3.client("cognito-idp")
      GROUP = os.environ["BREAK_GLASS_GROUP"]


      def handler(event, context):
          sub = (event.get("request") or {}).get("userAttributes", {}).get("sub")
          client = (event.get("callerContext") or {}).get("clientId")
          try:
              args = {"UserPoolId": event["userPoolId"], "Username": event["userName"]}
              while True:
                  page = cognito.admin_list_groups_for_user(**args)
                  if any(g["GroupName"] == GROUP for g in page.get("Groups", [])):
                      print(json.dumps({"event": "break-glass-sign-in", "sub": sub, "client": client}))
                      break
                  if not page.get("NextToken"):
                      break
                  args["NextToken"] = page["NextToken"]
          except Exception as failure:  # alert, and let the sign-in through
              print(json.dumps({"event": "group-lookup-failed", "sub": sub, "error": type(failure).__name__}))
          return event
    PY
  }
}

resource "aws_iam_role" "break_glass_sign_in" {
  name = "${local.name}-break-glass-sign-in"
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

resource "aws_iam_role_policy" "break_glass_sign_in" {
  role = aws_iam_role.break_glass_sign_in.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "${aws_cloudwatch_log_group.break_glass.arn}:*"
      },
      {
        # The account's pools, not this one's ARN: the pool names this function, so naming the pool here is a cycle.
        Effect   = "Allow"
        Action   = "cognito-idp:AdminListGroupsForUser"
        Resource = "arn:aws:cognito-idp:${var.region}:${var.account_id}:userpool/*"
      },
    ]
  })
}

resource "aws_lambda_function" "break_glass_sign_in" {
  function_name    = "${local.name}-break-glass-sign-in"
  role             = aws_iam_role.break_glass_sign_in.arn
  runtime          = "python3.13"
  architectures    = ["arm64"]
  handler          = "index.handler"
  filename         = data.archive_file.break_glass_sign_in.output_path
  source_code_hash = data.archive_file.break_glass_sign_in.output_base64sha256
  memory_size      = 128
  timeout          = 5
  environment { variables = { BREAK_GLASS_GROUP = local.break_glass_group } }
  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.break_glass.name
  }
  depends_on = [aws_iam_role_policy.break_glass_sign_in]
}

resource "aws_lambda_permission" "break_glass_sign_in" {
  statement_id  = "CognitoPostAuthentication"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.break_glass_sign_in.function_name
  principal     = "cognito-idp.amazonaws.com"
  source_arn    = aws_cognito_user_pool.control.arn
}

resource "aws_cloudwatch_log_metric_filter" "break_glass_sign_in" {
  name           = "${local.name}-break-glass-sign-in"
  log_group_name = aws_cloudwatch_log_group.break_glass.name
  pattern        = "{ ($.event = \"break-glass-sign-in\") || ($.event = \"group-lookup-failed\") }"
  metric_transformation {
    name      = "BreakGlassSignIns"
    namespace = "SDH/${var.pipeline}"
    value     = "1"
    unit      = "Count"
  }
}

resource "aws_cloudwatch_metric_alarm" "break_glass_sign_in" {
  alarm_name          = "${local.name}-break-glass-sign-in"
  alarm_description   = "A member of sdh-break-glass signed in to Cognito, or the trigger couldn't tell (INSTALL-AWS.md §4.4)"
  namespace           = "SDH/${var.pipeline}"
  metric_name         = "BreakGlassSignIns"
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.security_alerts.arn]
}

# --- A read of the RDS master secret ----------------------------------------------------------------------------

resource "aws_cloudwatch_event_rule" "master_secret_read" {
  name        = "${local.name}-master-secret-read"
  description = "A read of the RDS master secret (INSTALL-AWS.md §4.4)"
  state       = "ENABLED_WITH_ALL_CLOUDTRAIL_MANAGEMENT_EVENTS"
  event_pattern = jsonencode({
    source        = ["aws.secretsmanager"]
    "detail-type" = ["AWS API Call via CloudTrail"]
    detail = {
      eventSource = ["secretsmanager.amazonaws.com"]
      eventName   = ["GetSecretValue"]
      # By name, ARN or partial ARN: each holds the secret's name (the ARN less its random suffix).
      requestParameters = { secretId = [{ wildcard = "*${local.master_secret_name}*" }] }
    }
  })
}

resource "aws_cloudwatch_event_target" "master_secret_read" {
  rule = aws_cloudwatch_event_rule.master_secret_read.name
  arn  = aws_sns_topic.security_alerts.arn
}
