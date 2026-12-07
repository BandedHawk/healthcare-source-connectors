output "origin_bucket" {
  value = aws_s3_bucket.origin.bucket
}

output "logs_bucket" {
  value = aws_s3_bucket.logs.bucket
}

output "distribution_id" {
  value = aws_cloudfront_distribution.site.id
}

output "function_name" {
  value = aws_cloudfront_function.site.name
}

# What provenance-site.py check --at is given until the corporate site routes /fhir/* here.
output "base_url" {
  value = "https://${aws_cloudfront_distribution.site.domain_name}/${var.base_path}"
}

output "trail_arn" {
  description = "The trail recording every write to the origin bucket's files (R3 step 3)"
  value       = aws_cloudtrail.writes.arn
}

output "check_function" {
  description = "The scheduled check's Lambda (check.tf); provenance-site.sh deploy updates its digests"
  value       = aws_lambda_function.check.function_name
}

output "check_at" {
  description = "The address the scheduled check fetches"
  value       = local.check_at
}

output "alerts_topic" {
  description = "Where the check's alarms go; provenance-site.sh alerts EMAIL subscribes an address"
  value       = aws_sns_topic.alerts.arn
}
