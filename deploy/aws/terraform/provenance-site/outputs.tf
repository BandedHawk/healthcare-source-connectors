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
