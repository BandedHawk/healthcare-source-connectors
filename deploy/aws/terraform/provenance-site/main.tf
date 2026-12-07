# The provenance site's origin on the AWS proof of concept's account (TRANSFORM-PROVENANCE.md §7.1, §7.2;
# PROVENANCE-RUNBOOKS.md R1 step 6): an S3 bucket behind CloudFront, whose function applies the site's host rule
# (site.js). Until the corporate site's Cloudflare sends www.smiledigitalhealth.com/fhir/* here, it is reached at the
# distribution's own address (output base_url), which provenance-site.py check --at is given.
#
# Its own layer, apart from ../persistent and ../compute: poc.sh never creates or destroys it, and it stays up while
# the PoC is down. deploy/aws/provenance-site.sh applies it and deploys builds to it. Costs cents a month: the bucket
# holds under a megabyte, and CloudFront's traffic is within its free tier.
#
# Nothing here is secret or PHI: the site is public, and rebuilt from provenance-site/ in git. The bucket keeps
# every earlier version of a file, CloudFront's access logs are kept, and a trail records every write and delete of
# a file with who made it, for R3's evidence. check.tf checks the site hourly and alerts on a difference.

terraform {
  required_version = ">= 1.10"
  required_providers {
    aws     = { source = "hashicorp/aws", version = "~> 6.0" }
    archive = { source = "hashicorp/archive", version = "~> 2.7" }
  }
  backend "s3" {
    bucket       = "sdh-poc-tfstate-493469777520"
    key          = "provenance-site.tfstate"
    region       = "us-east-2"
    use_lockfile = true
  }
}

provider "aws" {
  region              = var.region
  allowed_account_ids = [var.account_id]
  default_tags { tags = { Project = "sdh-poc", Component = "provenance-site" } }
}

locals {
  name       = "sdh-poc-provenance-site"
  trail_name = "sdh-poc-provenance-writes"
  trail_arn  = "arn:aws:cloudtrail:${var.region}:${var.account_id}:trail/${local.trail_name}"
}

# --- The origin bucket ---------------------------------------------------------------------------------------------

resource "aws_s3_bucket" "origin" {
  bucket = "${local.name}-${var.account_id}"
}

resource "aws_s3_bucket_public_access_block" "origin" {
  bucket                  = aws_s3_bucket.origin.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "origin" {
  bucket = aws_s3_bucket.origin.id
  rule { object_ownership = "BucketOwnerEnforced" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "origin" {
  bucket = aws_s3_bucket.origin.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}

# Every version of every file served, so a failed check can be traced to what was there and when (R3).
resource "aws_s3_bucket_versioning" "origin" {
  bucket = aws_s3_bucket.origin.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_lifecycle_configuration" "origin" {
  bucket     = aws_s3_bucket.origin.id
  depends_on = [aws_s3_bucket_versioning.origin]
  rule {
    id     = "earlier-versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration { noncurrent_days = var.keep_days }
    abort_incomplete_multipart_upload { days_after_initiation = 1 }
  }
}

# Read only by this distribution (origin access control); ListBucket so a missing file answers 404, not 403.
data "aws_iam_policy_document" "origin" {
  statement {
    sid       = "CloudFrontReads"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.origin.arn}/*"]
    principals {
      type        = "Service"
      identifiers = ["cloudfront.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "AWS:SourceArn"
      values   = [aws_cloudfront_distribution.site.arn]
    }
  }
  statement {
    sid       = "CloudFrontLists"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.origin.arn]
    principals {
      type        = "Service"
      identifiers = ["cloudfront.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "AWS:SourceArn"
      values   = [aws_cloudfront_distribution.site.arn]
    }
  }
  statement {
    sid       = "TlsOnly"
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = [aws_s3_bucket.origin.arn, "${aws_s3_bucket.origin.arn}/*"]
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

resource "aws_s3_bucket_policy" "origin" {
  bucket     = aws_s3_bucket.origin.id
  policy     = data.aws_iam_policy_document.origin.json
  depends_on = [aws_s3_bucket_public_access_block.origin]
}

# --- Access logs -----------------------------------------------------------------------------------------------------
# CloudFront's standard logs are written with an ACL grant to its log delivery account, so this bucket keeps ACLs.

resource "aws_s3_bucket" "logs" {
  bucket = "sdh-poc-provenance-logs-${var.account_id}"
}

resource "aws_s3_bucket_public_access_block" "logs" {
  bucket                  = aws_s3_bucket.logs.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "logs" {
  bucket = aws_s3_bucket.logs.id
  rule { object_ownership = "BucketOwnerPreferred" }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "logs" {
  bucket = aws_s3_bucket.logs.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}

# CloudTrail writes its logs here too (the trail below), under cloudtrail/, only for this account's trail.
data "aws_iam_policy_document" "logs" {
  statement {
    sid       = "CloudTrailAclCheck"
    actions   = ["s3:GetBucketAcl"]
    resources = [aws_s3_bucket.logs.arn]
    principals {
      type        = "Service"
      identifiers = ["cloudtrail.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceArn"
      values   = [local.trail_arn]
    }
  }
  statement {
    sid       = "CloudTrailWrites"
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.logs.arn}/cloudtrail/AWSLogs/${var.account_id}/*"]
    principals {
      type        = "Service"
      identifiers = ["cloudtrail.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceArn"
      values   = [local.trail_arn]
    }
    condition {
      test     = "StringEquals"
      variable = "s3:x-amz-acl"
      values   = ["bucket-owner-full-control"]
    }
  }
  statement {
    sid       = "TlsOnly"
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = [aws_s3_bucket.logs.arn, "${aws_s3_bucket.logs.arn}/*"]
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

resource "aws_s3_bucket_policy" "logs" {
  bucket     = aws_s3_bucket.logs.id
  policy     = data.aws_iam_policy_document.logs.json
  depends_on = [aws_s3_bucket_public_access_block.logs]
}

resource "aws_s3_bucket_lifecycle_configuration" "logs" {
  bucket = aws_s3_bucket.logs.id
  rule {
    id     = "expire"
    status = "Enabled"
    filter {}
    expiration { days = var.keep_days }
  }
}

# --- CloudFront ------------------------------------------------------------------------------------------------------

resource "aws_cloudfront_origin_access_control" "site" {
  name                              = local.name
  description                       = "The provenance site's origin bucket"
  origin_access_control_origin_type = "s3"
  signing_behavior                  = "always"
  signing_protocol                  = "sigv4"
}

resource "aws_cloudfront_function" "site" {
  name    = local.name
  runtime = "cloudfront-js-2.0"
  comment = "The provenance site's host rule (provenance-site.py host_key)"
  publish = true
  code    = file("${path.module}/site.js")
}

data "aws_cloudfront_cache_policy" "optimized" {
  name = "Managed-CachingOptimized"
}

data "aws_cloudfront_response_headers_policy" "security" {
  name = "Managed-SecurityHeadersPolicy"
}

resource "aws_cloudfront_distribution" "site" {
  enabled         = true
  is_ipv6_enabled = true
  comment         = "The provenance site (TRANSFORM-PROVENANCE.md §7.1)"
  price_class     = "PriceClass_100"
  http_version    = "http2and3"

  origin {
    origin_id                = "origin"
    domain_name              = aws_s3_bucket.origin.bucket_regional_domain_name
    origin_access_control_id = aws_cloudfront_origin_access_control.site.id
  }

  # The function picks the file before the cache is looked up, so each variant is cached under its own file and
  # the cache key needs neither Accept nor the query. A deploy invalidates the base's paths.
  default_cache_behavior {
    target_origin_id           = "origin"
    viewer_protocol_policy     = "redirect-to-https"
    allowed_methods            = ["GET", "HEAD"]
    cached_methods             = ["GET", "HEAD"]
    compress                   = true
    cache_policy_id            = data.aws_cloudfront_cache_policy.optimized.id
    response_headers_policy_id = data.aws_cloudfront_response_headers_policy.security.id

    function_association {
      event_type   = "viewer-request"
      function_arn = aws_cloudfront_function.site.arn
    }
    function_association {
      event_type   = "viewer-response"
      function_arn = aws_cloudfront_function.site.arn
    }
  }

  logging_config {
    bucket          = aws_s3_bucket.logs.bucket_domain_name
    prefix          = "cloudfront/"
    include_cookies = false
  }

  restrictions {
    geo_restriction { restriction_type = "none" }
  }

  viewer_certificate {
    cloudfront_default_certificate = true
  }

  depends_on = [aws_s3_bucket_ownership_controls.logs]
}

# --- Who writes the site -------------------------------------------------------------------------------------------
# Every write and delete of a file in the origin bucket, with who made it, from where and when (R3 step 3): S3 data
# events, writes only (CloudFront's logs have the reads), and no management events, so it costs only its own events
# (cents) whether or not the account has another trail. Log file validation signs an hourly digest of the logs, so
# a log deleted or changed afterwards shows (provenance-site.sh writes). Stopping or changing the trail is a
# management event, kept 90 days in the account's event history regardless. A new trail records nothing for its
# first few minutes, while its selectors apply (seen 2026-12-06).

resource "aws_cloudtrail" "writes" {
  name                          = local.trail_name
  s3_bucket_name                = aws_s3_bucket.logs.id
  s3_key_prefix                 = "cloudtrail"
  is_multi_region_trail         = false
  include_global_service_events = false
  enable_log_file_validation    = true
  depends_on                    = [aws_s3_bucket_policy.logs]

  advanced_event_selector {
    name = "Writes to the origin bucket's files"
    field_selector {
      field  = "eventCategory"
      equals = ["Data"]
    }
    field_selector {
      field  = "resources.type"
      equals = ["AWS::S3::Object"]
    }
    field_selector {
      field       = "resources.ARN"
      starts_with = ["${aws_s3_bucket.origin.arn}/"]
    }
    field_selector {
      field  = "readOnly"
      equals = ["false"]
    }
  }
}
