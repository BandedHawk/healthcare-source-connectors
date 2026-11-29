# The images in the account's own registry: the vendor's signed images, checked with cosign and copied by digest
# (INSTALL-AWS.md §3.4), so the nodes pull through the ECR endpoints and not through the firewall. Tags can't be
# moved, and the stages are deployed by digest anyway (values.env). The firewall lets no other registry in, so the
# platform services' images (KEDA, cert-manager, the collector) and the helper images the install guide runs
# (postgres for psql, apache/kafka for the topic and ACL scripts) are copied the same way, by digest, into mirror/.

locals {
  repositories = concat(
    ["landing-connector", "split-stage", "convert-stage", "transform-stage"],
    [for m in ["postgres", "kafka", "keda", "keda-metrics-apiserver", "keda-admission-webhooks",
      "cert-manager-controller", "cert-manager-webhook", "cert-manager-cainjector", "cert-manager-startupapicheck",
    "opentelemetry-collector-contrib"] : "mirror/${m}"],
  )
}

resource "aws_ecr_repository" "this" {
  for_each             = toset(local.repositories)
  name                 = "sdh/${each.key}"
  image_tag_mutability = "IMMUTABLE"
  image_scanning_configuration { scan_on_push = true }
  encryption_configuration {
    encryption_type = "KMS"
    kms_key         = aws_kms_key.platform.arn
  }
}
