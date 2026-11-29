variable "pipeline" {
  description = "The pipeline's name, as ../platform's."
  type        = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9]{0,30}$", var.pipeline))
    error_message = "A pipeline's name is lower-case letters and digits, starting with a letter."
  }
}

variable "region" {
  type    = string
  default = "us-east-2"
}

variable "account_id" {
  type = string
}

variable "key_custodians_role_arn" {
  description = "The custodians' role, assumed with MFA, which this is applied as (KEYS.md §3)."
  type        = string
}

variable "gold_reader_role_arns" {
  description = <<-EOT
    Approved gold readers' roles, given Decrypt on the FHIR KEK (KEYS.md §4.1); the privacy official approves each.
  EOT
  type        = list(string)
  default     = []
}
