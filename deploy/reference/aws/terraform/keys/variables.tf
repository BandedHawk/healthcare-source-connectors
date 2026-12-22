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

variable "stage_role_arns" {
  description = "The stages' roles, ../platform's output stage_role_arns: landing, splitter, convert, transform."
  type        = map(string)
  validation {
    condition = length(var.stage_role_arns) == 4 && alltrue([
      for s in ["landing", "splitter", "convert", "transform"] : contains(keys(var.stage_role_arns), s)
    ])
    error_message = "One role for each of landing, splitter, convert and transform."
  }
}

variable "gold_reader_role_arns" {
  description = <<-EOT
    Approved gold readers' roles, given Decrypt on the FHIR KEK (KEYS.md §4.1); the privacy official approves each.
  EOT
  type        = list(string)
  default     = []
}

variable "privacy_keks" {
  description = <<-EOT
    Makes the access-subjects and restrictions KEKs, for a pipeline under sdh.compliance.jurisdictions that keeps the
    access log or the lockbox (KEYS.md §2; PRIVACY-RUNBOOK.md §3). Destroyed with the rest at a contract's end.
  EOT
  type        = bool
  default     = false
}
