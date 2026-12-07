variable "region" {
  type    = string
  default = "us-east-2"
}

variable "account_id" {
  type    = string
  default = "493469777520"
}

# Where the site's paths sit, as in its canonical base https://www.smiledigitalhealth.com/fhir/sdh, so the corporate
# site's Cloudflare can send /fhir/* here unchanged (TRANSFORM-PROVENANCE.md §7.2).
variable "base_path" {
  type    = string
  default = "fhir/sdh"
}

# Days a replaced or deleted file's earlier version, and an access log, are kept: evidence for a failed check
# (PROVENANCE-RUNBOOKS.md R3) a year back and a little more.
variable "keep_days" {
  type    = number
  default = 400
}
