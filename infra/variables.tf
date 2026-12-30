variable "project_id" {
  type = string
}

variable "region" {
  description = "Used for Cloud Run, the buckets and the BigQuery datasets."
  type        = string
  default     = "europe-west2"
}

variable "image_tag" {
  type    = string
  default = "latest"
}

variable "enable_fault_injection" {
  description = "Let files named fault-<stage>-<kind> make jobs fail on purpose. Keep off in production."
  type        = bool
  default     = false
}
