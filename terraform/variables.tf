variable "region" {
  description = "AWS region (Vienna team -> Frankfurt)."
  type        = string
  default     = "eu-central-1"
}

variable "environment" {
  description = "dev, staging or prod: part of every resource name."
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be dev, staging or prod."
  }
}

variable "lake_bucket_name" {
  description = "Globally unique name of the data lake bucket."
  type        = string
  default     = "commodity-lake"
}

variable "raw_to_infrequent_access_days" {
  description = "Raw API responses are rarely read again: move them to cheaper storage after N days."
  type        = number
  default     = 30
}

variable "noncurrent_version_retention_days" {
  description = "How long overwritten or deleted objects stay recoverable."
  type        = number
  default     = 90
}

variable "pipeline_trusted_principals" {
  description = "ARNs allowed to assume the pipeline role (e.g. the EKS node or IRSA role, a CI role)."
  type        = list(string)
  default     = []
}
