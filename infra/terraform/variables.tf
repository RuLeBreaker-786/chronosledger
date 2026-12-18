variable "region" {
  type    = string
  default = "ap-south-1" # Mumbai
}

variable "project" {
  type    = string
  default = "chronosledger"
}

variable "env" {
  type    = string
  default = "dev"
}

variable "sdk_pandas_version" {
  description = "AWS SDK for pandas managed layer version (provides pandas + pyarrow). Looked up via SSM public parameter."
  type        = string
  default     = "3.16.1"
}

variable "pandas_layer_arn_override" {
  description = "Optional: set a layer ARN directly if the SSM lookup is not available in your region."
  type        = string
  default     = ""
}

variable "lambda_memory_mb" {
  type    = number
  default = 3008
}

variable "lambda_timeout_s" {
  type    = number
  default = 300
}

variable "bronze_archive_after_days" {
  description = "Move raw bronze/ files to Glacier Instant Retrieval after N days"
  type        = number
  default     = 30
}

variable "bronze_expire_after_days" {
  type    = number
  default = 365
}

variable "athena_bytes_scanned_cutoff" {
  description = "Per-query safety limit in the Athena workgroup (cost guardrail)"
  type        = number
  default     = 1073741824 # 1 GiB
}
