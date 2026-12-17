variable "catalog" {
  description = "Catalog that holds the bronze, silver, gold, ops and files schemas"
  type        = string
  default     = "registry_dev"
}

variable "lakehouse_url" {
  description = "S3 folder of the lakehouse, such as s3://my-bucket/company_records/lakehouse"
  type        = string
  validation {
    condition     = can(regex("^s3://[^/]+/.+[^/]$", var.lakehouse_url))
    error_message = "Give a folder inside a bucket, without a final slash."
  }
}

variable "site_data_url" {
  description = "S3 folder that the website reads"
  type        = string
  validation {
    condition     = can(regex("^s3://[^/]+/.+[^/]$", var.site_data_url))
    error_message = "Give a folder inside a bucket, without a final slash."
  }
}

variable "service_principal_id" {
  description = "Application id of the service principal that deploys and runs the job"
  type        = string
}

variable "owner_email" {
  description = "Person who can look at everything, without changing it"
  type        = string
}

variable "readers_group" {
  description = "Optional group that reads the published tables (gold) only"
  type        = string
  default     = null
}
