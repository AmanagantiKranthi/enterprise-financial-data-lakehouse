variable "project_name" {
  description = "Prefix for resource names."
  type        = string
  default     = "financial-lakehouse"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,30}$", var.project_name))
    error_message = "Use 3-31 lowercase letters, digits or hyphens, starting with a letter."
  }
}

variable "environment" {
  description = "Environment name, used in resource names and tags."
  type        = string
  default     = "dev"

  validation {
    condition     = can(regex("^[a-z][a-z0-9]{1,9}$", var.environment))
    error_message = "Use 2-10 lowercase letters or digits, starting with a letter."
  }
}

variable "aws_region" {
  description = "AWS Region. The recorded project run used ap-south-1 (Mumbai)."
  type        = string
  default     = "ap-south-1"
}

variable "bucket_name" {
  description = "Data lake bucket name. Leave null to use <project>-<environment>-<account id>-<region>."
  type        = string
  default     = null
}

variable "force_destroy_bucket" {
  description = "Allow terraform destroy to delete a non-empty bucket. Keep false outside throwaway environments."
  type        = bool
  default     = false
}

variable "kms_key_arn" {
  description = "Optional customer-managed KMS key for S3, Athena results and Glue logs. Null uses SSE-S3. The key policy must allow the Glue role and CloudWatch Logs."
  type        = string
  default     = null
}

variable "glue_database_name" {
  description = "Glue Data Catalog database for Silver, Gold and Iceberg tables."
  type        = string
  default     = "financial_lakehouse_db"
}

variable "glue_version" {
  description = "AWS Glue version. 5.1 runs Spark 3.5.6, Python 3.11 and Iceberg 1.10; the tests use the same 3.5 line (PySpark 3.5.8)."
  type        = string
  default     = "5.1"
}

variable "glue_worker_type" {
  description = "Glue worker type."
  type        = string
  default     = "G.1X"
}

variable "glue_number_of_workers" {
  description = "Workers per job run (2 is the minimum for G.1X). The synthetic dataset is small."
  type        = number
  default     = 2
}

variable "glue_timeout_minutes" {
  description = "Maximum run time per Glue job."
  type        = number
  default     = 30
}

variable "expected_counts" {
  description = "Optional exact Bronze/Silver row counts per dataset, passed as --expected_count (empty map disables the check)."
  type        = map(number)
  default     = {}
}

variable "cdc_max_rejected" {
  description = "Invalid CDC change rows tolerated per batch before the merge job stops without changing the table."
  type        = number
  default     = 0
}

variable "enable_schedule" {
  description = "Run the pipeline on schedule_expression. Off by default so nothing runs (or costs) until you choose."
  type        = bool
  default     = false
}

variable "schedule_expression" {
  description = "EventBridge Scheduler expression for the pipeline, in schedule_timezone."
  type        = string
  default     = "cron(0 7 * * ? *)"
}

variable "schedule_timezone" {
  description = "Time zone for schedule_expression."
  type        = string
  default     = "Asia/Kolkata"
}

variable "alarm_email" {
  description = "Optional email address subscribed to pipeline failure notifications (confirm the subscription email)."
  type        = string
  default     = null
}

variable "log_retention_days" {
  description = "Retention for the Step Functions log group."
  type        = number
  default     = 30
}

variable "athena_bytes_scanned_cutoff" {
  description = "Per-query scan limit for the Athena workgroup, in bytes (default 10 GB)."
  type        = number
  default     = 10737418240
}
