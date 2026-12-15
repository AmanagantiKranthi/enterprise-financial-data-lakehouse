data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

locals {
  name       = "${var.project_name}-${var.environment}"
  account_id = data.aws_caller_identity.current.account_id
  partition  = data.aws_partition.current.partition

  bucket_name = coalesce(var.bucket_name, "${local.name}-${local.account_id}-${var.aws_region}")
  bucket_uri  = "s3://${local.bucket_name}"
  use_kms     = var.kms_key_arn != null

  # One prefix per lake zone
  prefixes = {
    bronze     = "bronze"
    silver     = "silver"
    quarantine = "quarantine"
    iceberg    = "iceberg"
    cdc        = "cdc"
    athena     = "athena-results"
    glue       = "glue"
  }

  datasets = {
    financial_transactions = "financial_transactions"
    investor_onboarding    = "investor_onboarding"
    folio_management       = "folio_management"
    nav_history            = "nav_history"
  }

  iceberg_table = "glue_catalog.${var.glue_database_name}.silver_financial_transactions_cdc"
}
