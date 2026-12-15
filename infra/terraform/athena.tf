resource "aws_athena_workgroup" "lake" {
  name        = local.name
  description = "Queries over the synthetic financial lakehouse"

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = var.athena_bytes_scanned_cutoff

    result_configuration {
      output_location = "${local.bucket_uri}/${local.prefixes.athena}/"
      encryption_configuration {
        encryption_option = local.use_kms ? "SSE_KMS" : "SSE_S3"
        kms_key_arn       = var.kms_key_arn
      }
    }
  }
}

# The repository's Athena SQL pack, saved in the workgroup
resource "aws_athena_named_query" "sql_pack" {
  for_each = fileset("${path.module}/../../sql/athena", "*.sql")

  name      = trimsuffix(each.value, ".sql")
  workgroup = aws_athena_workgroup.lake.id
  database  = aws_glue_catalog_database.lake.name
  query     = file("${path.module}/../../sql/athena/${each.value}")
}
