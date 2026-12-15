output "bucket_name" {
  description = "Data lake bucket."
  value       = aws_s3_bucket.lake.bucket
}

output "bronze_upload_prefixes" {
  description = "Where to upload each Bronze CSV before running the pipeline."
  value       = { for d in keys(local.datasets) : d => "${local.bucket_uri}/${local.prefixes.bronze}/${d}/" }
}

output "glue_database" {
  description = "Glue Data Catalog database."
  value       = aws_glue_catalog_database.lake.name
}

output "glue_jobs" {
  description = "Glue job names by role."
  value       = { for key, job in aws_glue_job.this : key => job.name }
}

output "iceberg_table" {
  description = "Iceberg table maintained by the CDC merge job (Spark identifier)."
  value       = local.iceberg_table
}

output "state_machine_arn" {
  description = "Step Functions pipeline."
  value       = aws_sfn_state_machine.pipeline.arn
}

output "athena_workgroup" {
  description = "Athena workgroup with enforced result location and scan limit."
  value       = aws_athena_workgroup.lake.name
}

output "alerts_topic_arn" {
  description = "SNS topic for pipeline failures."
  value       = aws_sns_topic.alerts.arn
}

output "start_pipeline_command" {
  description = "Example: run the batch pipeline and build the Iceberg table."
  value       = "aws stepfunctions start-execution --state-machine-arn ${aws_sfn_state_machine.pipeline.arn} --input '{\"iceberg_initial_load\": true}'"
}
