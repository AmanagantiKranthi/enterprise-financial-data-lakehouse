resource "aws_glue_catalog_database" "lake" {
  name        = var.glue_database_name
  description = "Synthetic financial lakehouse: Silver, Gold and Iceberg tables"
}

# --- code deployment --------------------------------------------------------------------------------

locals {
  package_dir = "${path.module}/../../src/financial_lakehouse"
  scripts_dir = "${path.module}/../../src/glue"
  scripts     = toset([for f in fileset(local.scripts_dir, "*.py") : trimsuffix(f, ".py")])
}

# The financial_lakehouse package, zipped with its folder at the archive root, for --extra-py-files
data "archive_file" "package" {
  type        = "zip"
  output_path = "${path.module}/build/financial_lakehouse.zip"

  dynamic "source" {
    for_each = fileset(local.package_dir, "*.py")
    content {
      content  = file("${local.package_dir}/${source.value}")
      filename = "financial_lakehouse/${source.value}"
    }
  }
}

resource "aws_s3_object" "package" {
  bucket = aws_s3_bucket.lake.id
  # The content hash in the key makes every code change visible to the jobs' default arguments
  key    = "${local.prefixes.glue}/libs/financial_lakehouse-${substr(data.archive_file.package.output_md5, 0, 12)}.zip"
  source = data.archive_file.package.output_path
  etag   = data.archive_file.package.output_md5
}

resource "aws_s3_object" "script" {
  for_each = local.scripts
  bucket   = aws_s3_bucket.lake.id
  key      = "${local.prefixes.glue}/scripts/${each.key}.py"
  source   = "${local.scripts_dir}/${each.key}.py"
  etag     = filemd5("${local.scripts_dir}/${each.key}.py")
}

# --- IAM ----------------------------------------------------------------------------------------------

data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role" "glue" {
  name               = "${local.name}-glue-jobs"
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
}

# AWS-managed baseline for Glue jobs (CloudWatch logs and metrics, Data Catalog)
resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:${local.partition}:iam::aws:policy/service-role/AWSGlueServiceRole"
}

data "aws_iam_policy_document" "glue_data" {
  statement {
    sid       = "ListLakeBucket"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.lake.arn]
  }

  statement {
    sid     = "ReadCodeAndBronze"
    actions = ["s3:GetObject"]
    resources = [
      "${aws_s3_bucket.lake.arn}/${local.prefixes.glue}/*",
      "${aws_s3_bucket.lake.arn}/${local.prefixes.bronze}/*",
      "${aws_s3_bucket.lake.arn}/${local.prefixes.cdc}/*",
    ]
  }

  statement {
    sid     = "ReadWriteCuratedZones"
    actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = [
      "${aws_s3_bucket.lake.arn}/${local.prefixes.silver}/*",
      "${aws_s3_bucket.lake.arn}/${local.prefixes.quarantine}/*",
      "${aws_s3_bucket.lake.arn}/${local.prefixes.iceberg}/*",
      "${aws_s3_bucket.lake.arn}/${local.prefixes.glue}/temp/*",
    ]
  }

  dynamic "statement" {
    for_each = local.use_kms ? [var.kms_key_arn] : []
    content {
      sid       = "UseLakeKey"
      actions   = ["kms:Decrypt", "kms:GenerateDataKey"]
      resources = [statement.value]
    }
  }
}

resource "aws_iam_role_policy" "glue_data" {
  name   = "lake-data-access"
  role   = aws_iam_role.glue.id
  policy = data.aws_iam_policy_document.glue_data.json
}

resource "aws_glue_security_configuration" "lake" {
  #checkov:skip=CKV_AWS_99:CloudWatch and bookmark encryption need a customer-managed key; they switch on when kms_key_arn is set.
  name = "${local.name}-glue"

  encryption_configuration {
    s3_encryption {
      s3_encryption_mode = local.use_kms ? "SSE-KMS" : "SSE-S3"
      kms_key_arn        = var.kms_key_arn
    }
    cloudwatch_encryption {
      cloudwatch_encryption_mode = local.use_kms ? "SSE-KMS" : "DISABLED"
      kms_key_arn                = var.kms_key_arn
    }
    job_bookmarks_encryption {
      job_bookmarks_encryption_mode = local.use_kms ? "CSE-KMS" : "DISABLED"
      kms_key_arn                   = var.kms_key_arn
    }
  }
}

# --- jobs ---------------------------------------------------------------------------------------------

locals {
  common_arguments = {
    "--extra-py-files"                   = "${local.bucket_uri}/${aws_s3_object.package.key}"
    "--TempDir"                          = "${local.bucket_uri}/${local.prefixes.glue}/temp/"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-glue-datacatalog"          = "true"
    "--job-bookmark-option"              = "job-bookmark-disable"
  }

  silver_path = { for d in keys(local.datasets) : d => "${local.bucket_uri}/${local.prefixes.silver}/${d}/" }

  bronze_to_silver_jobs = {
    for d in keys(local.datasets) : "${d}_bronze_to_silver" => merge(
      {
        "--source_path" = "${local.bucket_uri}/${local.prefixes.bronze}/${d}/"
        "--target_path" = local.silver_path[d]
      },
      contains(keys(var.expected_counts), d) ? { "--expected_count" = tostring(var.expected_counts[d]) } : {},
    )
  }

  data_quality_jobs = {
    for d in keys(local.datasets) : "${d}_data_quality" => {
      "--silver_path" = local.silver_path[d]
      "--report_path" = "${local.bucket_uri}/${local.prefixes.quarantine}/data_quality_reports/${d}/"
    }
  }

  iceberg_spark_conf = join(" --conf ", [
    "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.glue_catalog=org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.glue_catalog.warehouse=${local.bucket_uri}/${local.prefixes.iceberg}/",
    "spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
    "spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
  ])

  cdc_jobs = {
    financial_transactions_cdc_merge = {
      "--datalake-formats" = "iceberg"
      "--conf"             = local.iceberg_spark_conf
      "--table"            = local.iceberg_table
      "--mode"             = "apply_changes"
      "--silver_path"      = local.silver_path.financial_transactions
      "--changes_path"     = "${local.bucket_uri}/${local.prefixes.cdc}/financial_transactions/incoming/"
      "--quarantine_path"  = "${local.bucket_uri}/${local.prefixes.quarantine}/cdc/financial_transactions/"
      "--max_rejected"     = tostring(var.cdc_max_rejected)
    }
  }

  jobs = merge(local.bronze_to_silver_jobs, local.data_quality_jobs, local.cdc_jobs)
}

resource "aws_glue_job" "this" {
  for_each = local.jobs

  name                   = "${local.name}-${replace(each.key, "_", "-")}"
  description            = "Synthetic financial lakehouse: ${each.key}"
  role_arn               = aws_iam_role.glue.arn
  glue_version           = var.glue_version
  worker_type            = var.glue_worker_type
  number_of_workers      = var.glue_number_of_workers
  timeout                = var.glue_timeout_minutes
  max_retries            = 0
  security_configuration = aws_glue_security_configuration.lake.name

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "${local.bucket_uri}/${aws_s3_object.script[each.key].key}"
  }

  # One run at a time per job; the CDC merge in particular must not run concurrently
  execution_property {
    max_concurrent_runs = 1
  }

  default_arguments = merge(local.common_arguments, each.value)
}
