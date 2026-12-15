# Pipeline: Bronze->Silver (4 jobs in parallel) -> data quality (4 in parallel)
#           -> optional Iceberg initial load -> optional CDC batch.
# Execution input (all optional):
#   {"iceberg_initial_load": true}                                  build the Iceberg table from Silver
#   {"cdc_changes_path": "s3://<bucket>/cdc/financial_transactions/batch_0001/"}   apply one change batch

locals {
  glue_sync = "arn:${local.partition}:states:::glue:startJobRun.sync"
  catch_all = [{ ErrorEquals = ["States.ALL"], ResultPath = "$.error", Next = "NotifyFailure" }]

  parallel_jobs = { for stage, suffix in { BronzeToSilver = "bronze_to_silver", DataQuality = "data_quality" } : stage => [
    for d in keys(local.datasets) : {
      StartAt = d
      States = {
        (d) = {
          Type       = "Task"
          Resource   = local.glue_sync
          Parameters = { JobName = aws_glue_job.this["${d}_${suffix}"].name }
          End        = true
        }
      }
    }
  ] }

  cdc_job_name = aws_glue_job.this["financial_transactions_cdc_merge"].name

  pipeline_definition = {
    Comment = "Synthetic financial lakehouse pipeline"
    StartAt = "BronzeToSilver"
    States = {
      BronzeToSilver = {
        Type       = "Parallel"
        Branches   = local.parallel_jobs.BronzeToSilver
        ResultPath = null
        Next       = "DataQuality"
        Catch      = local.catch_all
      }
      DataQuality = {
        Type       = "Parallel"
        Branches   = local.parallel_jobs.DataQuality
        ResultPath = null
        Next       = "InitialLoadRequested"
        Catch      = local.catch_all
      }
      InitialLoadRequested = {
        Type    = "Choice"
        Choices = [{ Variable = "$.iceberg_initial_load", IsPresent = true, Next = "InitialLoadEnabled" }]
        Default = "CdcRequested"
      }
      InitialLoadEnabled = {
        Type    = "Choice"
        Choices = [{ Variable = "$.iceberg_initial_load", BooleanEquals = true, Next = "IcebergInitialLoad" }]
        Default = "CdcRequested"
      }
      IcebergInitialLoad = {
        Type     = "Task"
        Resource = local.glue_sync
        Parameters = {
          JobName   = local.cdc_job_name
          Arguments = { "--mode" = "initial_load" }
        }
        ResultPath = null
        Next       = "CdcRequested"
        Catch      = local.catch_all
      }
      CdcRequested = {
        Type    = "Choice"
        Choices = [{ Variable = "$.cdc_changes_path", IsPresent = true, Next = "ApplyCdcBatch" }]
        Default = "Succeeded"
      }
      ApplyCdcBatch = {
        Type     = "Task"
        Resource = local.glue_sync
        Parameters = {
          JobName   = local.cdc_job_name
          Arguments = { "--mode" = "apply_changes", "--changes_path.$" = "$.cdc_changes_path" }
        }
        ResultPath = null
        Next       = "Succeeded"
        Catch      = local.catch_all
      }
      Succeeded = { Type = "Succeed" }
      NotifyFailure = {
        Type     = "Task"
        Resource = "arn:${local.partition}:states:::sns:publish"
        Parameters = {
          TopicArn    = aws_sns_topic.alerts.arn
          Subject     = "${local.name} pipeline failed"
          "Message.$" = "States.JsonToString($.error)"
        }
        Next = "Failed"
      }
      Failed = {
        Type  = "Fail"
        Error = "PipelineFailed"
        Cause = "A Glue job failed. See the execution history and the job's CloudWatch logs."
      }
    }
  }
}

resource "aws_cloudwatch_log_group" "pipeline" {
  #checkov:skip=CKV_AWS_158:Logs hold state-machine errors whose inputs are S3 paths and flags; default CloudWatch encryption.
  #checkov:skip=CKV_AWS_338:30-day retention is enough for a portfolio environment; configurable via log_retention_days.
  name              = "/aws/vendedlogs/states/${local.name}-pipeline"
  retention_in_days = var.log_retention_days
}

data "aws_iam_policy_document" "states_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["states.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role" "pipeline" {
  name               = "${local.name}-pipeline"
  assume_role_policy = data.aws_iam_policy_document.states_assume.json
}

data "aws_iam_policy_document" "pipeline" {
  statement {
    sid       = "RunGlueJobs"
    actions   = ["glue:StartJobRun", "glue:GetJobRun", "glue:GetJobRuns", "glue:BatchStopJobRun"]
    resources = [for job in aws_glue_job.this : job.arn]
  }

  statement {
    sid       = "NotifyOnFailure"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]
  }

  statement {
    # CloudWatch Logs delivery and X-Ray for Step Functions do not support resource-level permissions
    sid = "LogsAndTracing"
    actions = [
      "logs:CreateLogDelivery", "logs:GetLogDelivery", "logs:UpdateLogDelivery", "logs:DeleteLogDelivery",
      "logs:ListLogDeliveries", "logs:PutResourcePolicy", "logs:DescribeResourcePolicies", "logs:DescribeLogGroups",
      "xray:PutTraceSegments", "xray:PutTelemetryRecords", "xray:GetSamplingRules", "xray:GetSamplingTargets",
    ]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "pipeline" {
  name   = "run-pipeline"
  role   = aws_iam_role.pipeline.id
  policy = data.aws_iam_policy_document.pipeline.json
}

resource "aws_sfn_state_machine" "pipeline" {
  name       = "${local.name}-pipeline"
  role_arn   = aws_iam_role.pipeline.arn
  type       = "STANDARD"
  definition = jsonencode(local.pipeline_definition)

  logging_configuration {
    log_destination        = "${aws_cloudwatch_log_group.pipeline.arn}:*"
    include_execution_data = true # inputs are S3 paths and flags only
    level                  = "ERROR"
  }

  tracing_configuration {
    enabled = true
  }

  depends_on = [aws_iam_role_policy.pipeline]
}

# --- schedule (disabled by default) -------------------------------------------------------------------

data "aws_iam_policy_document" "scheduler_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role" "scheduler" {
  name               = "${local.name}-scheduler"
  assume_role_policy = data.aws_iam_policy_document.scheduler_assume.json
}

data "aws_iam_policy_document" "scheduler" {
  statement {
    actions   = ["states:StartExecution"]
    resources = [aws_sfn_state_machine.pipeline.arn]
  }
}

resource "aws_iam_role_policy" "scheduler" {
  name   = "start-pipeline"
  role   = aws_iam_role.scheduler.id
  policy = data.aws_iam_policy_document.scheduler.json
}

resource "aws_scheduler_schedule" "pipeline" {
  #checkov:skip=CKV_AWS_297:The schedule's only payload is an empty JSON object; the AWS-owned key is sufficient.
  name                         = "${local.name}-pipeline"
  description                  = "Runs the batch pipeline (no CDC batch). Disabled unless enable_schedule = true."
  state                        = var.enable_schedule ? "ENABLED" : "DISABLED"
  schedule_expression          = var.schedule_expression
  schedule_expression_timezone = var.schedule_timezone

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_sfn_state_machine.pipeline.arn
    role_arn = aws_iam_role.scheduler.arn
    input    = jsonencode({})
  }
}

# --- alerting -----------------------------------------------------------------------------------------

resource "aws_sns_topic" "alerts" {
  #checkov:skip=CKV_AWS_26:CloudWatch alarms cannot publish to a topic encrypted with the AWS-managed SNS key; messages carry no data.
  name = "${local.name}-pipeline-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  count     = var.alarm_email == null ? 0 : 1
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alarm_email
}

resource "aws_cloudwatch_metric_alarm" "pipeline_failed" {
  for_each = toset(["ExecutionsFailed", "ExecutionsTimedOut", "ExecutionsAborted"])

  alarm_name          = "${local.name}-pipeline-${each.key}"
  alarm_description   = "The ${local.name} pipeline state machine reported ${each.key}."
  namespace           = "AWS/States"
  metric_name         = each.key
  dimensions          = { StateMachineArn = aws_sfn_state_machine.pipeline.arn }
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}
