# Terraform: AWS stack for the financial lakehouse

This configuration creates a reproducible version of the AWS environment that the project's recorded run
used. That run was configured by hand in the AWS console.

> **Status:** CI checks this configuration on every change with `terraform fmt`, `terraform validate`,
> `tflint` and `checkov`. It has **not yet been applied** to an AWS account. The first `apply` may surface
> account-specific issues, such as service quotas or Region availability.

## What it creates

| Area | Resources |
| --- | --- |
| Storage | One S3 bucket with `bronze/`, `silver/`, `quarantine/`, `iceberg/`, `cdc/`, `athena-results/` and `glue/` prefixes. Public access is blocked, the bucket is owner-enforced and versioned, and a bucket policy denies non-TLS requests. Encryption is SSE-S3 by default, or SSE-KMS when `kms_key_arn` is set. Lifecycle rules clean up temporary files, query results and old object versions. |
| Catalog | Glue Data Catalog database `financial_lakehouse_db` |
| Code | The `financial_lakehouse` package (zipped, content-hashed key) and the nine job scripts, uploaded to `glue/` |
| Jobs | Nine Glue 5.1 jobs: four Bronze-to-Silver, four data-quality and one Iceberg CDC merge. Every job is fully parameterised, runs one at a time and uses an encrypted security configuration. |
| Access | A Glue role with the AWS-managed `AWSGlueServiceRole` policy, plus S3 access scoped to each prefix: read-only for Bronze, CDC and code; read-write for curated zones |
| Orchestration | A Step Functions state machine: Bronze-to-Silver (parallel), then data quality (parallel), then an optional Iceberg initial load, then an optional CDC batch. It has logging, X-Ray tracing, and SNS notification on failure. |
| Schedule | An EventBridge Scheduler schedule for the batch pipeline, **disabled** unless `enable_schedule = true` |
| Alerting | An SNS topic (optional email subscription) and CloudWatch alarms for failed, timed-out or aborted pipeline runs |
| Analytics | An Athena workgroup with an enforced, encrypted result location and a per-query scan limit; the repository's SQL pack is saved as named queries |

The default bucket name includes your account ID and Region, so the stack can sit next to existing manually created resources without touching them.

## Deploy

Prerequisites: Terraform 1.6 or later, and AWS credentials for an account where you can create IAM roles.

```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars   # adjust as needed
terraform init
terraform plan -out tfplan
terraform apply tfplan
```

Commit the generated `.terraform.lock.hcl` so that later runs use the same provider versions.

## Run the pipeline

1. Generate the synthetic data, from the repository root:

   ```bash
   python scripts/generate_investor_data.py
   python scripts/generate_folio_data.py
   python scripts/generate_data.py
   python scripts/generate_nav_data.py
   ```

2. Upload the Bronze files. `terraform output bronze_upload_prefixes` prints the destination prefixes:

   ```bash
   BUCKET=$(terraform -chdir=infra/terraform output -raw bucket_name)
   aws s3 cp data/source/financial_transactions.csv s3://$BUCKET/bronze/financial_transactions/
   aws s3 cp data/source/investor_onboarding.csv    s3://$BUCKET/bronze/investor_onboarding/
   aws s3 cp data/source/folio_master.csv           s3://$BUCKET/bronze/folio_management/
   aws s3 cp data/source/nav_history.csv            s3://$BUCKET/bronze/nav_history/
   ```

3. Run the batch pipeline, and build the Iceberg table the first time:

   ```bash
   aws stepfunctions start-execution \
     --state-machine-arn "$(terraform -chdir=infra/terraform output -raw state_machine_arn)" \
     --input '{"iceberg_initial_load": true}'
   ```

4. Apply a CDC batch. Each batch goes under its own prefix, so a run reads only that batch:

   ```bash
   python scripts/generate_cdc_changes.py
   aws s3 cp data/source/cdc/financial_transactions/batch_0001.csv s3://$BUCKET/cdc/financial_transactions/batch_0001/
   aws stepfunctions start-execution \
     --state-machine-arn "$(terraform -chdir=infra/terraform output -raw state_machine_arn)" \
     --input "{\"cdc_changes_path\": \"s3://$BUCKET/cdc/financial_transactions/batch_0001/\"}"
   ```

   The sample batch contains three deliberately invalid rows. With the default `cdc_max_rejected = 0`,
   the merge job writes them to `quarantine/cdc/` and stops without changing the table, which is the
   intended safety behaviour. Set `cdc_max_rejected = 3` to apply the sample batch.

5. In Athena, select the project workgroup, run the saved query `06_current_transactions_from_cdc` once,
   then query `financial_lakehouse_db.current_financial_transactions`.

Silver Parquet tables for Athena can be registered with a Glue crawler or `CREATE EXTERNAL TABLE`, as in
the recorded run. This stack does not create crawlers.

## Cost and clean-up

Glue jobs bill per DPU-second, with a minimum per run. A full pipeline run is eight short jobs on two
workers each. Athena bills per data scanned, and the workgroup caps each query at 10 GB. Nothing runs on
a schedule unless you enable it.

To remove everything, set `force_destroy_bucket = true` and apply, then run `terraform destroy`. The
bucket is versioned, so it is not empty until its old versions are deleted too.

## Design notes

- **Parameters, not code edits.** Paths, the Iceberg table and optional row-count checks are job
  arguments. The scripts in `src/glue/` contain no account-specific values.
- **The CDC merge runs one at a time.** `max_concurrent_runs = 1` stops two merges racing on the same table.
- **Iceberg format version 2** keeps the table readable by Athena.
- **Least privilege for data.** The Glue role cannot write to Bronze or the code prefix, and the state
  machine can start only this stack's jobs.
- **checkov skips** are written next to each resource, with the reason (for example, no server access
  logging bucket, and SSE-S3 instead of a customer-managed key by default).
