# Enterprise Financial Data Lakehouse

[![CI](https://github.com/AmanagantiKranthi/enterprise-financial-data-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/AmanagantiKranthi/enterprise-financial-data-lakehouse/actions/workflows/ci.yml)
![AWS Glue 5.1](https://img.shields.io/badge/AWS%20Glue-5.1%20%7C%20Spark%203.5.6-FF9900?style=flat-square)
![Apache Iceberg](https://img.shields.io/badge/Apache%20Iceberg-1.10-2B6CB0?style=flat-square)
![Terraform](https://img.shields.io/badge/Terraform-validated-7B42BC?style=flat-square)

**AWS Data Engineering portfolio project | Synthetic Indian mutual fund / AMC analytics**

> **Implementation status:** The recorded AWS run is a **batch-oriented lakehouse MVP** on manually created resources. Since then the repository has added parameterised, tested Glue jobs, an **Apache Iceberg CDC merge**, **Terraform** for the whole stack (with Step Functions orchestration) and **CI**. These are tested locally and in GitHub Actions but **have not yet been deployed to AWS**. See [section 13](#13-current-implementation-status-and-roadmap). DMS itself and streaming ingestion are not implemented.
>
> **Architecture classification: Hybrid.** Synthetic data generation and separate Spark examples run in the local development environment (Windows / Docker). The implemented production-style data path for this portfolio project runs in AWS using S3, Glue, the Glue Data Catalog, and Athena. Power BI Desktop is used locally with CSV exports from Athena. The local Spark examples are not the execution engine for the AWS Glue pipeline.

This project demonstrates an end-to-end financial data engineering workflow using synthetic data: source-data generation, S3-based Bronze storage, AWS Glue / PySpark transformations, Glue Data Catalog discovery, Athena SQL analytics, portfolio valuation and reconciliation, and Power BI reporting.

All companies, investors, folios, schemes, transactions, and NAV values in this repository are fictional or synthetically generated. The project is not affiliated with KFintech or any AMC and does not use real investor or financial data.

---

## 1. Project objectives

- Build a small but realistic mutual-fund transfer-agent / AMC analytics data platform.
- Demonstrate a Bronze–Silver–Gold (medallion) data architecture on AWS.
- Process transaction, investor onboarding, folio master, and NAV datasets.
- Apply data cleansing, standardization, deduplication, and data-quality checks.
- Build investor-, folio-, scheme-, and AMC-level portfolio analytics.
- Identify portfolio positions that require reconciliation review.
- Publish analytical outputs in a two-page Power BI dashboard.
- Document implementation boundaries clearly and provide a foundation for future CDC, orchestration, governance, and IaC enhancements.

## 2. Business use case

A fictional mutual fund servicing environment requires analytics across these domains:

1. **Investor onboarding** – investor master and KYC status.
2. **Folio management** – investor-to-folio and AMC/scheme relationships.
3. **Transaction processing** – purchase, redemption, and switch transactions.
4. **NAV history** – daily synthetic NAV values by AMC and scheme.
5. **Portfolio analytics** – holdings, valuation, AUM, and reconciliation exceptions.

The resulting Gold datasets support operational analysis such as investor counts, folio counts, AMC and scheme AUM, and redemption-related exception review.

## 3. Implemented AWS architecture

Detailed architecture documentation and Mermaid source diagrams are available in the [`architecture/`](architecture/README.md) folder: [AWS batch lakehouse architecture](architecture/aws_batch_lakehouse_architecture.mmd), [Medallion data flow](architecture/medallion_data_flow.mmd), and [portfolio valuation / reconciliation flow](architecture/portfolio_valuation_reconciliation.mmd).

```mermaid
flowchart TD
    A[Python synthetic data generators] --> B[Amazon S3 - Bronze]
    B --> C[AWS Glue ETL - PySpark]
    C --> D[Amazon S3 - Silver / Parquet]
    D --> E[AWS Glue Crawlers]
    E --> F[AWS Glue Data Catalog]
    F --> G[Amazon Athena SQL]
    G --> H[Amazon S3 - Gold analytics]
    H --> I[Athena query results / CSV exports]
    I --> J[Power BI Desktop dashboard]
    C --> K[Glue data-quality jobs]
    K --> L[Amazon S3 - data-quality reports]
```

### Implemented data flow

1. Python scripts generate synthetic transaction, investor, folio, and NAV data.
2. Source files are uploaded to Amazon S3 Bronze prefixes.
3. AWS Glue ETL jobs use PySpark to clean, cast, validate, and write Silver Parquet datasets.
4. AWS Glue Crawlers discover schemas and register tables in the Glue Data Catalog.
5. Amazon Athena queries Silver tables to create and validate Gold analytical datasets.
6. Gold datasets are queried in Athena and exported as CSV files for Power BI Desktop.

### Medallion layers

| Layer | Purpose | Current implementation |
|---|---|---|
| Bronze | Preserve source-shaped data | CSV files in S3, including ingestion-date partitioning for transactions |
| Silver | Clean, standardize, validate, and store curated data | AWS Glue / PySpark jobs writing Parquet |
| Gold | Business-ready aggregates and analytics | Athena SQL CTAS tables stored in S3 as Parquet |
| Quarantine | Retain data-quality reports and reconciliation outputs | S3 prefixes for data-quality reports and exception datasets |

## 4. Technology stack

| Technology / service | Use in this project |
|---|---|
| Python | Synthetic data generation and validation utilities |
| PySpark / Apache Spark | Distributed transformation logic in Glue and local development |
| Amazon S3 | Bronze, Silver, Gold, and quality-report storage |
| AWS Glue ETL | Managed PySpark data transformations |
| AWS Glue Crawlers | Schema discovery for S3 datasets |
| AWS Glue Data Catalog | Table metadata used by Athena |
| Amazon Athena | SQL validation, aggregations, and Gold CTAS tables |
| Parquet / Snappy | Curated and analytical storage format |
| CSV | Synthetic source datasets and Power BI export files |
| Power BI Desktop | Portfolio and reconciliation reporting |
| Docker | Local Spark development / execution environment |
| Git / GitHub | Source control and project documentation |
| Apache Iceberg | CDC-maintained Silver transactions table (in the repository; not yet deployed) |
| Terraform | Infrastructure as code for the AWS stack (validated in CI; not yet applied) |
| AWS Step Functions, EventBridge Scheduler, SNS, CloudWatch | Pipeline orchestration, an optional schedule and failure alerting (defined in Terraform) |
| GitHub Actions, pytest, ruff, tflint, checkov | Continuous integration |

**AWS Region used during implementation:** `ap-south-1` (Asia Pacific – Mumbai). Replace account-specific resource names and bucket names when reproducing the project.

## 5. Data domains and generated volumes

The following counts are from the current synthetic project run; they are not industry benchmarks.

| Dataset | Generated / processed records | Notes |
|---|---:|---|
| Financial transactions | 10,000 | Purchase, redemption, and switch transactions |
| Investor onboarding | 10,000 | Fictional investor master records |
| Folio master | 12,000 | 10,000 base investor folios plus 2,000 additional folio assignments |
| NAV history | 5,220 | 20 AMC–scheme combinations across 261 generated weekdays |
| AMC count | 4 | Synthetic AMC identifiers |
| Scheme count | 5 | Synthetic scheme identifiers |
| AMC–scheme combinations | 20 | Four AMCs multiplied by five schemes |

The synthetic data snapshot is configured in `scripts/project_config.py` with a shared date window of **2025-11-28 through 2026-11-27**. Transaction generation is constrained to this same window, so generated transaction dates do not extend beyond the available NAV history. NAV values and market-day coverage are simulated. The generated NAV calendar uses weekdays and does not model official exchange / mutual-fund holidays or represent actual published NAVs. Update the shared date configuration deliberately when creating a new snapshot; regenerate both transactions and NAV history together.

## 6. Transformation and data-quality work

### Transaction pipeline

- Reads transaction CSV data from the S3 Bronze layer.
- Removes duplicate transaction IDs and standardizes selected identifiers.
- Casts `amount_inr` to `DECIMAL(18,2)` and transaction dates to date values.
- Filters records that fail required-field checks.
- Writes curated transaction data to the Silver Parquet layer.
- Builds transaction summaries by date, AMC, transaction type, status, and investor.

### Investor onboarding pipeline

- Processes the synthetic investor master dataset.
- Standardizes and validates required investor fields.
- Writes curated records to Silver Parquet.
- Produces KYC, investor-type, risk-profile, location, and demographic Gold summaries.

### Folio management pipeline

- Processes 12,000 synthetic folio records.
- Validates unique folio identifiers and required investor / AMC / scheme references.
- Checks relationships between folios and investor master records.
- Writes curated folio records to Silver Parquet.

### NAV pipeline

- Processes 5,220 synthetic NAV records.
- Validates required identifiers, NAV values, currency, dates, and AMC–scheme–date uniqueness.
- Writes curated NAV data to Silver Parquet.

### Source-controlled AWS Glue ETL scripts

The Glue jobs are thin entrypoints in [`src/glue/`](src/glue/). Their rules live in the [`financial_lakehouse`](src/financial_lakehouse/) package, so the same code runs in AWS Glue, in local Spark and in the tests. The four Bronze-to-Silver jobs:

| Glue job / domain | Repository source | Main responsibilities |
|---|---|---|
| Financial transactions | [`financial_transactions_bronze_to_silver.py`](src/glue/financial_transactions_bronze_to_silver.py) | Reads the transaction Bronze CSV, deduplicates transaction IDs, trims selected identifiers, casts amount/date fields, filters required values, checks the expected 10,000-row run, and writes Silver Parquet. |
| Investor onboarding | [`investor_onboarding_bronze_to_silver.py`](src/glue/investor_onboarding_bronze_to_silver.py) | Reads the investor table from the Glue Data Catalog, trims string fields, safely casts date fields, deduplicates investor IDs, validates required fields, and writes Silver Parquet. |
| Folio management | [`folio_management_bronze_to_silver.py`](src/glue/folio_management_bronze_to_silver.py) | Reads the folio table from the Glue Data Catalog, checks the expected schema, trims fields, removes duplicate folio IDs, validates required fields and business enumerations, and writes Snappy-compressed Silver Parquet. |
| NAV history | [`nav_history_bronze_to_silver.py`](src/glue/nav_history_bronze_to_silver.py) | Reads the NAV Bronze CSV, trims identifiers, casts date/value/timestamp fields, deduplicates AMC–scheme–date records, validates positive INR NAVs and non-future dates, checks the expected 5,220-row run, and writes Silver Parquet. |

These jobs are distinct from the local Spark examples in `src/transformations/`.

**Parameterised refactor (after the recorded run).** The original scripts had a hard-coded bucket, paths, Catalog tables and row counts (10,000 and 5,220). All of these are now job parameters:

| Job type | Parameters |
|---|---|
| Bronze to Silver | `--target_path`, and `--source_path` (CSV) or `--source_database` + `--source_table` (Catalog); optional `--expected_count` |
| Data quality | `--report_path`, and `--silver_path` (Parquet) or `--source_database` + `--source_table` |
| CDC merge | `--table`, `--mode initial_load` or `apply_changes`, `--silver_path`, `--changes_path`, `--quarantine_path`, `--max_rejected` |

To check that the refactor kept behaviour, the original eight scripts (with awsglue stubbed and paths redirected locally) and the refactored jobs were run on the same inputs. That covered the full synthetic snapshot, copies seeded with invalid records, and Silver data violating every data-quality rule. Silver rows, Silver schemas and data-quality results matched. The intended differences are:

- transaction IDs are trimmed *before* deduplication; the original could keep `' TXN1'` and `'TXN1'` as two rows with the same ID;
- the folio `DATASET_NOT_EMPTY` rule reports the record count, like the other domains, instead of 0/1;
- all domains write the same report columns, and an empty dataset produces a report with a failed rule instead of stopping first.

The recorded results in this README came from the original scripts. The refactored jobs have not yet been run in AWS.

### Source-controlled AWS Glue Data Quality scripts

The four data-quality jobs are also in [`src/glue/`](src/glue/), with their rules in [`quality.py`](src/financial_lakehouse/quality.py):

| Data domain | Repository source | Validation coverage |
|---|---|---|
| Financial transactions | [`financial_transactions_data_quality.py`](src/glue/financial_transactions_data_quality.py) | Dataset presence, duplicate transaction IDs, NULL required fields, empty identifiers, positive transaction amounts, and non-future transaction dates. |
| Investor onboarding | [`investor_onboarding_data_quality.py`](src/glue/investor_onboarding_data_quality.py) | Dataset presence, duplicate investor IDs and PAN values, required investor fields, 10-digit mobile numbers, valid dates, and valid KYC / investor-type / risk-profile values. |
| Folio management | [`folio_management_data_quality.py`](src/glue/folio_management_data_quality.py) | Dataset presence, unique folio IDs, required identifiers and dates, folio ID format, valid holding / nominee / status values, and AMC–scheme–name combinations. |
| NAV history | [`nav_history_data_quality.py`](src/glue/nav_history_data_quality.py) | Dataset presence, unique NAV IDs and AMC–scheme–date combinations, required identifiers and values, positive NAV, INR currency, non-future NAV dates, and required metadata. |

Each of these four scripts defines 13 checks and writes a quality report to its configured S3 report prefix. The jobs fail when one or more checks fail. These are validation/reporting jobs; they do not automatically repair source records or guarantee that every rejected record is copied to a quarantine dataset.

### Data-quality results

The transaction, investor onboarding, folio, and NAV Glue data-quality jobs each completed successfully in the recorded project run, with all 13 configured checks passing for each dataset. These checks cover matters such as non-empty datasets, duplicates, null / empty required values, invalid amounts or NAVs, invalid enumerations or currency, and future dates.

The data-quality jobs validate datasets and write reports; they should not be interpreted as automatically correcting or quarantining every invalid source record.

### Iceberg CDC merge (tested locally and in CI; not yet run in AWS)

The [`financial_transactions_cdc_merge`](src/glue/financial_transactions_cdc_merge.py) job keeps an Apache Iceberg (format v2) copy of Silver transactions current from change files in the **AWS DMS S3-target CSV layout**. Each row carries `Op` (I/U/D), and `change_seq` holds the DMS `AR_H_CHANGE_SEQ` header. The logic is in [`cdc.py`](src/financial_lakehouse/cdc.py):

1. Change values are typed with the same rules as Silver.
2. Invalid rows (unknown operation, missing sequence or key, incomplete insert or update) go to a quarantine prefix. Above `--max_rejected`, the job stops **before** changing the table.
3. Only the latest change per transaction in a batch is kept. Ordering comes from `change_seq`, because DMS does not keep transaction order in S3.
4. One `MERGE INTO` applies the batch. Changes older than a row's stored `change_seq` are ignored, so replaying a batch, or applying batches out of order, cannot roll data back.
5. Deletes are soft (`is_deleted`). A delete for an unknown key leaves a tombstone, so an older insert arriving later cannot revive the row. Athena reads current rows through the view in [`06_current_transactions_from_cdc.sql`](sql/athena/06_current_transactions_from_cdc.sql).

[`scripts/generate_cdc_changes.py`](scripts/generate_cdc_changes.py) writes a reproducible sample batch: settlements of pending transactions, reversals, new transactions, repeated changes within the batch, and three invalid rows. CI applies it to the full snapshot with PySpark 3.5.8 and Iceberg 1.10 (Glue 5.1 runs Spark 3.5.6 and Iceberg 1.10). The expected result is 83 keys changed and 10,007 active plus 18 deleted rows. Tests also cover replay, late batches, delete-before-insert and quarantine.

DMS itself, and the source database it would read from, are not part of this repository.

## 7. Portfolio valuation and reconciliation methodology

The portfolio module uses a deliberately simplified synthetic valuation model:

- Only `SUCCESS` PURCHASE and REDEMPTION transactions are included in the initial holdings calculation.
- Units for each eligible transaction are calculated using the latest available NAV on or before that transaction date (as-of NAV).
- Successful purchases increase units; successful redemptions decrease units.
- `FAILED` and `PENDING` transactions are excluded.
- `SWITCH` transactions are excluded from the initial holdings calculation because source- and destination-scheme details are not modelled in the synthetic source data.
- No opening-unit balances are supplied. Negative net-unit positions are therefore retained as reconciliation exceptions rather than silently set to zero.

This is a portfolio analytics simulation, not a production mutual-fund allotment or accounting engine. It does not model settlement timing, exit loads, fees, rounding rules, reversals, opening holdings, or full switch processing. In a real system, a redemption-only or negative position may be explainable by opening balances or other activity that is outside this simulation.

### Validated portfolio results

| Metric | Result |
|---|---:|
| Eligible successful purchase / redemption transactions | 8,910 |
| Source investor–folio–AMC–scheme positions | 6,092 |
| Positive / valid holdings | 4,457 |
| Negative positions retained as exceptions | 1,635 |
| Redemption-only exception positions | 1,172 |
| Over-redemption exception positions | 463 |
| Investors with valid holdings | 4,155 |
| Total folios represented in valid holdings | 4,457 |
| Total simulated portfolio valuation | **₹211,944,527.94 (approximately ₹21.19 crore)** |

### Reconciliation validation

The project validated that:

- Investor-wise, scheme-wise, AMC-wise, and dashboard AUM totals all reconcile to ₹211,944,527.94.
- The 4,457 positive positions appear in the valid-holdings dataset.
- The 1,635 negative positions appear in the reconciliation-exceptions dataset.
- There are no overlaps between valid holdings and exception positions in the validated run.
- Source position coverage reconciles: `6,092 = 4,457 + 1,635`.

The AUM figure is entirely synthetic and must not be presented as real customer assets under management or an actual AMC valuation.

## 8. Gold analytics datasets

The current AWS Glue Data Catalog database is `financial_lakehouse_db`. Important Gold outputs include:

| Gold dataset / table | Purpose |
|---|---|
| `gold_investor_kyc_summary` | KYC status analytics |
| `gold_investor_type_summary` | Investor-type distribution |
| `gold_investor_risk_summary` | Risk-profile distribution |
| `gold_investor_location_summary` | Investor location analytics |
| `gold_investor_demographics_summary` | Synthetic investor demographics |
| `gold_portfolio_reconciliation_exceptions` | Negative positions requiring review |
| `gold_investor_portfolio_holdings` | Positive net-unit holdings |
| `gold_investor_portfolio_valuation` | Latest-NAV-based simulated valuation |
| `gold_scheme_aum_summary_v2` | AMC / scheme-level AUM summary |
| `gold_investor_portfolio_summary` | Investor-level portfolio summary |
| `gold_portfolio_dashboard_kpis` | Consolidated portfolio dashboard KPIs |
| `gold_amc_aum_summary_v2` | AMC-level AUM summary |

The `_v2` suffix identifies corrected summary tables created after earlier aggregation outputs were found to be inflated. Use the validated `_v2` tables for scheme- and AMC-level AUM reporting.


## KYC compliance exception reporting

The project includes a local Python utility for identifying potential KYC-related transaction exceptions by comparing the Investor Master dataset with transaction records.

**Validation script:** [`validate_kyc_compliance.py`](scripts/validate_kyc_compliance.py)

Run from the repository root:

```powershell
python scripts/validate_kyc_compliance.py
```

### Business rules

| Condition | Classification |
|---|---|
| `REJECTED` KYC + `SUCCESS` transaction | High-priority review |
| `PENDING` KYC + `SUCCESS` transaction | Policy review |
| `VERIFIED` KYC + `SUCCESS` transaction | No KYC exception |
| Missing investor reference | Data-quality review |
| Invalid KYC status | Data-quality review |

### Generated reports

The utility generates two local CSV reports:

| Report | Location | Purpose |
|---|---|---|
| Exception details | `data/gold/kyc_compliance/kyc_compliance_exceptions.csv` | Transaction-level exception records |
| Exception summary | `data/gold/kyc_compliance/kyc_compliance_summary.csv` | Exception counts and INR amounts by category |

### Implementation notes and limitations

- The utility reads the synthetic Investor Master and transaction CSV files.
- It does not modify source records or automatically block, approve, or reverse transactions.
- It compares the current Investor Master KYC status with historical transaction records. Effective-date KYC history is not available in the current source model.
- Therefore, the reported exceptions are potential business-rule exceptions requiring review, not confirmed regulatory violations.
- This is a local Python reporting utility, separate from the AWS Glue Data Quality jobs.
- Automated tests are maintained in [`test_kyc_compliance.py`](tests/test_kyc_compliance.py).



## Athena SQL validation and reporting

Reusable Athena validation and reporting queries are maintained in the [SQL folder](sql/README.md). The pack includes cross-level AUM reconciliation, source-position coverage validation, AMC / scheme AUM reporting, and exception breakdown queries.

## Automated tests

Two suites run in [GitHub Actions](.github/workflows/ci.yml) on every push and pull request:

- the original `unittest` suite for the generators and the KYC utility (see [tests/README.md](tests/README.md));
- a `pytest` suite that runs the Glue job logic in local Spark (PySpark 3.5.8 on Java 17; Glue 5.1 runs Spark 3.5.6, and 3.5.8 is a later patch release with a security fix):
  - cleaning and all 52 data-quality rules, with small inputs;
  - every job end to end on the full synthetic snapshot, which reproduces the recorded counts;
  - the Iceberg CDC merge (Iceberg 1.10).

CI also lints the Python with ruff, and checks the Terraform with `fmt`, `validate`, `tflint` and `checkov`.

Run locally from the repository root (Python 3.11 and Java 17 or later):

```powershell
pip install -e ".[dev]"
python -m unittest discover -s tests -v
python -m pytest
```

Iceberg tests are skipped locally unless `ICEBERG_SPARK_PACKAGE` names the Iceberg runtime (CI sets `org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.0`). The tests do not call AWS services.

## 9. Power BI dashboard

The Power BI report is designed as two pages:

### Page 1 — Portfolio Overview

- Total Portfolio AUM
- Total Investors
- Total Folios
- Total AMCs
- Total Schemes
- AMC-wise AUM distribution
- Scheme-wise AUM comparison by AMC

### Page 2 — Reconciliation Analysis

- Total Reconciliation Exceptions
- Redemption-only Exceptions
- Over-redemption Exceptions
- Affected Investors
- Affected Folios
- AMC-wise reconciliation exception breakdown

The current report uses CSV exports generated from Athena query results. It is not a live DirectQuery connection to Athena. Refreshing the dashboard requires exporting updated results and refreshing / replacing the corresponding imported data in Power BI.

**Dashboard file:** `Enterprise_Financial_Portfolio_Analytics_Dashboard_Final_Professional.pbix`

## 10. Repository structure

```text
enterprise-financial-data-lakehouse/
├── .github/
│   ├── workflows/ci.yml       # Lint, tests (Spark, Iceberg), Terraform checks
│   └── dependabot.yml
├── README.md
├── pyproject.toml             # financial_lakehouse package, dev tools, pytest and ruff settings
├── architecture/              # Architecture diagrams and design material
├── data/                      # Local synthetic data (not committed)
│   ├── source/                # Generated CSVs, plus cdc/ change batches
│   ├── bronze/ silver/ gold/ quarantine/
├── infra/
│   └── terraform/             # AWS stack: S3, IAM, Glue, Step Functions, scheduler, alarms, Athena
├── scripts/
│   ├── project_config.py      # Shared synthetic snapshot date boundaries
│   ├── generate_investor_data.py
│   ├── generate_folio_data.py
│   ├── generate_data.py
│   ├── generate_nav_data.py
│   ├── generate_cdc_changes.py  # DMS-format CDC sample batch
│   ├── validate_kyc_compliance.py
│   ├── validate_silver_quality.py
│   ├── verify_silver.py
│   └── verify_gold.py
├── sql/
│   ├── README.md
│   └── athena/                # AUM, coverage and exception SQL; view over the CDC table
├── src/
│   ├── financial_lakehouse/   # Cleaning rules, data-quality rules, CDC merge, job runners
│   ├── glue/                  # Nine Glue job entrypoints (4 ETL, 4 data quality, 1 CDC merge)
│   └── transformations/       # Separate local Spark examples
├── tests/
│   ├── test_generators.py, test_kyc_compliance.py   # unittest suite
│   └── test_silver.py, test_quality.py, test_jobs.py, test_cdc.py   # pytest + Spark
└── Enterprise_Financial_Portfolio_Analytics_Dashboard_Final_Professional.pbix
```

Generated data files, Terraform state and the Python virtual environment are excluded by `.gitignore`.

## 11. Running the local development utilities

The repository includes Python data-generation utilities, separate local Spark transformation examples, and source code for the eight AWS Glue jobs (four Bronze-to-Silver ETL jobs and four Data Quality validation jobs). Use a Python 3.11 or 3.12 virtual environment for the local scripts (the Glue jobs target Python 3.11, as in Glue 5.1). The recorded AWS run used manually configured Glue jobs. [`infra/terraform`](infra/terraform/README.md) now provisions the stack and deploys the jobs, but it has not yet been applied.

From PowerShell, run commands from the repository root.

Generate the synthetic source datasets in dependency order. Run these commands from the repository root:

1. Generate the investor onboarding master. This creates investor IDs `INV00001` through `INV10000`.
   ```powershell
   python scripts/generate_investor_data.py
   ```
2. Generate folio records that use the same investor ID range.
   ```powershell
   python scripts/generate_folio_data.py
   ```
3. Generate transactions. This script reads both `investor_onboarding.csv` and `folio_master.csv`.
   ```powershell
   python scripts/generate_data.py
   ```
4. Generate NAV history from the AMC–scheme combinations in the folio master.
   ```powershell
   python scripts/generate_nav_data.py
   ```

The investor generator uses a fixed random seed and reserved `.test` email addresses. Names, PAN-like identifiers, and mobile numbers are synthetic test values and must not be treated as real investor information. The transaction and NAV generators use the same date boundaries from `scripts/project_config.py`; transaction dates must remain inside the available NAV coverage window.

Local Spark transformations can be run in the configured Docker Spark environment. Example commands used during local development:

```powershell
docker run --rm -v "${PWD}:/workspace" --entrypoint /opt/spark/bin/spark-submit apache/spark:4.1.1-python3 /workspace/src/transformations/silver_transform.py
```

```powershell
docker run --rm -v "${PWD}:/workspace" --entrypoint /opt/spark/bin/spark-submit apache/spark:4.1.1-python3 /workspace/src/transformations/gold_transform.py
```

The Glue jobs themselves also run locally, because they fall back to local Spark when the awsglue library is absent:

```powershell
pip install -e ".[dev]"
python src/glue/nav_history_bronze_to_silver.py --JOB_NAME local --source_path data/source/nav_history.csv --target_path data/silver/nav_history
python src/glue/nav_history_data_quality.py --JOB_NAME local --silver_path data/silver/nav_history --report_path data/quarantine/data_quality_reports/nav_history
```

These local Spark commands demonstrate the local development path; they are distinct from the AWS Glue jobs used for the current AWS batch implementation.

## 12. AWS reproduction notes

The recorded run used AWS resources created by hand. To reproduce the environment, use the Terraform in [`infra/terraform`](infra/terraform/README.md). It creates the bucket, IAM roles, Glue database and jobs, Step Functions pipeline, a disabled schedule, alarms and an Athena workgroup, and it explains how to upload data and run the pipeline. CI validates the configuration, but it has not yet been applied to an AWS account.

Do not commit AWS access keys, secret keys, session tokens, account-specific credentials, `.env` files, or sensitive customer data. Use IAM roles and locally configured AWS credentials where appropriate. Replace the implementation bucket name and any account-specific resource identifiers with your own values.

AWS Glue jobs and Athena queries can incur charges. Run only the jobs needed for the current exercise, review billing, and remove resources that are no longer required.

## 13. Current implementation status and roadmap

### Ran in AWS (recorded project run)

- [x] Synthetic investor, folio, transaction, and NAV data generation (including a reproducible investor onboarding generator)
- [x] S3 Bronze storage
- [x] AWS Glue / PySpark Bronze-to-Silver processing
- [x] Silver Parquet outputs and Glue Data Catalog tables
- [x] Glue data-quality validation jobs and reports
- [x] Athena Gold analytics and portfolio calculations
- [x] Portfolio valuation and reconciliation exception outputs
- [x] Investor-, AMC-, scheme-, and dashboard-level summaries
- [x] Power BI two-page reporting datasets and report development

### In the repository, tested locally and in CI, not yet deployed to AWS

- [x] Parameterised Glue jobs with shared, unit-tested rules, and a recorded parity check against the original scripts
- [x] Apache Iceberg table with an incremental CDC merge (DMS-format change files; replay and out-of-order safe)
- [x] Terraform infrastructure as code (S3, IAM, Glue, Step Functions, EventBridge Scheduler, SNS, CloudWatch alarms, Athena)
- [x] AWS Step Functions orchestration and a (disabled) EventBridge schedule, defined in Terraform
- [x] GitHub Actions CI: lint, unit and end-to-end Spark tests, Iceberg tests, Terraform checks; Dependabot updates

### Planned, not yet implemented

- [ ] Apply the Terraform stack and re-run the pipeline in AWS with the refactored jobs
- [ ] AWS DMS full load and CDC from a source database (the merge already accepts DMS output)
- [ ] Streaming ingestion with Amazon Kinesis or Apache Kafka
- [ ] Gold layer as code (Athena CTAS or Spark) instead of console-created tables
- [ ] Amazon Redshift warehouse integration
- [ ] Lake Formation governance and fine-grained access control
- [ ] CloudWatch dashboards and operational runbooks (failure alarms are already defined)
- [ ] Automated deployment (CD) from GitHub Actions

## 14. Important limitations

- This is a portfolio / learning project, not a production financial system.
- All datasets and financial values are synthetic.
- The recorded AWS processing is batch-oriented. The CDC merge processes change files in batches; there is no streaming ingestion.
- NAV dates are generated weekdays and do not represent official market holiday calendars or actual NAV prices.
- Portfolio valuation uses the simplified assumptions described above and excludes switch transactions and opening balances.
- The Power BI report imports Athena CSV exports rather than querying Athena live.
- The Terraform stack, the refactored Glue jobs and the CDC merge are tested locally and in CI but have not yet been deployed to AWS.

## 15. Project disclaimer

This project is an independent technical portfolio exercise. It is not an official KFintech implementation and is not affiliated with KFintech, any AMC, or any financial institution. All investor identifiers, PAN-like values, contact fields, folios, transactions, schemes, NAVs, and valuation amounts are synthetic and must not be treated as real personal, regulated, or financial information.
