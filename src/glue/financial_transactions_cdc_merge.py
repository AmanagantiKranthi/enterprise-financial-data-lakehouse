"""AWS Glue job: merge CDC change files into the Iceberg Silver transactions table.

Run once with --mode initial_load (from Silver Parquet), then with --mode apply_changes for each batch of
AWS DMS-format change files. Needs --datalake-formats iceberg and the Glue Data Catalog configured as an
Iceberg catalog (both set by infra/terraform). Logic and guarantees: financial_lakehouse.cdc.
"""

from financial_lakehouse.jobs import run_cdc_merge

if __name__ == "__main__":
    run_cdc_merge()
