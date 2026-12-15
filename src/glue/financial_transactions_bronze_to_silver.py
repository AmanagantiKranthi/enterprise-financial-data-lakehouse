"""AWS Glue job: Financial transactions Bronze CSV -> Silver Parquet.

Job parameters: --target_path, and --source_path (CSV) or --source_database/--source_table (catalog);
optional --expected_count. The cleaning rules live in financial_lakehouse.silver; this script is
deployed with the financial_lakehouse package in --extra-py-files (see infra/terraform).
"""

from financial_lakehouse.jobs import run_bronze_to_silver

if __name__ == "__main__":
    run_bronze_to_silver("financial_transactions")
