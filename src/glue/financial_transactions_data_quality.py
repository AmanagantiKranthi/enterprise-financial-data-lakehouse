"""AWS Glue job: Financial transactions Silver data-quality checks (13 rules), report written to S3.

Job parameters: --report_path, and --silver_path (Parquet) or --source_database/--source_table.
The job fails after writing the report if any rule fails. Rules: financial_lakehouse.quality.
"""

from financial_lakehouse.jobs import run_data_quality

if __name__ == "__main__":
    run_data_quality("financial_transactions")
