from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

BASE_DIR = Path(__file__).resolve().parents[1]
SILVER_PATH = BASE_DIR / "data" / "silver" / "financial_transactions"

def main():
    spark = (
        SparkSession.builder
        .appName("SilverDataQualityValidation")
        .master("local[*]")
        .getOrCreate()
    )

    df = spark.read.parquet(str(SILVER_PATH))

    total_records = df.count()

    print("\n===== SILVER DATA QUALITY REPORT =====")
    print("Total records:", total_records)

    print("\n1. NULL CHECKS")
    required_columns = ["transaction_id", "investor_id", "amount_inr", "transaction_date"]

    for column_name in required_columns:
        null_count = df.filter(
            col(column_name).isNull()
        ).count()
        print(f"{column_name} null count: {null_count}")

    print("\n2. DUPLICATE TRANSACTION IDs")
    duplicate_count = (
        df.groupBy("transaction_id")
        .count()
        .filter(col("count") > 1)
        .count()
    )
    print("Duplicate transaction IDs:", duplicate_count)

    print("\n3. INVALID TRANSACTION TYPES")
    invalid_types = df.filter(
        ~col("transaction_type").isin("PURCHASE", "REDEMPTION", "SWITCH")
    ).count()
    print("Invalid transaction types:", invalid_types)

    print("\n4. INVALID STATUSES")
    invalid_statuses = df.filter(
        ~col("status").isin("SUCCESS", "FAILED", "PENDING")
    ).count()
    print("Invalid statuses:", invalid_statuses)

    print("\n5. INVALID AMOUNTS")
    invalid_amounts = df.filter(
        col("amount_inr") <= 0
    ).count()
    print("Non-positive amounts:", invalid_amounts)

    print("\n===== VALIDATION COMPLETED =====")

    spark.stop()

if __name__ == "__main__":
    main()
