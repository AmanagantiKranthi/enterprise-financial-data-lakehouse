from pathlib import Path

from pyspark.sql import SparkSession

BASE_DIR = Path(__file__).resolve().parents[1]
SILVER_PATH = BASE_DIR / "data" / "silver" / "financial_transactions"

def main():
    spark = (
        SparkSession.builder
        .appName("SilverParquetVerification")
        .master("local[*]")
        .getOrCreate()
    )

    df = spark.read.parquet(str(SILVER_PATH))

    print("\n===== SILVER DATA VALIDATION =====")
    print("Total records:", df.count())

    print("\n===== SCHEMA =====")
    df.printSchema()

    print("\n===== SAMPLE RECORDS =====")
    df.show(5, truncate=False)

    spark.stop()

if __name__ == "__main__":
    main()
