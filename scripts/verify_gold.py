from pyspark.sql import SparkSession
from pyspark.sql.functions import sum

spark = SparkSession.builder \
    .appName("FinancialLakehouse-Gold-Verification") \
    .getOrCreate()

gold_path = "/workspace/data/gold/amc_transaction_summary"

df = spark.read.parquet(gold_path)

print("\n========== GOLD DATA VALIDATION ==========")

# 1. Total AMC records
total_amcs = df.count()
print("Total AMC records:", total_amcs)

# 2. Total transactions
total_transactions = df.agg(
    sum("total_transactions")
).first()[0]

print("Total transactions:", total_transactions)

# 3. Transaction type totals
purchase_total = df.agg(
    sum("purchase_transactions")
).first()[0]

redemption_total = df.agg(
    sum("redemption_transactions")
).first()[0]

switch_total = df.agg(
    sum("switch_transactions")
).first()[0]

print("Total PURCHASE:", purchase_total)
print("Total REDEMPTION:", redemption_total)
print("Total SWITCH:", switch_total)

# 4. Reconciliation check
transaction_type_total = (
    purchase_total + redemption_total + switch_total
)

print("Transaction type total:", transaction_type_total)

if total_amcs == 4 and total_transactions == 10000 and transaction_type_total == total_transactions:
    print("GOLD DATA VALIDATION: PASSED")
else:
    print("GOLD DATA VALIDATION: FAILED")

print("\n========== GOLD DATA ==========")
df.orderBy("amc_id").show(truncate=False)

spark.stop()
