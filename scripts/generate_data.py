
import csv
import random
from datetime import date, datetime, timedelta
from pathlib import Path

try:
    from .project_config import DATA_AS_OF_DATE, DATA_START_DATE
except ImportError:  # Support direct execution: python scripts/generate_data.py
    from project_config import DATA_AS_OF_DATE, DATA_START_DATE
from decimal import Decimal

# --------------------------------------------------
# 1. Project Configuration
# --------------------------------------------------

BASE_DIR = Path(__file__).resolve().parents[1]
SOURCE_DIR = BASE_DIR / "data" / "source"

INVESTOR_FILE = SOURCE_DIR / "investor_onboarding.csv"
FOLIO_FILE = SOURCE_DIR / "folio_master.csv"
OUTPUT_FILE = SOURCE_DIR / "financial_transactions.csv"

TOTAL_RECORDS = 10000
RANDOM_SEED = 20261128

random.seed(RANDOM_SEED)

PAYMENT_MODES = ["UPI", "NEFT", "RTGS", "NACH"]

# Preserve the exact counts verified in Athena.
TRANSACTION_DISTRIBUTION = {
    ("PURCHASE", "FAILED"): 280,
    ("PURCHASE", "PENDING"): 160,
    ("PURCHASE", "SUCCESS"): 6537,
    ("REDEMPTION", "FAILED"): 96,
    ("REDEMPTION", "PENDING"): 47,
    ("REDEMPTION", "SUCCESS"): 2373,
    ("SWITCH", "FAILED"): 20,
    ("SWITCH", "PENDING"): 13,
    ("SWITCH", "SUCCESS"): 474
}

# --------------------------------------------------
# 2. Amount Generator
# --------------------------------------------------

def generate_amount():

    amount_ranges = [
        (500, 5000),
        (5000, 25000),
        (25000, 100000),
        (100000, 500000)
    ]

    range_weights = [35, 40, 20, 5]

    selected_range = random.choices(
        amount_ranges,
        weights=range_weights,
        k=1
    )[0]

    amount = random.uniform(
        selected_range[0],
        selected_range[1]
    )

    return str(
        Decimal(str(amount)).quantize(
            Decimal("0.01")
        )
    )


# --------------------------------------------------
# 3. Load Investor Master
# --------------------------------------------------

def load_investors():

    investors = {}

    with INVESTOR_FILE.open(
        "r",
        newline="",
        encoding="utf-8-sig"
    ) as file:

        reader = csv.DictReader(file)

        for row in reader:

            investor_id = row["investor_id"].strip()

            if not investor_id:
                raise ValueError("Empty investor_id found")

            if investor_id in investors:
                raise ValueError(
                    f"Duplicate Investor ID: {investor_id}"
                )

            investors[investor_id] = {
                "investor_name": row["investor_name"].strip(),
                "city": row["city"].strip(),
                "state": row["state"].strip()
            }

    if not investors:
        raise ValueError("Investor Master is empty")

    return investors


# --------------------------------------------------
# 4. Load Folio Master
# --------------------------------------------------

def load_folios(investors):

    folios = []

    with FOLIO_FILE.open(
        "r",
        newline="",
        encoding="utf-8-sig"
    ) as file:

        reader = csv.DictReader(file)

        for row in reader:

            investor_id = row["investor_id"].strip()

            if investor_id not in investors:
                raise ValueError(
                    f"Folio references unknown investor: {investor_id}"
                )

            if row["status"].strip() != "ACTIVE":
                continue

            folio_open_date = datetime.strptime(
                row["folio_open_date"].strip(),
                "%Y-%m-%d"
            ).date()

            folios.append({
                "folio_id": row["folio_id"].strip(),
                "investor_id": investor_id,
                "amc_id": row["amc_id"].strip(),
                "scheme_id": row["scheme_id"].strip(),
                "scheme_name": row["scheme_name"].strip(),
                "folio_open_date": folio_open_date
            })

    if not folios:
        raise ValueError("No active folios found")

    return folios


# --------------------------------------------------
# 5. Generate Transaction Combinations
# --------------------------------------------------

def generate_combinations():

    combinations = []

    for (transaction_type, status), count in (
        TRANSACTION_DISTRIBUTION.items()
    ):

        for _ in range(count):
            combinations.append({
                "transaction_type": transaction_type,
                "status": status
            })

    if len(combinations) != TOTAL_RECORDS:
        raise ValueError(
            "Transaction distribution does not equal 10000"
        )

    random.shuffle(combinations)

    return combinations


# --------------------------------------------------
# 6. Generate Valid Transaction
# --------------------------------------------------

def generate_transaction(
    transaction_number,
    combination,
    folios,
    investors
):

    # Select one actual active Folio.
    folio = random.choice(folios)

    investor = investors[folio["investor_id"]]

    # Keep transaction dates within both the folio lifetime and the
    # NAV history coverage window configured in project_config.py.
    earliest_date = max(
        folio["folio_open_date"],
        DATA_START_DATE
    )
    latest_date = DATA_AS_OF_DATE

    if earliest_date > latest_date:
        raise ValueError(
            f"Folio {folio['folio_id']} opens after the configured "
            f"data snapshot date {latest_date}"
        )

    available_days = (latest_date - earliest_date).days

    transaction_date = (
        earliest_date
        + timedelta(days=random.randint(0, available_days))
    )

    return {
        "transaction_id": f"TXN{transaction_number:08d}",
        "investor_id": folio["investor_id"],
        "investor_name": investor["investor_name"],
        "city": investor["city"],
        "state": investor["state"],
        "folio_id": folio["folio_id"],
        "amc_id": folio["amc_id"],
        "scheme_id": folio["scheme_id"],
        "scheme_name": folio["scheme_name"],
        "transaction_type": combination["transaction_type"],
        "amount_inr": generate_amount(),
        "currency": "INR",
        "payment_mode": random.choice(PAYMENT_MODES),
        "transaction_date": transaction_date.isoformat(),
        "status": combination["status"],
        "created_at": datetime.now().isoformat(
            timespec="seconds"
        )
    }


# --------------------------------------------------
# 7. Validate Generated Transactions
# --------------------------------------------------

def validate_transactions(
    transactions,
    investors,
    folios
):

    folio_lookup = {
        (
            folio["folio_id"],
            folio["investor_id"],
            folio["amc_id"],
            folio["scheme_id"],
            folio["scheme_name"]
        )
        for folio in folios
    }

    transaction_ids = set()
    actual_distribution = {}
    total_amount = Decimal("0.00")

    for row in transactions:

        transaction_id = row["transaction_id"]

        if transaction_id in transaction_ids:
            raise ValueError("Duplicate transaction_id")

        transaction_ids.add(transaction_id)

        if row["investor_id"] not in investors:
            raise ValueError("Invalid investor reference")

        transaction_date = date.fromisoformat(row["transaction_date"])
        if not DATA_START_DATE <= transaction_date <= DATA_AS_OF_DATE:
            raise ValueError(
                f"Transaction date outside NAV coverage window: {transaction_date}"
            )

        key = (
            row["folio_id"],
            row["investor_id"],
            row["amc_id"],
            row["scheme_id"],
            row["scheme_name"]
        )

        if key not in folio_lookup:
            raise ValueError(
                "Invalid Folio-Investor-AMC-Scheme relationship"
            )

        distribution_key = (
            row["transaction_type"],
            row["status"]
        )

        actual_distribution[distribution_key] = (
            actual_distribution.get(distribution_key, 0) + 1
        )

        total_amount += Decimal(row["amount_inr"])

    if len(transactions) != TOTAL_RECORDS:
        raise ValueError("Incorrect transaction count")

    if actual_distribution != TRANSACTION_DISTRIBUTION:
        raise ValueError("Transaction distribution mismatch")

    print("TRANSACTION VALIDATION PASSED")
    print("Total Transactions:", len(transactions))
    print("Unique Transaction IDs:", len(transaction_ids))
    print("Valid Investor References:", len(transactions))
    print("Valid Folio Relationships:", len(transactions))
    print("Total Transaction Amount INR:", total_amount)


# --------------------------------------------------
# 8. Main Function
# --------------------------------------------------

def main():

    print("Loading Investor Master...")
    investors = load_investors()

    print("Loading Folio Master...")
    folios = load_folios(investors)

    print("Generating transaction combinations...")
    combinations = generate_combinations()

    transactions = []

    for number, combination in enumerate(
        combinations,
        start=1
    ):

        transactions.append(
            generate_transaction(
                number,
                combination,
                folios,
                investors
            )
        )

    validate_transactions(
        transactions,
        investors,
        folios
    )

    fieldnames = [
        "transaction_id",
        "investor_id",
        "investor_name",
        "city",
        "state",
        "folio_id",
        "amc_id",
        "scheme_id",
        "scheme_name",
        "transaction_type",
        "amount_inr",
        "currency",
        "payment_mode",
        "transaction_date",
        "status",
        "created_at"
    ]

    with OUTPUT_FILE.open(
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()
        writer.writerows(transactions)

    print("\nTRANSACTION DATA GENERATION COMPLETED")
    print("Investor Master Records:", len(investors))
    print("Active Folios Available:", len(folios))
    print("Generated Transactions:", len(transactions))
    print("Output File:", OUTPUT_FILE)


if __name__ == "__main__":
    main()
