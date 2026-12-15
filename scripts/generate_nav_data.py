
import csv
import random
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

try:
    from .project_config import DATA_AS_OF_DATE, DATA_START_DATE
except ImportError:  # Support direct execution: python scripts/generate_nav_data.py
    from project_config import DATA_AS_OF_DATE, DATA_START_DATE


# --------------------------------------------------
# 1. Configuration
# --------------------------------------------------

RANDOM_SEED = 20261128
random.seed(RANDOM_SEED)

PROJECT_ROOT = Path(__file__).resolve().parent.parent

FOLIO_FILE = PROJECT_ROOT / "data" / "source" / "folio_master.csv"
OUTPUT_FILE = PROJECT_ROOT / "data" / "source" / "nav_history.csv"

START_DATE = DATA_START_DATE
END_DATE = DATA_AS_OF_DATE

CURRENCY = "INR"


# --------------------------------------------------
# 2. Load Existing AMC-Scheme Master
# --------------------------------------------------

def load_scheme_master():

    print("Loading Folio Master...")

    schemes = {}

    with open(
        FOLIO_FILE,
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.DictReader(file)

        for row in reader:

            key = (
                row["amc_id"],
                row["scheme_id"]
            )

            scheme = {
                "amc_id": row["amc_id"],
                "scheme_id": row["scheme_id"],
                "scheme_name": row["scheme_name"]
            }

            if key in schemes:
                if schemes[key] != scheme:
                    raise ValueError(
                        f"Inconsistent scheme master: {key}"
                    )
            else:
                schemes[key] = scheme

    if not schemes:
        raise ValueError("No schemes found in Folio Master")

    print("Unique AMC-Scheme combinations:", len(schemes))

    return list(schemes.values())


# --------------------------------------------------
# 3. Generate Weekday Dates
# --------------------------------------------------

def generate_business_dates():

    dates = []

    current_date = START_DATE

    while current_date <= END_DATE:

        # Monday=0 ... Sunday=6
        if current_date.weekday() < 5:
            dates.append(current_date)

        current_date += timedelta(days=1)

    return dates


# --------------------------------------------------
# 4. Generate NAV Values
# --------------------------------------------------

def generate_nav_history(schemes, business_dates):

    print("Generating NAV history...")

    records = []

    nav_counter = 1

    for scheme in schemes:

        # Different starting NAV for each scheme
        current_nav = Decimal(
            str(round(random.uniform(10, 250), 4))
        )

        for nav_date in business_dates:

            # Simulated daily market movement
            daily_return = Decimal(
                str(random.uniform(-0.015, 0.015))
            )

            current_nav = current_nav * (
                Decimal("1") + daily_return
            )

            current_nav = current_nav.quantize(
                Decimal("0.0001"),
                rounding=ROUND_HALF_UP
            )

            if current_nav <= 0:
                raise ValueError("Generated NAV must be positive")

            records.append({
                "nav_id": f"NAV{nav_counter:08d}",
                "amc_id": scheme["amc_id"],
                "scheme_id": scheme["scheme_id"],
                "scheme_name": scheme["scheme_name"],
                "nav_date": nav_date.isoformat(),
                "nav_value": str(current_nav),
                "currency": CURRENCY,
                "created_at": datetime.combine(
                    nav_date,
                    datetime.min.time()
                ).replace(hour=20).isoformat()
            })

            nav_counter += 1

    return records


# --------------------------------------------------
# 5. Validate Generated NAV Data
# --------------------------------------------------

def validate_nav_data(records, schemes):

    print("Validating NAV data...")

    valid_scheme_keys = {
        (s["amc_id"], s["scheme_id"])
        for s in schemes
    }

    nav_ids = set()

    for row in records:

        if row["nav_id"] in nav_ids:
            raise ValueError("Duplicate NAV ID found")

        nav_ids.add(row["nav_id"])

        if (
            row["amc_id"],
            row["scheme_id"]
        ) not in valid_scheme_keys:
            raise ValueError("Invalid AMC-Scheme reference")

        if Decimal(row["nav_value"]) <= 0:
            raise ValueError("Invalid NAV value")

        if row["currency"] != "INR":
            raise ValueError("Invalid currency")

    if len(nav_ids) != len(records):
        raise ValueError("NAV ID uniqueness validation failed")

    print("NAV DATA VALIDATION PASSED")
    print("Total NAV Records:", len(records))
    print("Unique NAV IDs:", len(nav_ids))
    print("Valid AMC-Scheme References:", len(records))


# --------------------------------------------------
# 6. Write NAV CSV
# --------------------------------------------------

def write_nav_data(records):

    OUTPUT_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    fieldnames = [
        "nav_id",
        "amc_id",
        "scheme_id",
        "scheme_name",
        "nav_date",
        "nav_value",
        "currency",
        "created_at"
    ]

    with open(
        OUTPUT_FILE,
        mode="w",
        encoding="utf-8",
        newline=""
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()
        writer.writerows(records)

    print("NAV CSV generated:", OUTPUT_FILE)


# --------------------------------------------------
# 7. Main Execution
# --------------------------------------------------

def main():

    print("=" * 55)
    print("NAV DATA GENERATION STARTED")
    print("=" * 55)

    schemes = load_scheme_master()

    business_dates = generate_business_dates()

    print("Historical Start Date:", START_DATE)
    print("Historical End Date:", END_DATE)
    print("Weekday Dates:", len(business_dates))

    records = generate_nav_history(
        schemes,
        business_dates
    )

    validate_nav_data(
        records,
        schemes
    )

    write_nav_data(records)

    print("=" * 55)
    print("NAV DATA GENERATION COMPLETED")
    print("=" * 55)


if __name__ == "__main__":
    main()
