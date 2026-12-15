import csv
import random
from datetime import date, timedelta
from pathlib import Path

# --------------------------------------------------
# 1. CONFIGURATION
# --------------------------------------------------

RANDOM_SEED = 20261128
TOTAL_INVESTORS = 10000
TOTAL_FOLIOS = 12000

PROJECT_ROOT = Path(__file__).resolve().parent.parent
OUTPUT_FILE = PROJECT_ROOT / "data" / "source" / "folio_master.csv"


# --------------------------------------------------
# 2. VERIFIED AMC AND SCHEME MAPPING
# --------------------------------------------------

AMC_SCHEMES = {
    "BHARAT_GROWTH_AMC": {
        "SCH001": "Equity Growth Fund",
        "SCH002": "Large Cap Fund",
        "SCH003": "Balanced Advantage Fund",
        "SCH004": "Debt Income Fund",
        "SCH005": "ELSS Tax Saver Fund",
    },
    "DECCAN_INVESTMENT_AMC": {
        "SCH001": "Equity Growth Fund",
        "SCH002": "Large Cap Fund",
        "SCH003": "Balanced Advantage Fund",
        "SCH004": "Debt Income Fund",
        "SCH005": "ELSS Tax Saver Fund",
    },
    "INDIA_PRIME_AMC": {
        "SCH001": "Equity Growth Fund",
        "SCH002": "Large Cap Fund",
        "SCH003": "Balanced Advantage Fund",
        "SCH004": "Debt Income Fund",
        "SCH005": "ELSS Tax Saver Fund",
    },
    "SOUTHERN_WEALTH_AMC": {
        "SCH001": "Equity Growth Fund",
        "SCH002": "Large Cap Fund",
        "SCH003": "Balanced Advantage Fund",
        "SCH004": "Debt Income Fund",
        "SCH005": "ELSS Tax Saver Fund",
    },
}


# --------------------------------------------------
# 3. FOLIO BUSINESS CONFIGURATION
# --------------------------------------------------

HOLDING_MODES = ["SINGLE", "JOINT"]
NOMINEE_STATUSES = ["YES", "NO"]
FOLIO_STATUSES = ["ACTIVE", "INACTIVE"]

START_DATE = date(2024, 1, 1)
END_DATE = date(2026, 11, 27)

SCHEME_COMBINATIONS = [
    (amc_id, scheme_id, scheme_name)
    for amc_id, schemes in AMC_SCHEMES.items()
    for scheme_id, scheme_name in schemes.items()
]


def generate_folio_records(rng: random.Random | None = None) -> list[dict]:
    """Generate deterministic synthetic folio records without writing files."""
    rng = rng or random.Random(RANDOM_SEED)

    date_range_days = (END_DATE - START_DATE).days
    investor_ids = [
        f"INV{i:05d}"
        for i in range(1, TOTAL_INVESTORS + 1)
    ]

    # Every investor receives one folio; 2,000 additional folios
    # are assigned to randomly selected investors.
    folio_investors = investor_ids.copy()
    folio_investors.extend(
        rng.choices(
            investor_ids,
            k=TOTAL_FOLIOS - TOTAL_INVESTORS
        )
    )
    rng.shuffle(folio_investors)

    records = []
    for index, investor_id in enumerate(folio_investors, start=1):
        amc_id, scheme_id, scheme_name = rng.choice(SCHEME_COMBINATIONS)
        folio_open_date = START_DATE + timedelta(
            days=rng.randint(0, date_range_days)
        )

        records.append({
            "folio_id": f"FOLIO{index:06d}",
            "investor_id": investor_id,
            "amc_id": amc_id,
            "scheme_id": scheme_id,
            "scheme_name": scheme_name,
            "folio_open_date": folio_open_date.isoformat(),
            "holding_mode": rng.choice(HOLDING_MODES),
            "nominee_status": rng.choice(NOMINEE_STATUSES),
            "status": rng.choices(FOLIO_STATUSES, weights=[90, 10], k=1)[0],
        })

    return records


def validate_folio_records(records: list[dict]) -> dict:
    """Validate folio generator output and return basic record metrics."""
    folio_ids = [row["folio_id"] for row in records]
    investor_ids = {row["investor_id"] for row in records}
    scheme_pairs = {
        (row["amc_id"], row["scheme_id"], row["scheme_name"])
        for row in records
    }

    if len(records) != TOTAL_FOLIOS:
        raise ValueError(f"Expected {TOTAL_FOLIOS} folios; found {len(records)}")
    if len(set(folio_ids)) != TOTAL_FOLIOS:
        raise ValueError("Folio IDs must be unique")
    if len(investor_ids) != TOTAL_INVESTORS:
        raise ValueError(f"Expected {TOTAL_INVESTORS} investors in folio master")
    if len(scheme_pairs) != len(SCHEME_COMBINATIONS):
        raise ValueError("Folio data must cover all configured AMC-scheme combinations")

    for row in records:
        if row["holding_mode"] not in HOLDING_MODES:
            raise ValueError(f"Invalid holding mode: {row['holding_mode']}")
        if row["nominee_status"] not in NOMINEE_STATUSES:
            raise ValueError(f"Invalid nominee status: {row['nominee_status']}")
        if row["status"] not in FOLIO_STATUSES:
            raise ValueError(f"Invalid folio status: {row['status']}")

        opened = date.fromisoformat(row["folio_open_date"])
        if not START_DATE <= opened <= END_DATE:
            raise ValueError(f"Folio opening date outside configured range: {opened}")

    return {
        "total_folios": len(records),
        "unique_folios": len(set(folio_ids)),
        "unique_investors": len(investor_ids),
        "amc_scheme_combinations": len(scheme_pairs),
    }


def write_folio_data(records: list[dict], output_file: Path = OUTPUT_FILE) -> None:
    """Write folio records to CSV."""
    output_file.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "folio_id",
        "investor_id",
        "amc_id",
        "scheme_id",
        "scheme_name",
        "folio_open_date",
        "holding_mode",
        "nominee_status",
        "status",
    ]

    with output_file.open(mode="w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)


def main() -> None:
    rng = random.Random(RANDOM_SEED)
    records = generate_folio_records(rng)
    metrics = validate_folio_records(records)
    write_folio_data(records)

    print("======================================")
    print("FOLIO DATA GENERATION COMPLETED")
    print("======================================")
    print("Total Folios:", metrics["total_folios"])
    print("Unique Folio IDs:", metrics["unique_folios"])
    print("Investors with Folios:", metrics["unique_investors"])
    print("AMC-Scheme Combinations:", metrics["amc_scheme_combinations"])
    print("Output File:", OUTPUT_FILE)
    print("All generation validations PASSED.")


if __name__ == "__main__":
    main()
