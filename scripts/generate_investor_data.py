"""Generate deterministic synthetic investor-onboarding records.

All identities and contact values are fictional. Email addresses use the
reserved .test domain and identifiers are generated only for this project.
"""

import csv
import random
import string
from datetime import date, timedelta
from pathlib import Path

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

RANDOM_SEED = 20261128
TOTAL_INVESTORS = 10_000

PROJECT_ROOT = Path(__file__).resolve().parent.parent
OUTPUT_FILE = PROJECT_ROOT / "data" / "source" / "investor_onboarding.csv"

DATE_OF_BIRTH_START = date(1960, 1, 1)
DATE_OF_BIRTH_END = date(2005, 1, 1)
ONBOARDING_START = date(2024, 1, 1)
ONBOARDING_END = date(2026, 11, 27)

GENDERS = ["MALE", "FEMALE", "OTHER"]
KYC_STATUSES = ["VERIFIED", "PENDING", "REJECTED"]
INVESTOR_TYPES = ["INDIVIDUAL", "CORPORATE"]
RISK_PROFILES = ["LOW", "MEDIUM", "HIGH"]
INVESTOR_STATUSES = ["ACTIVE", "INACTIVE"]

FIRST_NAMES = [
    "Aarav", "Aadhya", "Aditya", "Ananya", "Arjun",
    "Diya", "Ishaan", "Kavya", "Meera", "Neha",
    "Pranav", "Riya", "Rohan", "Saanvi", "Vikram",
]
LAST_NAMES = [
    "Sharma", "Reddy", "Rao", "Patel", "Iyer",
    "Nair", "Kumar", "Mehta", "Das", "Verma",
]
CORPORATE_PREFIXES = [
    "Deccan", "Southern", "Bharat", "National", "Pioneer",
]

CITY_STATE_PAIRS = [
    ("Hyderabad", "Telangana"),
    ("Bengaluru", "Karnataka"),
    ("Chennai", "Tamil Nadu"),
    ("Mumbai", "Maharashtra"),
    ("Pune", "Maharashtra"),
    ("New Delhi", "Delhi"),
    ("Kochi", "Kerala"),
    ("Ahmedabad", "Gujarat"),
    ("Jaipur", "Rajasthan"),
    ("Visakhapatnam", "Andhra Pradesh"),
]


def _random_date(
    rng: random.Random,
    start: date,
    end: date,
) -> date:
    """Return a uniformly selected date between start and end, inclusive."""
    if start > end:
        raise ValueError("Date range start must not be after end")

    days = (end - start).days
    return start + timedelta(days=rng.randint(0, days))


def _alpha_code(number: int, width: int = 5) -> str:
    """Encode an integer as a fixed-width uppercase alphabetic identifier."""
    if number < 0:
        raise ValueError("Identifier number must be non-negative")

    chars = []
    value = number
    for _ in range(width):
        value, remainder = divmod(value, len(string.ascii_uppercase))
        chars.append(string.ascii_uppercase[remainder])

    if value:
        raise ValueError(f"Number does not fit in {width} alphabetic characters")

    return "".join(reversed(chars))


def generate_investor_records(
    rng: random.Random | None = None,
) -> list[dict[str, str]]:
    """Generate the configured number of deterministic synthetic investors."""
    rng = rng or random.Random(RANDOM_SEED)
    records: list[dict[str, str]] = []

    for index in range(1, TOTAL_INVESTORS + 1):
        investor_id = f"INV{index:05d}"
        first_name = rng.choice(FIRST_NAMES)
        last_name = rng.choice(LAST_NAMES)
        investor_type = rng.choices(
            INVESTOR_TYPES,
            weights=[95, 5],
            k=1,
        )[0]

        if investor_type == "CORPORATE":
            investor_name = (
                f"{rng.choice(CORPORATE_PREFIXES)} "
                f"{last_name} Enterprises Private Limited"
            )
        else:
            investor_name = f"{first_name} {last_name}"

        city, state = rng.choice(CITY_STATE_PAIRS)
        date_of_birth = _random_date(
            rng,
            DATE_OF_BIRTH_START,
            DATE_OF_BIRTH_END,
        )
        onboarding_date = _random_date(
            rng,
            ONBOARDING_START,
            ONBOARDING_END,
        )

        # Synthetically generated values; .test is a reserved testing domain.
        email = f"{investor_id.lower()}@example.test"
        mobile_number = str(9_000_000_000 + index)
        pan_number = f"{_alpha_code(index)}{index % 10_000:04d}Z"

        records.append({
            "investor_id": investor_id,
            "investor_name": investor_name,
            "gender": rng.choice(GENDERS),
            "email": email,
            "mobile_number": mobile_number,
            "city": city,
            "state": state,
            "pan_number": pan_number,
            "date_of_birth": date_of_birth.isoformat(),
            "onboarding_date": onboarding_date.isoformat(),
            "kyc_status": rng.choice(KYC_STATUSES),
            "investor_type": investor_type,
            "risk_profile": rng.choice(RISK_PROFILES),
            "status": rng.choice(INVESTOR_STATUSES),
        })

    return records


def validate_investor_records(records: list[dict[str, str]]) -> dict[str, int]:
    """Validate record counts, uniqueness, schema values, and date ranges."""
    required_fields = {
        "investor_id",
        "investor_name",
        "gender",
        "email",
        "mobile_number",
        "city",
        "state",
        "pan_number",
        "date_of_birth",
        "onboarding_date",
        "kyc_status",
        "investor_type",
        "risk_profile",
        "status",
    }

    if len(records) != TOTAL_INVESTORS:
        raise ValueError(
            f"Expected {TOTAL_INVESTORS} investors; found {len(records)}"
        )

    investor_ids = []
    pan_numbers = []

    for row in records:
        missing_fields = required_fields.difference(row)
        if missing_fields:
            raise ValueError(f"Missing investor fields: {sorted(missing_fields)}")

        for field in required_fields:
            if row[field] is None or not str(row[field]).strip():
                raise ValueError(f"Empty required investor field: {field}")

        investor_ids.append(row["investor_id"])
        pan_numbers.append(row["pan_number"])

        if row["gender"] not in GENDERS:
            raise ValueError(f"Invalid gender: {row['gender']}")
        if row["kyc_status"] not in KYC_STATUSES:
            raise ValueError(f"Invalid KYC status: {row['kyc_status']}")
        if row["investor_type"] not in INVESTOR_TYPES:
            raise ValueError(f"Invalid investor type: {row['investor_type']}")
        if row["risk_profile"] not in RISK_PROFILES:
            raise ValueError(f"Invalid risk profile: {row['risk_profile']}")
        if row["status"] not in INVESTOR_STATUSES:
            raise ValueError(f"Invalid investor status: {row['status']}")

        if not row["mobile_number"].isdigit() or len(row["mobile_number"]) != 10:
            raise ValueError(f"Invalid mobile number format: {row['mobile_number']}")

        if len(row["pan_number"]) != 10 or not row["pan_number"].isalnum():
            raise ValueError(f"Invalid synthetic PAN-like format: {row['pan_number']}")

        dob = date.fromisoformat(row["date_of_birth"])
        onboarding = date.fromisoformat(row["onboarding_date"])

        if not DATE_OF_BIRTH_START <= dob <= DATE_OF_BIRTH_END:
            raise ValueError(f"Date of birth outside configured range: {dob}")
        if not ONBOARDING_START <= onboarding <= ONBOARDING_END:
            raise ValueError(f"Onboarding date outside configured range: {onboarding}")
        if dob >= onboarding:
            raise ValueError("Date of birth must be before onboarding date")

    if len(set(investor_ids)) != TOTAL_INVESTORS:
        raise ValueError("Investor IDs must be unique")

    if len(set(pan_numbers)) != TOTAL_INVESTORS:
        raise ValueError("Synthetic PAN-like values must be unique")

    expected_ids = {f"INV{index:05d}" for index in range(1, TOTAL_INVESTORS + 1)}
    if set(investor_ids) != expected_ids:
        raise ValueError("Investor IDs must cover INV00001 through INV10000")

    return {
        "total_investors": len(records),
        "unique_investor_ids": len(set(investor_ids)),
        "unique_pan_numbers": len(set(pan_numbers)),
    }


def write_investor_data(
    records: list[dict[str, str]],
    output_file: Path = OUTPUT_FILE,
) -> None:
    """Write investor onboarding records to CSV."""
    output_file.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "investor_id",
        "investor_name",
        "gender",
        "email",
        "mobile_number",
        "city",
        "state",
        "pan_number",
        "date_of_birth",
        "onboarding_date",
        "kyc_status",
        "investor_type",
        "risk_profile",
        "status",
    ]

    with output_file.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)


def main() -> None:
    rng = random.Random(RANDOM_SEED)
    records = generate_investor_records(rng)
    metrics = validate_investor_records(records)
    write_investor_data(records)

    print("======================================")
    print("INVESTOR ONBOARDING DATA GENERATED")
    print("======================================")
    print("Total Investors:", metrics["total_investors"])
    print("Unique Investor IDs:", metrics["unique_investor_ids"])
    print("Unique Synthetic PAN-like Values:", metrics["unique_pan_numbers"])
    print("Output File:", OUTPUT_FILE)
    print("All investor generation validations PASSED.")


if __name__ == "__main__":
    main()
