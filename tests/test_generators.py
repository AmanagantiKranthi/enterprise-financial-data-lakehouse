import csv
import random
import tempfile
import unittest
from collections import Counter
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

from scripts import generate_data as transaction_gen
from scripts import generate_folio_data as folio_gen
from scripts import generate_investor_data as investor_gen
from scripts import generate_nav_data as nav_gen


class InvestorGeneratorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.records = investor_gen.generate_investor_records(
            random.Random(investor_gen.RANDOM_SEED)
        )

    def test_investor_generator_counts_schema_and_unique_identifiers(self):
        metrics = investor_gen.validate_investor_records(self.records)

        self.assertEqual(metrics["total_investors"], 10000)
        self.assertEqual(metrics["unique_investor_ids"], 10000)
        self.assertEqual(metrics["unique_pan_numbers"], 10000)
        self.assertEqual(self.records[0]["investor_id"], "INV00001")
        self.assertEqual(self.records[-1]["investor_id"], "INV10000")
        self.assertEqual(
            set(self.records[0]),
            {
                "investor_id", "investor_name", "gender", "email",
                "mobile_number", "city", "state", "pan_number",
                "date_of_birth", "onboarding_date", "kyc_status",
                "investor_type", "risk_profile", "status",
            },
        )

    def test_investor_generator_is_reproducible(self):
        second = investor_gen.generate_investor_records(
            random.Random(investor_gen.RANDOM_SEED)
        )
        self.assertEqual(self.records, second)

    def test_investor_validation_rejects_duplicate_pan(self):
        records = [row.copy() for row in self.records]
        records[1]["pan_number"] = records[0]["pan_number"]

        with self.assertRaisesRegex(ValueError, "PAN-like values must be unique"):
            investor_gen.validate_investor_records(records)

    def test_investor_csv_writer_outputs_header_and_all_records(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output_file = Path(temp_dir) / "investor_onboarding.csv"
            investor_gen.write_investor_data(self.records, output_file)

            with output_file.open("r", newline="", encoding="utf-8") as file:
                reader = csv.DictReader(file)
                rows = list(reader)

            self.assertEqual(len(rows), 10000)
            self.assertEqual(rows[0]["investor_id"], "INV00001")
            self.assertEqual(rows[-1]["investor_id"], "INV10000")
            self.assertEqual(rows[0]["email"], "inv00001@example.test")


class TransactionGeneratorTests(unittest.TestCase):
    def test_transaction_distribution_has_expected_counts(self):
        combinations = transaction_gen.generate_combinations()
        actual = Counter(
            (row["transaction_type"], row["status"])
            for row in combinations
        )
        self.assertEqual(len(combinations), transaction_gen.TOTAL_RECORDS)
        self.assertEqual(actual, transaction_gen.TRANSACTION_DISTRIBUTION)

    def test_generated_amount_is_positive_with_two_decimal_places(self):
        rng_state = random.getstate()
        try:
            amount = Decimal(transaction_gen.generate_amount())
        finally:
            random.setstate(rng_state)

        self.assertGreater(amount, Decimal("0"))
        self.assertEqual(amount.as_tuple().exponent, -2)

    def test_generated_transaction_dates_stay_within_nav_coverage(self):
        investors = {
            "INV00001": {
                "investor_name": "Synthetic Investor",
                "city": "Hyderabad",
                "state": "Telangana",
            }
        }
        folios = [{
            "folio_id": "FOLIO000001",
            "investor_id": "INV00001",
            "amc_id": "BHARAT_GROWTH_AMC",
            "scheme_id": "SCH001",
            "scheme_name": "Equity Growth Fund",
            "folio_open_date": date(2024, 1, 1),
        }]

        row = transaction_gen.generate_transaction(
            1,
            {"transaction_type": "PURCHASE", "status": "SUCCESS"},
            folios,
            investors,
        )
        generated_date = date.fromisoformat(row["transaction_date"])

        self.assertGreaterEqual(generated_date, transaction_gen.DATA_START_DATE)
        self.assertLessEqual(generated_date, transaction_gen.DATA_AS_OF_DATE)
        self.assertEqual(nav_gen.START_DATE, transaction_gen.DATA_START_DATE)
        self.assertEqual(nav_gen.END_DATE, transaction_gen.DATA_AS_OF_DATE)

    def test_transaction_validation_rejects_invalid_folio_relationship(self):
        investors = {
            "INV00001": {
                "investor_name": "Synthetic Investor",
                "city": "Hyderabad",
                "state": "Telangana",
            }
        }
        folios = [{
            "folio_id": "FOLIO000001",
            "investor_id": "INV00001",
            "amc_id": "BHARAT_GROWTH_AMC",
            "scheme_id": "SCH001",
            "scheme_name": "Equity Growth Fund",
            "folio_open_date": transaction_gen.DATA_AS_OF_DATE - timedelta(days=30),
        }]
        row = transaction_gen.generate_transaction(
            1,
            {"transaction_type": "PURCHASE", "status": "SUCCESS"},
            folios,
            investors,
        )
        row["folio_id"] = "FOLIO999999"

        with self.assertRaisesRegex(ValueError, "Invalid Folio-Investor-AMC-Scheme"):
            transaction_gen.validate_transactions([row], investors, folios)


class FolioGeneratorTests(unittest.TestCase):
    def test_folio_generator_counts_and_relationship_dimensions(self):
        records = folio_gen.generate_folio_records(random.Random(folio_gen.RANDOM_SEED))
        metrics = folio_gen.validate_folio_records(records)

        self.assertEqual(metrics["total_folios"], 12000)
        self.assertEqual(metrics["unique_folios"], 12000)
        self.assertEqual(metrics["unique_investors"], 10000)
        self.assertEqual(metrics["amc_scheme_combinations"], 20)

    def test_folio_generator_is_reproducible(self):
        first = folio_gen.generate_folio_records(random.Random(folio_gen.RANDOM_SEED))
        second = folio_gen.generate_folio_records(random.Random(folio_gen.RANDOM_SEED))
        self.assertEqual(first, second)

    def test_folio_validation_rejects_duplicate_folio_id(self):
        records = folio_gen.generate_folio_records(random.Random(folio_gen.RANDOM_SEED))
        records[1]["folio_id"] = records[0]["folio_id"]
        with self.assertRaisesRegex(ValueError, "Folio IDs must be unique"):
            folio_gen.validate_folio_records(records)


class NavGeneratorTests(unittest.TestCase):
    def test_business_dates_are_weekdays_and_match_expected_count(self):
        dates = nav_gen.generate_business_dates()

        self.assertEqual(len(dates), 261)
        self.assertEqual(dates[0], nav_gen.START_DATE)
        self.assertEqual(dates[-1], nav_gen.END_DATE)
        self.assertTrue(all(day.weekday() < 5 for day in dates))

    def test_nav_generation_creates_positive_unique_rows(self):
        schemes = [{
            "amc_id": "BHARAT_GROWTH_AMC",
            "scheme_id": "SCH001",
            "scheme_name": "Equity Growth Fund",
        }]
        dates = [date(2026, 1, 5), date(2026, 1, 6)]
        records = nav_gen.generate_nav_history(schemes, dates)

        nav_gen.validate_nav_data(records, schemes)

        self.assertEqual(len(records), 2)
        self.assertEqual(len({row["nav_id"] for row in records}), 2)
        self.assertTrue(all(Decimal(row["nav_value"]) > 0 for row in records))
        self.assertTrue(all(row["currency"] == "INR" for row in records))

    def test_nav_validation_rejects_non_positive_value(self):
        schemes = [{
            "amc_id": "BHARAT_GROWTH_AMC",
            "scheme_id": "SCH001",
            "scheme_name": "Equity Growth Fund",
        }]
        records = [{
            "nav_id": "NAV00000001",
            "amc_id": "BHARAT_GROWTH_AMC",
            "scheme_id": "SCH001",
            "scheme_name": "Equity Growth Fund",
            "nav_date": "2026-01-05",
            "nav_value": "0.0000",
            "currency": "INR",
            "created_at": "2026-01-05T20:00:00",
        }]

        with self.assertRaisesRegex(ValueError, "Invalid NAV value"):
            nav_gen.validate_nav_data(records, schemes)


if __name__ == "__main__":
    unittest.main()
