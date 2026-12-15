
import csv
import io
import tempfile
import unittest
from contextlib import redirect_stdout
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from scripts import validate_kyc_compliance as kyc_validator


class KYCComplianceTests(unittest.TestCase):

    def write_csv(self, path, fieldnames, rows):
        """Write test records into a temporary CSV file."""
        with path.open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)

    def run_validation(self):
        """Run KYC validation using isolated temporary test datasets."""

        with tempfile.TemporaryDirectory() as temp_dir:
            base = Path(temp_dir)

            investor_file = base / "investors.csv"
            transaction_file = base / "transactions.csv"
            report_dir = base / "reports"

            investors = [
                {"investor_id": "INV001", "kyc_status": "PENDING"},
                {"investor_id": "INV002", "kyc_status": "REJECTED"},
                {"investor_id": "INV003", "kyc_status": "VERIFIED"},
                {"investor_id": "INV004", "kyc_status": "UNKNOWN"},
            ]

            transactions = [
                {
                    "transaction_id": "TXN001",
                    "investor_id": "INV001",
                    "folio_id": "FOLIO001",
                    "amc_id": "AMC001",
                    "scheme_id": "SCHEME001",
                    "transaction_type": "PURCHASE",
                    "transaction_date": "2026-01-10",
                    "status": "SUCCESS",
                    "amount_inr": "100.10",
                },
                {
                    "transaction_id": "TXN002",
                    "investor_id": "INV002",
                    "folio_id": "FOLIO002",
                    "amc_id": "AMC001",
                    "scheme_id": "SCHEME001",
                    "transaction_type": "PURCHASE",
                    "transaction_date": "2026-01-11",
                    "status": "SUCCESS",
                    "amount_inr": "200.00",
                },
                {
                    "transaction_id": "TXN003",
                    "investor_id": "INV003",
                    "folio_id": "FOLIO003",
                    "amc_id": "AMC001",
                    "scheme_id": "SCHEME002",
                    "transaction_type": "PURCHASE",
                    "transaction_date": "2026-01-12",
                    "status": "SUCCESS",
                    "amount_inr": "300.00",
                },
                {
                    "transaction_id": "TXN004",
                    "investor_id": "INV001",
                    "folio_id": "FOLIO001",
                    "amc_id": "AMC001",
                    "scheme_id": "SCHEME001",
                    "transaction_type": "REDEMPTION",
                    "transaction_date": "2026-01-13",
                    "status": "FAILED",
                    "amount_inr": "50.00",
                },
                {
                    "transaction_id": "TXN005",
                    "investor_id": "INV002",
                    "folio_id": "FOLIO002",
                    "amc_id": "AMC001",
                    "scheme_id": "SCHEME001",
                    "transaction_type": "PURCHASE",
                    "transaction_date": "2026-01-14",
                    "status": "PENDING",
                    "amount_inr": "75.00",
                },
                {
                    "transaction_id": "TXN006",
                    "investor_id": "INV999",
                    "folio_id": "FOLIO999",
                    "amc_id": "AMC001",
                    "scheme_id": "SCHEME001",
                    "transaction_type": "PURCHASE",
                    "transaction_date": "2026-01-15",
                    "status": "SUCCESS",
                    "amount_inr": "25.00",
                },
                {
                    "transaction_id": "TXN007",
                    "investor_id": "INV004",
                    "folio_id": "FOLIO004",
                    "amc_id": "AMC001",
                    "scheme_id": "SCHEME001",
                    "transaction_type": "PURCHASE",
                    "transaction_date": "2026-01-16",
                    "status": "SUCCESS",
                    "amount_inr": "10.00",
                },
            ]

            # Create temporary Investor Master CSV.
            self.write_csv(
                investor_file,
                ["investor_id", "kyc_status"],
                investors,
            )

            # Create temporary Transaction CSV.
            self.write_csv(
                transaction_file,
                [
                    "transaction_id",
                    "investor_id",
                    "folio_id",
                    "amc_id",
                    "scheme_id",
                    "transaction_type",
                    "transaction_date",
                    "status",
                    "amount_inr",
                ],
                transactions,
            )

            exception_file = (
                report_dir / "kyc_compliance_exceptions.csv"
            )
            summary_file = (
                report_dir / "kyc_compliance_summary.csv"
            )

            # Redirect production script paths to temporary test files.
            with (
                patch.object(
                    kyc_validator,
                    "INVESTOR_FILE",
                    investor_file,
                ),
                patch.object(
                    kyc_validator,
                    "TRANSACTION_FILE",
                    transaction_file,
                ),
                patch.object(
                    kyc_validator,
                    "REPORT_DIR",
                    report_dir,
                ),
                patch.object(
                    kyc_validator,
                    "EXCEPTION_FILE",
                    exception_file,
                ),
                patch.object(
                    kyc_validator,
                    "SUMMARY_FILE",
                    summary_file,
                ),
                redirect_stdout(io.StringIO()),
            ):
                kyc_validator.main()

            # Read generated exception report.
            with exception_file.open(
                "r",
                newline="",
                encoding="utf-8",
            ) as file:
                exceptions = list(csv.DictReader(file))

            # Read generated summary report.
            with summary_file.open(
                "r",
                newline="",
                encoding="utf-8",
            ) as file:
                summary = list(csv.DictReader(file))

            return exceptions, summary

    def test_flags_pending_and_rejected_success_transactions(self):
        exceptions, _ = self.run_validation()

        exception_types = [
            row["exception_type"]
            for row in exceptions
        ]

        self.assertIn(
            "PENDING_KYC_SUCCESS_TRANSACTION",
            exception_types,
        )

        self.assertIn(
            "REJECTED_KYC_SUCCESS_TRANSACTION",
            exception_types,
        )

    def test_verified_and_unsuccessful_transactions_are_not_flagged(self):
        exceptions, _ = self.run_validation()

        exception_ids = {
            row["transaction_id"]
            for row in exceptions
        }

        self.assertNotIn("TXN003", exception_ids)
        self.assertNotIn("TXN004", exception_ids)
        self.assertNotIn("TXN005", exception_ids)

    def test_flags_missing_investor_and_invalid_kyc_status(self):
        exceptions, _ = self.run_validation()

        exception_types = {
            row["transaction_id"]: row["exception_type"]
            for row in exceptions
        }

        self.assertEqual(
            exception_types["TXN006"],
            "INVESTOR_NOT_FOUND",
        )

        self.assertEqual(
            exception_types["TXN007"],
            "INVALID_KYC_STATUS",
        )

    def test_exception_summary_matches_detail_report(self):
        exceptions, summary = self.run_validation()

        self.assertEqual(len(exceptions), 4)

        detail_total = sum(
            (
                Decimal(row["amount_inr"])
                for row in exceptions
            ),
            Decimal("0.00"),
        )

        summary_count = sum(
            int(row["transaction_count"])
            for row in summary
        )

        summary_total = sum(
            (
                Decimal(row["total_amount_inr"])
                for row in summary
            ),
            Decimal("0.00"),
        )

        self.assertEqual(summary_count, len(exceptions))

        self.assertEqual(
            detail_total,
            Decimal("335.10"),
        )

        self.assertEqual(
            summary_total,
            detail_total,
        )


if __name__ == "__main__":
    unittest.main()
