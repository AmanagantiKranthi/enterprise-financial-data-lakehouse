"""Bronze-to-Silver cleaning rules, with small in-memory inputs (all columns as text, as read from CSV)."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import pytest
from pyspark.sql.functions import lit

from financial_lakehouse import silver
from financial_lakehouse.reference import FOLIO_COLUMNS

pytestmark = pytest.mark.spark

TXN_COLUMNS = ["transaction_id", "investor_id", "amc_id", "scheme_id", "amount_inr", "transaction_date", "status"]
NAV_COLUMNS = ["nav_id", "amc_id", "scheme_id", "scheme_name", "nav_date", "nav_value", "currency", "created_at"]
INVESTOR_COLUMNS = [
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


def txn(transaction_id="TXN1", investor_id="INV00001", amount="100.005", date="2026-01-15"):
    return (transaction_id, investor_id, "BHARAT_GROWTH_AMC", "SCH001", amount, date, "SUCCESS")


def ids(df, column):
    return sorted(row[column] for row in df.select(column).collect())


# --- transactions --------------------------------------------------------------------------------


def test_transactions_are_trimmed_deduplicated_and_typed(spark):
    df = spark.createDataFrame([txn(), txn(" TXN1 "), txn("TXN2", " INV00002 ")], TXN_COLUMNS)
    out = silver.clean_transactions(df)
    assert ids(out, "transaction_id") == ["TXN1", "TXN2"]
    row = out.filter("transaction_id = 'TXN2'").first()
    assert row.investor_id == "INV00002"
    assert row.amount_inr == Decimal("100.01")  # DECIMAL(18,2) rounds half up
    assert row.transaction_date == dt.date(2026, 1, 15)
    assert dict(out.dtypes)["amount_inr"] == "decimal(18,2)"


@pytest.mark.parametrize(
    "bad",
    [txn("", "INV1"), txn("TXN9", ""), txn("TXN9", None), txn("TXN9", amount="abc"), txn("TXN9", date="2026-13-45")],
)
def test_incomplete_transactions_are_dropped(spark, bad):
    out = silver.clean_transactions(spark.createDataFrame([txn(), bad], TXN_COLUMNS))
    assert ids(out, "transaction_id") == ["TXN1"]


def test_negative_amounts_pass_cleaning_and_are_left_to_data_quality(spark):
    out = silver.clean_transactions(spark.createDataFrame([txn(amount="-5")], TXN_COLUMNS))
    assert out.count() == 1


def test_missing_source_column_is_reported(spark):
    df = spark.createDataFrame([("TXN1", "INV1")], ["transaction_id", "investor_id"])
    with pytest.raises(silver.DataValidationError, match="missing source columns"):
        silver.clean_transactions(df)


# --- NAV ------------------------------------------------------------------------------------------


def nav(nav_id="NAV1", date="2026-01-05", value="101.23456", currency="INR", amc="AMC_A", name="Equity Growth Fund"):
    return (nav_id, amc, "SCH001", name, date, value, currency, "2026-01-05T20:00:00")


def test_nav_keeps_one_value_per_amc_scheme_date(spark):
    df = spark.createDataFrame([nav("NAV1"), nav("NAV2"), nav("NAV3", date="2026-01-06")], NAV_COLUMNS)
    out = silver.clean_nav_history(df)
    assert out.count() == 2
    assert out.select("amc_id", "scheme_id", "nav_date").distinct().count() == 2
    assert dict(out.dtypes)["nav_value"] == "decimal(18,4)"
    assert out.filter("nav_date = '2026-01-06'").first().nav_value == Decimal("101.2346")


@pytest.mark.parametrize(
    "bad",
    [
        nav("NAVX", value="0"),
        nav("NAVX", value="-1"),
        nav("NAVX", currency="USD"),
        nav("NAVX", date="2099-01-01"),
        nav("NAVX", name="  "),
        nav("NAVX", date="05/01/2026"),
    ],
)
def test_invalid_nav_rows_are_dropped(spark, bad):
    good = nav("NAV1", date="2026-01-02", amc="AMC_B")
    out = silver.clean_nav_history(spark.createDataFrame([good, bad], NAV_COLUMNS))
    assert ids(out, "nav_id") == ["NAV1"]


def test_nav_text_is_trimmed_before_validation(spark):
    out = silver.clean_nav_history(spark.createDataFrame([nav(" NAV1 ", currency=" INR ", amc=" AMC_A ")], NAV_COLUMNS))
    row = out.first()
    assert (row.nav_id, row.amc_id, row.currency) == ("NAV1", "AMC_A", "INR")


# --- investors ------------------------------------------------------------------------------------


def investor(investor_id="INV00001", **changes):
    values = dict(
        investor_id=investor_id,
        investor_name="Kavya Reddy",
        gender="FEMALE",
        email="inv@example.test",
        mobile_number="9000000001",
        city="Bengaluru",
        state="Karnataka",
        pan_number="AAAAB0001Z",
        date_of_birth="1961-04-14",
        onboarding_date="2026-03-17",
        kyc_status="VERIFIED",
        investor_type="INDIVIDUAL",
        risk_profile="LOW",
        status="ACTIVE",
    )
    values.update(changes)
    return tuple(values[name] for name in INVESTOR_COLUMNS)


def test_investors_are_trimmed_and_dates_cast_safely(spark):
    rows = [investor(investor_name="  Kavya  "), investor("INV00002", date_of_birth="1990-02-30")]
    out = silver.clean_investors(spark.createDataFrame(rows, INVESTOR_COLUMNS))
    assert ids(out, "investor_id") == ["INV00001"]  # an impossible date becomes NULL and the row is dropped
    row = out.first()
    assert row.investor_name == "Kavya"
    assert row.date_of_birth == dt.date(1961, 4, 14)


@pytest.mark.parametrize("column", ["email", "pan_number", "kyc_status", "onboarding_date"])
def test_investors_missing_required_values_are_dropped(spark, column):
    rows = [investor(), investor("INV00002", **{column: " " if column != "onboarding_date" else None})]
    out = silver.clean_investors(spark.createDataFrame(rows, INVESTOR_COLUMNS))
    assert ids(out, "investor_id") == ["INV00001"]


def test_duplicate_investors_collapse_to_one(spark):
    out = silver.clean_investors(spark.createDataFrame([investor(), investor()], INVESTOR_COLUMNS))
    assert out.count() == 1


# --- folios ---------------------------------------------------------------------------------------


def folio(folio_id="FOLIO000001", **changes):
    values = dict(
        folio_id=folio_id,
        investor_id="INV00001",
        amc_id="BHARAT_GROWTH_AMC",
        scheme_id="SCH001",
        scheme_name="Equity Growth Fund",
        folio_open_date="2024-02-23",
        holding_mode="SINGLE",
        nominee_status="YES",
        status="ACTIVE",
    )
    values.update(changes)
    return tuple(values[name] for name in FOLIO_COLUMNS)


def test_folios_drop_header_rows_duplicates_and_invalid_enumerations(spark):
    rows = [
        tuple(FOLIO_COLUMNS),  # a header row read as data
        folio(),
        folio(" FOLIO000001 "),
        folio("FOLIO000002", holding_mode="BOTH"),
        folio("FOLIO000003", nominee_status="MAYBE"),
        folio("FOLIO000004", status="CLOSED"),
        folio("FOLIO000005", folio_open_date="2024-02-31"),
        folio("FOLIO000006", investor_id=None),
    ]
    df = spark.createDataFrame(rows, list(FOLIO_COLUMNS)).withColumn("extra_column", lit(0))
    out = silver.clean_folios(df)
    assert ids(out, "folio_id") == ["FOLIO000001"]
    assert out.columns == list(FOLIO_COLUMNS)  # only the expected columns are kept


# --- post-conditions ------------------------------------------------------------------------------


def test_validate_silver_accepts_clean_data(spark):
    df = spark.createDataFrame([("A",), ("B",)], ["id"])
    assert silver.validate_silver("demo", df, ["id"], bronze_count=2, expected_count=2) == 2


@pytest.mark.parametrize(
    ("rows", "bronze", "expected", "message"),
    [
        ([], 1, None, "no valid records"),
        ([("A",), (None,)], 2, None, "NULL key"),
        ([("A",), ("A",)], 2, None, "duplicate Silver keys"),
        ([("A",), ("B",)], 3, 2, "Bronze has 3 rows, expected 2"),
        ([("A",), ("B",)], 2, 3, "Bronze has 2 rows, expected 3"),
    ],
)
def test_validate_silver_rejects_bad_output(spark, rows, bronze, expected, message):
    df = spark.createDataFrame(rows, "id string")
    with pytest.raises(silver.DataValidationError, match=message):
        silver.validate_silver("demo", df, ["id"], bronze_count=bronze, expected_count=expected)
