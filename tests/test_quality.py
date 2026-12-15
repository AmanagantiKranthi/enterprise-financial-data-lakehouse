"""Data-quality rules: every domain has 13 rules, passes clean data and flags each kind of violation."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import pytest

from financial_lakehouse import quality

pytestmark = pytest.mark.spark

FUTURE = dt.date(2099, 1, 1)
TODAY_MINUS = dt.date(2026, 1, 15)

TXN_SCHEMA = (
    "transaction_id string, investor_id string, amc_id string, scheme_id string, "
    "amount_inr decimal(18,2), transaction_date date"
)
INVESTOR_SCHEMA = (
    "investor_id string, investor_name string, email string, mobile_number string, pan_number string, "
    "date_of_birth date, onboarding_date date, kyc_status string, investor_type string, risk_profile string"
)
FOLIO_SCHEMA = (
    "folio_id string, investor_id string, amc_id string, scheme_id string, scheme_name string, "
    "folio_open_date date, holding_mode string, nominee_status string, status string"
)
NAV_SCHEMA = (
    "nav_id string, amc_id string, scheme_id string, scheme_name string, nav_date date, "
    "nav_value decimal(18,4), currency string, created_at timestamp"
)


def results_by_name(results):
    return {r.rule_name: r for r in results}


def failed(results):
    return {r.rule_name: r.observed_value for r in results if not r.passed}


def txn(transaction_id="TXN1", **changes):
    row = dict(
        transaction_id=transaction_id,
        investor_id="INV00001",
        amc_id="BHARAT_GROWTH_AMC",
        scheme_id="SCH001",
        amount_inr=Decimal("100.00"),
        transaction_date=TODAY_MINUS,
    )
    row.update(changes)
    return row


def investor(investor_id="INV00001", pan="AAAAB0001Z", **changes):
    row = dict(
        investor_id=investor_id,
        investor_name="Kavya Reddy",
        email="inv@example.test",
        mobile_number="9000000001",
        pan_number=pan,
        date_of_birth=dt.date(1961, 4, 14),
        onboarding_date=TODAY_MINUS,
        kyc_status="VERIFIED",
        investor_type="INDIVIDUAL",
        risk_profile="LOW",
    )
    row.update(changes)
    return row


def folio(folio_id="FOLIO000001", **changes):
    row = dict(
        folio_id=folio_id,
        investor_id="INV00001",
        amc_id="BHARAT_GROWTH_AMC",
        scheme_id="SCH001",
        scheme_name="Equity Growth Fund",
        folio_open_date=TODAY_MINUS,
        holding_mode="SINGLE",
        nominee_status="YES",
        status="ACTIVE",
    )
    row.update(changes)
    return row


def nav(nav_id="NAV1", nav_date=TODAY_MINUS, **changes):
    row = dict(
        nav_id=nav_id,
        amc_id="BHARAT_GROWTH_AMC",
        scheme_id="SCH001",
        scheme_name="Equity Growth Fund",
        nav_date=nav_date,
        nav_value=Decimal("101.2300"),
        currency="INR",
        created_at=dt.datetime(2026, 1, 15, 20, 0),
    )
    row.update(changes)
    return row


def frame(spark, rows, schema):
    columns = [part.split()[0] for part in schema.split(", ")]
    return spark.createDataFrame([tuple(r[c] for c in columns) for r in rows], schema)


@pytest.mark.parametrize(
    ("dataset", "rows", "schema"),
    [
        ("financial_transactions", [txn("TXN1"), txn("TXN2")], TXN_SCHEMA),
        ("investor_onboarding", [investor("INV00001"), investor("INV00002", pan="AAAAB0002Z")], INVESTOR_SCHEMA),
        ("folio_management", [folio("FOLIO000001"), folio("FOLIO000002")], FOLIO_SCHEMA),
        ("nav_history", [nav("NAV1"), nav("NAV2", nav_date=dt.date(2026, 1, 16))], NAV_SCHEMA),
    ],
)
def test_clean_data_passes_all_thirteen_rules(spark, dataset, rows, schema):
    results = quality.run_checks(dataset, frame(spark, rows, schema))
    assert len(results) == 13
    assert len({r.rule_name for r in results}) == 13
    assert failed(results) == {}
    assert results_by_name(results)["DATASET_NOT_EMPTY"].observed_value == 2


@pytest.mark.parametrize("dataset", sorted(quality.CHECKS))
def test_empty_dataset_fails_only_the_not_empty_rule(spark, dataset):
    schema = {
        "financial_transactions": TXN_SCHEMA,
        "investor_onboarding": INVESTOR_SCHEMA,
        "folio_management": FOLIO_SCHEMA,
        "nav_history": NAV_SCHEMA,
    }[dataset]
    results = quality.run_checks(dataset, spark.createDataFrame([], schema))
    assert failed(results) == {"DATASET_NOT_EMPTY": 0}


def test_transaction_violations(spark):
    rows = [
        txn("TXN1"),
        txn("TXN1"),
        txn(None),
        txn("TXN2", investor_id=None),
        txn("TXN3", amc_id=None),
        txn("TXN4", amount_inr=None),
        txn("TXN5", transaction_date=None),
        txn(" "),
        txn("TXN6", investor_id=""),
        txn("TXN7", amc_id=" "),
        txn("TXN8", scheme_id=""),
        txn("TXN9", amount_inr=Decimal("0.00")),
        txn("TXN10", amount_inr=Decimal("-1.00")),
        txn("TXN11", transaction_date=FUTURE),
    ]
    assert failed(quality.transaction_checks(frame(spark, rows, TXN_SCHEMA))) == {
        "DUPLICATE_TRANSACTION_ID": 1,
        "NULL_TRANSACTION_ID": 1,
        "NULL_INVESTOR_ID": 1,
        "NULL_AMC_ID": 1,
        "NULL_AMOUNT_INR": 1,
        "NULL_TRANSACTION_DATE": 1,
        "EMPTY_TRANSACTION_ID": 1,
        "EMPTY_INVESTOR_ID": 1,
        "EMPTY_AMC_ID": 1,
        "EMPTY_SCHEME_ID": 1,
        "INVALID_AMOUNT": 2,
        "FUTURE_TRANSACTION_DATE": 1,
    }


def test_investor_violations(spark):
    rows = [
        investor("INV1", pan="P1"),
        investor("INV1", pan="P2"),
        investor("INV2", pan="P1"),
        investor(None, pan="P3"),
        investor("INV3", pan="P4", investor_name=" "),
        investor("INV4", pan="P5", email=None),
        investor("INV5", pan="P6", mobile_number="12345"),
        investor("INV6", pan=""),
        investor("INV7", pan="P7", date_of_birth=FUTURE),
        investor("INV8", pan="P8", onboarding_date=None),
        investor("INV9", pan="P9", kyc_status="unknown"),
        investor("INV10", pan="P10", kyc_status=" verified "),  # normalised: passes
        investor("INV11", pan="P11", investor_type="TRUST"),
        investor("INV12", pan="P12", risk_profile=None),
    ]
    assert failed(quality.investor_checks(frame(spark, rows, INVESTOR_SCHEMA))) == {
        "DUPLICATE_INVESTOR_ID": 1,
        "DUPLICATE_PAN_NUMBER": 1,
        "INVALID_INVESTOR_ID": 1,
        "INVALID_INVESTOR_NAME": 1,
        "INVALID_EMAIL": 1,
        "INVALID_MOBILE_NUMBER": 1,
        "INVALID_PAN_NUMBER": 1,
        "INVALID_DATE_OF_BIRTH": 1,
        "INVALID_ONBOARDING_DATE": 1,
        "INVALID_KYC_STATUS": 1,
        "INVALID_INVESTOR_TYPE": 1,
        "INVALID_RISK_PROFILE": 1,
    }


def test_folio_violations(spark):
    rows = [
        folio("FOLIO000001"),
        folio("FOLIO000001"),
        folio(None),
        folio("FOLIO000002", investor_id=None),
        folio("FOLIO000003", amc_id=None),
        folio("FOLIO000004", scheme_id=None),
        folio("FOLIO12"),
        folio("FOLIO000005", holding_mode="BOTH"),
        folio("FOLIO000006", nominee_status=None),
        folio("FOLIO000007", status="CLOSED"),
        folio("FOLIO000008", folio_open_date=None),
        folio("FOLIO000009", folio_open_date=FUTURE),
        folio("FOLIO000010", scheme_name="Unknown Fund"),
    ]
    # NULL ids also break the format rule, and NULL amc/scheme also break the known-combination rule
    assert failed(quality.folio_checks(frame(spark, rows, FOLIO_SCHEMA))) == {
        "DUPLICATE_FOLIO_ID": 1,
        "NULL_FOLIO_ID": 1,
        "NULL_INVESTOR_ID": 1,
        "NULL_AMC_ID": 1,
        "NULL_SCHEME_ID": 1,
        "INVALID_FOLIO_ID": 2,
        "INVALID_HOLDING_MODE": 1,
        "INVALID_NOMINEE_STATUS": 1,
        "INVALID_FOLIO_STATUS": 1,
        "NULL_FOLIO_OPEN_DATE": 1,
        "FUTURE_FOLIO_OPEN_DATE": 1,
        "INVALID_AMC_SCHEME_NAME": 3,
    }


def test_nav_violations(spark):
    rows = [
        nav("NAV1"),
        nav("NAV1", nav_date=dt.date(2026, 1, 2)),
        nav("NAV2", nav_date=TODAY_MINUS),
        nav(None, nav_date=dt.date(2026, 1, 3)),
        nav("NAV3", nav_date=dt.date(2026, 1, 4), amc_id=None),
        nav("NAV4", nav_date=dt.date(2026, 1, 5), scheme_id=None),
        nav("NAV5", nav_date=None),
        nav("NAV6", nav_date=dt.date(2026, 1, 6), nav_value=None),
        nav(" ", nav_date=dt.date(2026, 1, 7)),
        nav("NAV7", nav_date=dt.date(2026, 1, 8), nav_value=Decimal("-2.0000")),
        nav("NAV8", nav_date=dt.date(2026, 1, 9), currency="USD"),
        nav("NAV9", nav_date=FUTURE),
        nav("NAV10", nav_date=dt.date(2026, 1, 10), created_at=None),
    ]
    assert failed(quality.nav_checks(frame(spark, rows, NAV_SCHEMA))) == {
        "DUPLICATE_NAV_ID": 1,
        "DUPLICATE_AMC_SCHEME_DATE": 1,
        "NULL_NAV_ID": 1,
        "NULL_AMC_ID": 1,
        "NULL_SCHEME_ID": 1,
        "NULL_NAV_DATE": 1,
        "NULL_NAV_VALUE": 1,
        "EMPTY_REQUIRED_IDENTIFIERS": 1,
        "INVALID_NAV_VALUE": 1,
        "INVALID_CURRENCY": 1,
        "FUTURE_NAV_DATE": 1,
        "MISSING_NAV_METADATA": 1,
    }


def test_report_has_one_row_per_rule(spark):
    results = quality.transaction_checks(frame(spark, [txn()], TXN_SCHEMA))
    report = quality.report_dataframe(spark, results, dt.datetime(2026, 12, 15, 5, 30, tzinfo=dt.UTC))
    assert report.columns == ["rule_name", "status", "observed_value", "description", "run_timestamp"]
    rows = report.collect()
    assert len(rows) == 13
    assert {r.status for r in rows} == {"PASS"}
    assert {r.run_timestamp for r in rows} == {"2026-12-15T05:30:00Z"}
