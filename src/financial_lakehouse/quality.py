"""Data-quality rules for the Silver datasets: 13 checks per domain.

The rules and their observed values match the original AWS Glue Data Quality jobs,
with two deliberate changes: every domain now writes the same report columns, and
``DATASET_NOT_EMPTY`` always reports the record count (the folio job reported 0/1).
An empty dataset now produces a report with a failed rule instead of stopping first.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType

from .reference import (
    EXPECTED_AMC_SCHEMES,
    VALID_FOLIO_STATUS,
    VALID_HOLDING_MODES,
    VALID_INVESTOR_TYPES,
    VALID_KYC_STATUS,
    VALID_NOMINEE_STATUS,
    VALID_RISK_PROFILES,
)

REPORT_SCHEMA = StructType(
    [
        StructField("rule_name", StringType(), False),
        StructField("status", StringType(), False),
        StructField("observed_value", LongType(), False),
        StructField("description", StringType(), False),
        StructField("run_timestamp", StringType(), False),
    ]
)


@dataclass(frozen=True)
class CheckResult:
    rule_name: str
    observed_value: int
    passed: bool
    description: str

    @property
    def status(self) -> str:
        return "PASS" if self.passed else "FAIL"


def _zero(rule_name: str, observed: int, description: str) -> CheckResult:
    """A rule that passes when no record violates it."""
    return CheckResult(rule_name, int(observed), observed == 0, description)


def _not_empty(total: int) -> CheckResult:
    return CheckResult("DATASET_NOT_EMPTY", total, total > 0, "Dataset must contain at least one record")


def _count(df: DataFrame, condition: Column) -> int:
    return df.filter(condition).count()


def _duplicate_rows(df: DataFrame, total: int, *columns: str) -> int:
    """Rows beyond the first per key (total minus distinct keys)."""
    return total - df.select(*columns).distinct().count()


def _duplicated_keys(df: DataFrame, *columns: str) -> int:
    """Number of keys that occur more than once."""
    return df.groupBy(*columns).count().filter(F.col("count") > 1).count()


def _blank(name: str) -> Column:
    return F.trim(F.col(name)) == ""


# --- financial transactions ------------------------------------------------------------------------


def transaction_checks(df: DataFrame) -> list[CheckResult]:
    total = df.count()
    results = [
        _not_empty(total),
        _zero(
            "DUPLICATE_TRANSACTION_ID",
            _duplicate_rows(df, total, "transaction_id"),
            "Duplicate transaction IDs must be zero",
        ),
    ]
    for name in ("transaction_id", "investor_id", "amc_id", "amount_inr", "transaction_date"):
        results.append(
            _zero(f"NULL_{name.upper()}", _count(df, F.col(name).isNull()), f"{name} must not contain NULL values")
        )
    for name in ("transaction_id", "investor_id", "amc_id", "scheme_id"):
        results.append(
            _zero(
                f"EMPTY_{name.upper()}",
                _count(df, F.col(name).isNotNull() & _blank(name)),
                f"{name} must not contain empty strings",
            )
        )
    results.append(
        _zero("INVALID_AMOUNT", _count(df, F.col("amount_inr") <= 0), "Transaction amount must be greater than zero")
    )
    results.append(
        _zero(
            "FUTURE_TRANSACTION_DATE",
            _count(df, F.col("transaction_date") > F.current_date()),
            "Transaction date must not be in the future",
        )
    )
    return results


# --- investor onboarding ---------------------------------------------------------------------------


def _normalized(name: str) -> Column:
    return F.upper(F.trim(F.col(name).cast("string")))


def _missing_text(name: str) -> Column:
    return F.col(name).isNull() | _blank(name)


def investor_checks(df: DataFrame) -> list[CheckResult]:
    def invalid(condition: Column, alias: str) -> Column:
        return F.count(F.when(condition, 1)).alias(alias)

    metrics = (
        df.agg(
            F.count("*").alias("total"),
            invalid(_missing_text("investor_id"), "investor_id"),
            invalid(_missing_text("investor_name"), "investor_name"),
            invalid(_missing_text("email"), "email"),
            invalid(
                F.col("mobile_number").isNull() | ~F.col("mobile_number").cast("string").rlike("^[0-9]{10}$"),
                "mobile_number",
            ),
            invalid(_missing_text("pan_number"), "pan_number"),
            invalid(F.col("date_of_birth").isNull() | (F.col("date_of_birth") > F.current_date()), "date_of_birth"),
            invalid(
                F.col("onboarding_date").isNull() | (F.col("onboarding_date") > F.current_date()), "onboarding_date"
            ),
            invalid(F.col("kyc_status").isNull() | ~_normalized("kyc_status").isin(*VALID_KYC_STATUS), "kyc_status"),
            invalid(
                F.col("investor_type").isNull() | ~_normalized("investor_type").isin(*VALID_INVESTOR_TYPES),
                "investor_type",
            ),
            invalid(
                F.col("risk_profile").isNull() | ~_normalized("risk_profile").isin(*VALID_RISK_PROFILES),
                "risk_profile",
            ),
        )
        .first()
        .asDict()
    )
    with_pan = df.filter(F.col("pan_number").isNotNull() & (F.trim(F.col("pan_number")) != ""))
    return [
        _not_empty(metrics["total"]),
        _zero(
            "DUPLICATE_INVESTOR_ID",
            _duplicated_keys(df, "investor_id"),
            "Investor IDs that occur more than once must be zero",
        ),
        _zero(
            "DUPLICATE_PAN_NUMBER",
            _duplicated_keys(with_pan, "pan_number"),
            "PAN values that occur more than once must be zero",
        ),
        _zero("INVALID_INVESTOR_ID", metrics["investor_id"], "investor_id must be present"),
        _zero("INVALID_INVESTOR_NAME", metrics["investor_name"], "investor_name must be present"),
        _zero("INVALID_EMAIL", metrics["email"], "email must be present"),
        _zero("INVALID_MOBILE_NUMBER", metrics["mobile_number"], "mobile_number must be exactly 10 digits"),
        _zero("INVALID_PAN_NUMBER", metrics["pan_number"], "pan_number must be present"),
        _zero("INVALID_DATE_OF_BIRTH", metrics["date_of_birth"], "date_of_birth must be present and not in the future"),
        _zero(
            "INVALID_ONBOARDING_DATE",
            metrics["onboarding_date"],
            "onboarding_date must be present and not in the future",
        ),
        _zero("INVALID_KYC_STATUS", metrics["kyc_status"], "kyc_status must be one of " + ", ".join(VALID_KYC_STATUS)),
        _zero(
            "INVALID_INVESTOR_TYPE",
            metrics["investor_type"],
            "investor_type must be one of " + ", ".join(VALID_INVESTOR_TYPES),
        ),
        _zero(
            "INVALID_RISK_PROFILE",
            metrics["risk_profile"],
            "risk_profile must be one of " + ", ".join(VALID_RISK_PROFILES),
        ),
    ]


# --- folio management -----------------------------------------------------------------------------


def _invalid_enum(name: str, allowed: tuple[str, ...]) -> Column:
    return ~F.col(name).isin(*allowed) | F.col(name).isNull()


def folio_checks(df: DataFrame) -> list[CheckResult]:
    total = df.count()
    expected = df.sparkSession.createDataFrame(
        list(EXPECTED_AMC_SCHEMES), ["expected_amc_id", "expected_scheme_id", "expected_scheme_name"]
    )
    unknown_scheme_rows = (
        df.alias("actual")
        .join(
            expected.alias("expected"),
            (F.col("actual.amc_id") == F.col("expected.expected_amc_id"))
            & (F.col("actual.scheme_id") == F.col("expected.expected_scheme_id"))
            & (F.col("actual.scheme_name") == F.col("expected.expected_scheme_name")),
            "left_anti",
        )
        .count()
    )
    results = [
        _not_empty(total),
        _zero("DUPLICATE_FOLIO_ID", _duplicate_rows(df, total, "folio_id"), "Duplicate folio IDs must be zero"),
    ]
    for name in ("folio_id", "investor_id", "amc_id", "scheme_id"):
        results.append(
            _zero(f"NULL_{name.upper()}", _count(df, F.col(name).isNull()), f"{name} must not contain NULL values")
        )
    results += [
        _zero(
            "INVALID_FOLIO_ID",
            _count(df, ~F.col("folio_id").rlike("^FOLIO[0-9]{6}$") | F.col("folio_id").isNull()),
            "folio_id must match FOLIO followed by six digits",
        ),
        _zero(
            "INVALID_HOLDING_MODE",
            _count(df, _invalid_enum("holding_mode", VALID_HOLDING_MODES)),
            "holding_mode must be one of " + ", ".join(VALID_HOLDING_MODES),
        ),
        _zero(
            "INVALID_NOMINEE_STATUS",
            _count(df, _invalid_enum("nominee_status", VALID_NOMINEE_STATUS)),
            "nominee_status must be one of " + ", ".join(VALID_NOMINEE_STATUS),
        ),
        _zero(
            "INVALID_FOLIO_STATUS",
            _count(df, _invalid_enum("status", VALID_FOLIO_STATUS)),
            "status must be one of " + ", ".join(VALID_FOLIO_STATUS),
        ),
        _zero(
            "NULL_FOLIO_OPEN_DATE",
            _count(df, F.col("folio_open_date").isNull()),
            "folio_open_date must not contain NULL values",
        ),
        _zero(
            "FUTURE_FOLIO_OPEN_DATE",
            _count(df, F.col("folio_open_date") > F.current_date()),
            "folio_open_date must not be in the future",
        ),
        _zero(
            "INVALID_AMC_SCHEME_NAME",
            unknown_scheme_rows,
            "AMC, scheme ID and scheme name must be a known combination",
        ),
    ]
    return results


# --- NAV history ----------------------------------------------------------------------------------


def nav_checks(df: DataFrame) -> list[CheckResult]:
    total = df.count()
    results = [
        _not_empty(total),
        _zero("DUPLICATE_NAV_ID", _duplicated_keys(df, "nav_id"), "NAV IDs that occur more than once must be zero"),
        _zero(
            "DUPLICATE_AMC_SCHEME_DATE",
            _duplicated_keys(df, "amc_id", "scheme_id", "nav_date"),
            "Only one NAV per AMC, scheme and date",
        ),
    ]
    for name in ("nav_id", "amc_id", "scheme_id", "nav_date", "nav_value"):
        results.append(
            _zero(f"NULL_{name.upper()}", _count(df, F.col(name).isNull()), f"{name} must not contain NULL values")
        )
    results += [
        _zero(
            "EMPTY_REQUIRED_IDENTIFIERS",
            _count(df, _blank("nav_id") | _blank("amc_id") | _blank("scheme_id")),
            "nav_id, amc_id and scheme_id must not be empty strings",
        ),
        _zero(
            "INVALID_NAV_VALUE",
            _count(df, F.col("nav_value").isNotNull() & (F.col("nav_value") <= 0)),
            "nav_value must be greater than zero",
        ),
        _zero(
            "INVALID_CURRENCY",
            _count(df, F.col("currency").isNull() | (F.trim(F.col("currency")) != "INR")),
            "currency must be INR",
        ),
        _zero(
            "FUTURE_NAV_DATE",
            _count(df, F.col("nav_date") > F.current_date()),
            "nav_date must not be in the future",
        ),
        _zero(
            "MISSING_NAV_METADATA",
            _count(df, F.col("scheme_name").isNull() | _blank("scheme_name") | F.col("created_at").isNull()),
            "scheme_name and created_at must be present",
        ),
    ]
    return results


CHECKS: dict[str, Callable[[DataFrame], list[CheckResult]]] = {
    "financial_transactions": transaction_checks,
    "investor_onboarding": investor_checks,
    "folio_management": folio_checks,
    "nav_history": nav_checks,
}


def run_checks(dataset: str, df: DataFrame) -> list[CheckResult]:
    return CHECKS[dataset](df)


def report_dataframe(spark, results: list[CheckResult], run_timestamp: datetime) -> DataFrame:
    stamp = run_timestamp.strftime("%Y-%m-%dT%H:%M:%SZ")
    rows = [(r.rule_name, r.status, r.observed_value, r.description, stamp) for r in results]
    return spark.createDataFrame(rows, REPORT_SCHEMA)
