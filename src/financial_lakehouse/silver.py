"""Bronze-to-Silver cleaning rules for the four data domains.

Each ``clean_*`` function reproduces the rules of the AWS Glue job that produced
the recorded project run, with one deliberate change (see ``clean_transactions``).
Functions take and return DataFrames and never read or write storage, so they
can be tested with small in-memory inputs.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, current_date, expr, to_date, trim
from pyspark.sql.types import DecimalType, StringType

from .reference import (
    FOLIO_COLUMNS,
    VALID_FOLIO_STATUS,
    VALID_HOLDING_MODES,
    VALID_NOMINEE_STATUS,
)


class DataValidationError(RuntimeError):
    """A dataset failed a validation that must stop the job."""


def _not_blank(column_name: str):
    return col(column_name).isNotNull() & (col(column_name) != "")


def require_columns(df: DataFrame, columns: Sequence[str], dataset: str) -> None:
    missing = [name for name in columns if name not in df.columns]
    if missing:
        raise DataValidationError(f"{dataset}: missing source columns {missing}")


# --- financial transactions ----------------------------------------------------------------------


TRANSACTION_REQUIRED = ("transaction_id", "investor_id", "amount_inr", "transaction_date")


def type_transactions(df: DataFrame) -> DataFrame:
    """Trim identifiers and cast amount and date; invalid values become NULL. Shared with the CDC merge."""
    require_columns(df, TRANSACTION_REQUIRED, "financial_transactions")
    return (
        df.withColumn("transaction_id", trim(col("transaction_id")))
        .withColumn("investor_id", trim(col("investor_id")))
        .withColumn("amount_inr", col("amount_inr").cast(DecimalType(18, 2)))
        .withColumn("transaction_date", to_date(col("transaction_date")))
    )


def transaction_is_complete():
    """The Silver completeness rule for a transaction row (after ``type_transactions``)."""
    return (
        _not_blank("transaction_id")
        & _not_blank("investor_id")
        & col("amount_inr").isNotNull()
        & col("transaction_date").isNotNull()
    )


def clean_transactions(df: DataFrame) -> DataFrame:
    """Trim identifiers, deduplicate on transaction_id, cast amount and date, drop incomplete rows.

    Change from the original job: identifiers are trimmed *before* deduplication, so
    ``" TXN1"`` and ``"TXN1"`` are treated as the same transaction.
    """
    return type_transactions(df).dropDuplicates(["transaction_id"]).filter(transaction_is_complete())


# --- NAV history ----------------------------------------------------------------------------------

NAV_STRING_COLUMNS = ("nav_id", "amc_id", "scheme_id", "scheme_name", "currency")


def clean_nav_history(df: DataFrame) -> DataFrame:
    """Trim text, cast date/value/timestamp, keep one NAV per AMC-scheme-date, validate values."""
    require_columns(df, [*NAV_STRING_COLUMNS, "nav_date", "nav_value", "created_at"], "nav_history")
    cleaned = df
    for name in NAV_STRING_COLUMNS:
        cleaned = cleaned.withColumn(name, trim(col(name)))
    cleaned = (
        cleaned.withColumn("nav_date", to_date(col("nav_date"), "yyyy-MM-dd"))
        .withColumn("nav_value", col("nav_value").cast(DecimalType(18, 4)))
        .withColumn("created_at", col("created_at").cast("timestamp"))
        .dropDuplicates(["amc_id", "scheme_id", "nav_date"])
    )
    return cleaned.filter(
        _not_blank("nav_id")
        & _not_blank("amc_id")
        & _not_blank("scheme_id")
        & _not_blank("scheme_name")
        & col("nav_date").isNotNull()
        & col("nav_value").isNotNull()
        & (col("nav_value") > 0)
        & col("created_at").isNotNull()
        & (col("currency") == "INR")
        & (col("nav_date") <= current_date())
    )


# --- investor onboarding ----------------------------------------------------------------------------

INVESTOR_REQUIRED_TEXT = (
    "investor_id",
    "investor_name",
    "gender",
    "email",
    "mobile_number",
    "city",
    "state",
    "pan_number",
    "kyc_status",
    "investor_type",
    "risk_profile",
    "status",
)
INVESTOR_REQUIRED_DATES = ("date_of_birth", "onboarding_date")


def clean_investors(df: DataFrame) -> DataFrame:
    """Trim all text, safely cast dates (invalid dates become NULL), deduplicate investor_id, drop incomplete rows."""
    require_columns(df, [*INVESTOR_REQUIRED_TEXT, *INVESTOR_REQUIRED_DATES], "investor_onboarding")
    cleaned = df
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            cleaned = cleaned.withColumn(field.name, trim(col(field.name)))
    cleaned = (
        cleaned.withColumn("date_of_birth", expr("try_cast(date_of_birth AS DATE)"))
        .withColumn("onboarding_date", expr("try_cast(onboarding_date AS DATE)"))
        .withColumn("mobile_number", col("mobile_number").cast("string"))
        .dropDuplicates(["investor_id"])
    )
    for name in INVESTOR_REQUIRED_TEXT:
        cleaned = cleaned.filter(col(name).isNotNull() & (trim(col(name)) != ""))
    for name in INVESTOR_REQUIRED_DATES:
        cleaned = cleaned.filter(col(name).isNotNull())
    return cleaned


# --- folio management -----------------------------------------------------------------------------


def clean_folios(df: DataFrame) -> DataFrame:
    """Keep the expected columns, trim, drop a stray CSV header row, deduplicate, validate enumerations."""
    require_columns(df, FOLIO_COLUMNS, "folio_management")
    cleaned = df.select(*FOLIO_COLUMNS)
    for name in FOLIO_COLUMNS:
        cleaned = cleaned.withColumn(name, trim(col(name)))
    cleaned = (
        cleaned.filter(col("folio_id") != "folio_id")  # a header row read as data from a catalog table
        .dropDuplicates(["folio_id"])
        .withColumn("folio_open_date", expr("try_cast(folio_open_date AS DATE)"))
    )
    required = col(FOLIO_COLUMNS[0]).isNotNull()
    for name in FOLIO_COLUMNS[1:]:
        required = required & col(name).isNotNull()
    return cleaned.filter(required).filter(
        col("holding_mode").isin(*VALID_HOLDING_MODES)
        & col("nominee_status").isin(*VALID_NOMINEE_STATUS)
        & col("status").isin(*VALID_FOLIO_STATUS)
    )


# --- post-conditions ------------------------------------------------------------------------------


def validate_silver(
    dataset: str,
    silver: DataFrame,
    keys: Sequence[str],
    bronze_count: int,
    expected_count: int | None = None,
) -> int:
    """Stop the job unless Silver is non-empty, has unique non-null keys and (optionally) the expected size.

    ``expected_count`` replaces the hard-coded 10,000 / 5,220 checks of the original
    transaction and NAV jobs: when set, both Bronze and Silver must contain exactly that many rows.
    """
    silver_count = silver.count()
    if silver_count == 0:
        raise DataValidationError(f"{dataset}: no valid records in Silver")
    null_keys = silver.filter(" OR ".join(f"`{key}` IS NULL" for key in keys)).count()
    if null_keys:
        raise DataValidationError(f"{dataset}: {null_keys} Silver rows with a NULL key {list(keys)}")
    duplicate_keys = silver_count - silver.select(*keys).distinct().count()
    if duplicate_keys:
        raise DataValidationError(f"{dataset}: {duplicate_keys} duplicate Silver keys {list(keys)}")
    if expected_count is not None:
        if bronze_count != expected_count:
            raise DataValidationError(f"{dataset}: Bronze has {bronze_count} rows, expected {expected_count}")
        if silver_count != expected_count:
            raise DataValidationError(f"{dataset}: Silver has {silver_count} rows, expected {expected_count}")
    return silver_count
