"""Apply change-data-capture (CDC) files to an Apache Iceberg Silver table of transactions.

Change files follow the AWS DMS S3-target CSV layout, with a header row (DMS setting ``AddColumnName=true``):

* ``Op``: ``I`` (insert), ``U`` (update) or ``D`` (delete), the first column DMS writes for CDC files;
* ``change_seq``: the DMS header ``AR_H_CHANGE_SEQ``, added by a transformation rule (``add-column`` with
  expression ``$AR_H_CHANGE_SEQ``). It is a unique, increasing number per change, and the only reliable
  ordering because DMS does not keep transaction order in S3 by default;
* the source table's columns (here: the transaction columns).

How a batch is applied:

1. values are typed with the Silver rules (``silver.type_transactions``);
2. invalid changes (unknown operation, missing sequence or key, incomplete insert/update) are written to
   a quarantine prefix; above ``max_rejected`` the job stops *before* changing the table;
3. only the latest change per transaction in the batch is kept;
4. one ``MERGE INTO`` applies it, guarded by the stored ``change_seq``: a change older than the row's
   current state is ignored, so replaying a batch, or applying batches out of order, cannot roll data back;
5. deletes are soft (``is_deleted = true``). A delete for an unknown key stores a tombstone, so an older
   insert that arrives later cannot bring the row back. Readers filter ``is_deleted = false``.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from .silver import transaction_is_complete, type_transactions

KEY = "transaction_id"
OPERATIONS = ("I", "U", "D")
SEQUENCE_TYPE = DecimalType(38, 0)  # AR_H_CHANGE_SEQ is a numeric string of up to 35 digits
METADATA_COLUMNS = ("is_deleted", "last_op", "change_seq", "updated_at")
_OP, _SEQ, _REASON = "_op", "_change_seq", "reject_reason"


@dataclass(frozen=True)
class PreparedChanges:
    latest: DataFrame  # one row per key: the newest valid change in the batch
    rejected: DataFrame  # invalid change rows with a reject_reason
    total: int
    rejected_count: int


def prepare_changes(
    changes: DataFrame, data_columns: Sequence[str], op_column: str = "Op", sequence_column: str = "change_seq"
) -> PreparedChanges:
    """Type, validate and deduplicate a batch of change rows read as text."""
    missing = [c for c in (op_column, sequence_column, *data_columns) if c not in changes.columns]
    if missing:
        raise ValueError(f"change file is missing columns {missing}")

    typed = type_transactions(
        changes.select(
            F.upper(F.trim(F.col(op_column))).alias(_OP),
            F.trim(F.col(sequence_column)).cast(SEQUENCE_TYPE).alias(_SEQ),
            *[F.col(c) for c in data_columns],
        )
    )
    reason = (
        F.when(~F.coalesce(F.col(_OP).isin(*OPERATIONS), F.lit(False)), F.lit("unknown operation"))
        .when(F.col(_SEQ).isNull(), F.lit("missing or non-numeric change sequence"))
        .when(F.col(KEY).isNull() | (F.col(KEY) == ""), F.lit("missing transaction_id"))
        .when((F.col(_OP) != "D") & ~transaction_is_complete(), F.lit("incomplete insert or update"))
    )
    checked = typed.withColumn(_REASON, reason).persist()
    rejected = checked.filter(F.col(_REASON).isNotNull())
    newest_first = Window.partitionBy(KEY).orderBy(F.col(_SEQ).desc())
    latest = (
        checked.filter(F.col(_REASON).isNull())
        .drop(_REASON)
        .withColumn("_rank", F.row_number().over(newest_first))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )
    return PreparedChanges(latest=latest, rejected=rejected, total=checked.count(), rejected_count=rejected.count())


def create_table(spark: SparkSession, table: str, silver: DataFrame, replace: bool = False) -> None:
    """Initial load: create the Iceberg table from Silver data, partitioned by transaction month.

    Format version 2 keeps the table readable by Amazon Athena (Iceberg v3 tables are not, per the Glue 6.0 notes).
    """
    silver.select(
        "*",
        F.lit(False).alias("is_deleted"),
        F.lit("L").alias("last_op"),  # L = initial load
        F.lit(0).cast(SEQUENCE_TYPE).alias("change_seq"),
        F.current_timestamp().alias("updated_at"),
    ).createOrReplaceTempView("_initial_load")
    verb = "CREATE OR REPLACE TABLE" if replace else "CREATE TABLE"
    spark.sql(
        f"{verb} {table} USING iceberg PARTITIONED BY (months(transaction_date)) "
        "TBLPROPERTIES ('format-version' = '2') AS SELECT * FROM _initial_load"
    )


def merge_statement(table: str, source_view: str, data_columns: Sequence[str]) -> str:
    """The MERGE that applies the latest change per key, ignoring changes older than the stored row."""

    def q(name: str) -> str:
        return f"`{name}`"

    updates = ",\n        ".join(f"t.{q(c)} = s.{q(c)}" for c in data_columns if c != KEY)
    insert_columns = ", ".join(q(c) for c in (*data_columns, *METADATA_COLUMNS))
    insert_values = ", ".join(
        [*(f"s.{q(c)}" for c in data_columns), f"s.{_OP} = 'D'", f"s.{_OP}", f"s.{_SEQ}", "current_timestamp()"]
    )
    return f"""
MERGE INTO {table} AS t
USING {source_view} AS s
ON t.{q(KEY)} = s.{q(KEY)}
WHEN MATCHED AND s.{_SEQ} > t.change_seq AND s.{_OP} = 'D' THEN UPDATE SET
        t.is_deleted = true, t.last_op = 'D', t.change_seq = s.{_SEQ}, t.updated_at = current_timestamp()
WHEN MATCHED AND s.{_SEQ} > t.change_seq THEN UPDATE SET
        {updates},
        t.is_deleted = false, t.last_op = s.{_OP}, t.change_seq = s.{_SEQ}, t.updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT ({insert_columns})
    VALUES ({insert_values})
""".strip()


def apply_changes(spark: SparkSession, table: str, prepared: PreparedChanges) -> dict[str, int]:
    """MERGE the prepared batch into the table; returns counts for the batch and the table afterwards."""
    data_columns = [c for c in spark.table(table).columns if c not in METADATA_COLUMNS]
    latest = prepared.latest.select(_OP, _SEQ, *data_columns).persist()
    try:
        current = spark.table(table).select(KEY, F.col("change_seq").alias("_stored_seq"))
        stale = latest.join(current, KEY).filter(F.col(_SEQ) <= F.col("_stored_seq")).count()
        by_op = {row[_OP]: row["count"] for row in latest.groupBy(_OP).count().collect()}
        latest.createOrReplaceTempView("_cdc_batch")
        spark.sql(merge_statement(table, "_cdc_batch", data_columns))
    finally:
        latest.unpersist()
    after = spark.table(table).groupBy("is_deleted").count().collect()
    counts = {bool(row["is_deleted"]): row["count"] for row in after}
    return {
        "changes_read": prepared.total,
        "changes_rejected": prepared.rejected_count,
        "keys_in_batch": sum(by_op.values()),
        "inserts": by_op.get("I", 0),
        "updates": by_op.get("U", 0),
        "deletes": by_op.get("D", 0),
        "ignored_as_older": stale,
        "active_rows": counts.get(False, 0),
        "deleted_rows": counts.get(True, 0),
    }
