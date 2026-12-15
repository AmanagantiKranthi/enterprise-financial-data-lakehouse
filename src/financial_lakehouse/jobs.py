"""Job runners called by the Glue entrypoint scripts in ``src/glue/``.

Bronze-to-Silver job parameters:
  --target_path         Silver Parquet location (required)
  --source_path         Bronze CSV file or prefix, read with all columns as text, or
  --source_database / --source_table
                        a Glue Data Catalog table (the original investor and folio jobs read Bronze this way)
  --expected_count      optional: Bronze and Silver must contain exactly this many rows

Data-quality job parameters:
  --report_path         S3 prefix for reports; each run writes run_timestamp=<UTC time>/ (required)
  --silver_path         Silver Parquet location, or --source_database / --source_table

CDC merge job parameters (Iceberg; see financial_lakehouse.cdc):
  --table               Iceberg table, e.g. glue_catalog.financial_lakehouse_db.silver_financial_transactions_cdc
  --mode                initial_load (from --silver_path; --replace true to rebuild) or
                        apply_changes (from --changes_path, invalid rows to --quarantine_path)
  --max_rejected        invalid change rows tolerated before the job stops without merging (default 0)
  --op_column / --sequence_column   change-file column names (default Op / change_seq)
"""

from __future__ import annotations

import logging
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import DataFrame

from . import cdc, silver
from .options import optional_int, resolve_options
from .quality import report_dataframe, run_checks
from .runtime import JobContext, start_job

logger = logging.getLogger("financial_lakehouse.jobs")


class DataQualityError(RuntimeError):
    """One or more data-quality rules failed."""


def _timestamped(prefix: str, moment: datetime) -> str:
    """A per-run folder; microseconds keep two runs in the same second apart."""
    return f"{prefix.rstrip('/')}/run_timestamp={moment.strftime('%Y%m%dT%H%M%S%fZ')}/"


@dataclass(frozen=True)
class Domain:
    name: str
    clean: Callable[[DataFrame], DataFrame]
    keys: tuple[str, ...]


DOMAINS: dict[str, Domain] = {
    "financial_transactions": Domain("financial_transactions", silver.clean_transactions, ("transaction_id",)),
    "investor_onboarding": Domain("investor_onboarding", silver.clean_investors, ("investor_id",)),
    "folio_management": Domain("folio_management", silver.clean_folios, ("folio_id",)),
    "nav_history": Domain("nav_history", silver.clean_nav_history, ("amc_id", "scheme_id", "nav_date")),
}

SOURCE_OPTIONS = {"source_path": None, "source_database": None, "source_table": None}


def read_csv_as_text(spark, path: str) -> DataFrame:
    return spark.read.option("header", "true").option("inferSchema", "false").csv(path)


def _read_input(ctx: JobContext, path_option: str, reader: Callable[[str], DataFrame]) -> DataFrame:
    path = ctx.args.get(path_option)
    database, table = ctx.args.get("source_database"), ctx.args.get("source_table")
    if path:
        logger.info("Reading %s", path)
        return reader(path)
    if database and table:
        logger.info("Reading catalog table %s.%s", database, table)
        return ctx.read_catalog_table(database, table)
    raise ValueError(f"Set --{path_option}, or --source_database and --source_table")


def run_bronze_to_silver(dataset: str, argv: Sequence[str] | None = None) -> dict[str, Any]:
    domain = DOMAINS[dataset]
    ctx = start_job(sys.argv if argv is None else argv, ["target_path"], {**SOURCE_OPTIONS, "expected_count": None})
    bronze = _read_input(ctx, "source_path", lambda path: read_csv_as_text(ctx.spark, path))
    bronze_count = bronze.count()
    logger.info("%s Bronze records: %s", dataset, bronze_count)
    if bronze_count == 0:
        raise silver.DataValidationError(f"{dataset}: Bronze dataset is empty")

    cleaned = domain.clean(bronze).persist()
    try:
        silver_count = silver.validate_silver(
            dataset, cleaned, domain.keys, bronze_count, optional_int(ctx.args.get("expected_count"))
        )
        target = str(ctx.args["target_path"])
        cleaned.write.mode("overwrite").option("compression", "snappy").parquet(target)
    finally:
        cleaned.unpersist()
    logger.info(
        "%s Silver records: %s (not retained: %s) -> %s", dataset, silver_count, bronze_count - silver_count, target
    )
    ctx.commit()
    return {"dataset": dataset, "bronze_count": bronze_count, "silver_count": silver_count, "target_path": target}


def run_data_quality(dataset: str, argv: Sequence[str] | None = None) -> dict[str, Any]:
    ctx = start_job(sys.argv if argv is None else argv, ["report_path"], {**SOURCE_OPTIONS, "silver_path": None})
    data = _read_input(ctx, "silver_path", ctx.spark.read.parquet).persist()
    try:
        results = run_checks(dataset, data)
    finally:
        data.unpersist()

    run_time = datetime.now(UTC)
    report_path = _timestamped(str(ctx.args["report_path"]), run_time)
    report = report_dataframe(ctx.spark, results, run_time)
    report.coalesce(1).write.mode("errorifexists").option("header", "true").csv(report_path)

    failed = [r for r in results if not r.passed]
    for r in results:
        logger.info("%s %s: %s (observed %s)", dataset, r.rule_name, r.status, r.observed_value)
    logger.info("%s: %d rules, %d failed, report at %s", dataset, len(results), len(failed), report_path)
    if failed:
        names = ", ".join(r.rule_name for r in failed)
        raise DataQualityError(f"{dataset}: {len(failed)} data-quality rule(s) failed: {names}")
    ctx.commit()
    return {"dataset": dataset, "rules": len(results), "failed": 0, "report_path": report_path, "results": results}


class RejectedChangesError(RuntimeError):
    """More invalid change rows than --max_rejected; nothing was merged."""


def run_cdc_merge(argv: Sequence[str] | None = None) -> dict[str, Any]:
    argv = sys.argv if argv is None else argv
    ctx = start_job(argv, ["table", "mode"], {"replace": "false"})
    table, mode = str(ctx.args["table"]), str(ctx.args["mode"])

    if mode == "initial_load":
        silver_path = str(resolve_options(argv, ["silver_path"])["silver_path"])
        data = ctx.spark.read.parquet(silver_path)
        cdc.create_table(ctx.spark, table, data, replace=ctx.args["replace"] == "true")
        rows = ctx.spark.table(table).count()
        logger.info("Created %s from %s with %s rows", table, silver_path, rows)
        ctx.commit()
        return {"mode": mode, "table": table, "rows": rows}

    if mode != "apply_changes":
        raise ValueError("--mode must be initial_load or apply_changes")
    options = resolve_options(
        argv,
        ["changes_path", "quarantine_path"],
        {"max_rejected": "0", "op_column": "Op", "sequence_column": "change_seq"},
    )
    data_columns = [c for c in ctx.spark.table(table).columns if c not in cdc.METADATA_COLUMNS]
    changes = read_csv_as_text(ctx.spark, str(options["changes_path"]))
    prepared = cdc.prepare_changes(changes, data_columns, str(options["op_column"]), str(options["sequence_column"]))
    logger.info("%s change rows read, %s rejected", prepared.total, prepared.rejected_count)

    if prepared.rejected_count:
        target = _timestamped(str(options["quarantine_path"]), datetime.now(UTC))
        prepared.rejected.coalesce(1).write.mode("errorifexists").option("header", "true").csv(target)
        logger.warning("%s invalid change rows written to %s", prepared.rejected_count, target)
    max_rejected = optional_int(options["max_rejected"]) or 0
    if prepared.rejected_count > max_rejected:
        raise RejectedChangesError(
            f"{prepared.rejected_count} invalid change rows (allowed {max_rejected}); the table was not changed"
        )

    summary = cdc.apply_changes(ctx.spark, table, prepared)
    logger.info("Merged into %s: %s", table, summary)
    ctx.commit()
    return {"mode": mode, "table": table, **summary}
