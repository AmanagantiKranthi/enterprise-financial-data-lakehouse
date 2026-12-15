"""Job runners and Glue entrypoints, run in-process against local files."""

from __future__ import annotations

import ast
import csv
import glob
from pathlib import Path

import pytest

from financial_lakehouse import jobs
from financial_lakehouse.options import MissingJobParameterError, optional_int, parse_arguments, resolve_options
from financial_lakehouse.silver import DataValidationError

ROOT = Path(__file__).resolve().parents[1]
GLUE_DIR = ROOT / "src" / "glue"


# --- parameters (no Spark) ------------------------------------------------------------------------


def test_parse_arguments_handles_glue_style_tokens():
    argv = ["script.py", "--JOB_NAME", "job", "--target_path=s3://b/silver/", "--flag", "--expected_count", "10"]
    assert parse_arguments(argv) == {
        "JOB_NAME": "job",
        "target_path": "s3://b/silver/",
        "flag": "true",
        "expected_count": "10",
    }


def test_resolve_options_applies_defaults_and_reports_missing():
    args = resolve_options(["--JOB_NAME", "j"], ["JOB_NAME"], {"expected_count": None, "mode": "x"})
    assert args == {"JOB_NAME": "j", "expected_count": None, "mode": "x"}
    with pytest.raises(MissingJobParameterError, match="--target_path"):
        resolve_options(["--JOB_NAME", "j"], ["JOB_NAME", "target_path"])


@pytest.mark.parametrize(("value", "expected"), [(None, None), ("", None), (" ", None), ("5220", 5220)])
def test_optional_int(value, expected):
    assert optional_int(value) == expected


def test_glue_entrypoints_call_the_right_runner():
    """Every Glue script is a thin wrapper: one import and one call for its own dataset."""
    scripts = sorted(GLUE_DIR.glob("*.py"))
    assert len(scripts) == 9
    for script in scripts:
        tree = ast.parse(script.read_text(encoding="utf-8"))
        calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)]
        assert len(calls) == 1, script.name
        name = script.stem
        if name.endswith("_bronze_to_silver"):
            assert calls[0].func.id == "run_bronze_to_silver"
            assert calls[0].args[0].value == name.removesuffix("_bronze_to_silver")
        elif name.endswith("_data_quality"):
            assert calls[0].func.id == "run_data_quality"
            assert calls[0].args[0].value == name.removesuffix("_data_quality")
        else:
            assert name == "financial_transactions_cdc_merge"
            assert calls[0].func.id == "run_cdc_merge"


# --- job runs (Spark) -----------------------------------------------------------------------------

NAV_HEADER = ["nav_id", "amc_id", "scheme_id", "scheme_name", "nav_date", "nav_value", "currency", "created_at"]


def write_nav_csv(path: Path, rows: int, bad: int = 0) -> Path:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(NAV_HEADER)
        for i in range(rows):
            writer.writerow(
                [
                    f"NAV{i:08d}",
                    "INDIA_PRIME_AMC",
                    "SCH004",
                    "Debt Income Fund",
                    f"2026-01-{i + 1:02d}",
                    "121.4711",
                    "INR",
                    "2026-01-01T20:00:00",
                ]
            )
        for i in range(bad):
            writer.writerow(
                [
                    f"BAD{i}",
                    "INDIA_PRIME_AMC",
                    "SCH004",
                    "Debt Income Fund",
                    f"2026-02-{i + 1:02d}",
                    "-1",
                    "INR",
                    "2026-01-01T20:00:00",
                ]
            )
    return path


@pytest.mark.spark
def test_bronze_to_silver_then_quality(spark, tmp_path):
    source = write_nav_csv(tmp_path / "nav.csv", rows=5, bad=2)
    silver = tmp_path / "silver"
    summary = jobs.run_bronze_to_silver(
        "nav_history", ["--JOB_NAME", "t", "--source_path", str(source), "--target_path", str(silver)]
    )
    assert summary == {"dataset": "nav_history", "bronze_count": 7, "silver_count": 5, "target_path": str(silver)}
    assert spark.read.parquet(str(silver)).count() == 5

    reports = tmp_path / "reports"
    result = jobs.run_data_quality(
        "nav_history", ["--JOB_NAME", "t", "--silver_path", str(silver), "--report_path", str(reports)]
    )
    assert result["rules"] == 13 and result["failed"] == 0
    files = glob.glob(f"{reports}/run_timestamp=*/*.csv")
    assert len(files) == 1
    with open(files[0], encoding="utf-8") as handle:
        assert {row["status"] for row in csv.DictReader(handle)} == {"PASS"}


@pytest.mark.spark
def test_expected_count_mismatch_stops_the_job(spark, tmp_path):
    source = write_nav_csv(tmp_path / "nav.csv", rows=3)
    argv = [
        "--JOB_NAME",
        "t",
        "--source_path",
        str(source),
        "--target_path",
        str(tmp_path / "s"),
        "--expected_count",
        "4",
    ]
    with pytest.raises(DataValidationError, match="expected 4"):
        jobs.run_bronze_to_silver("nav_history", argv)
    assert not (tmp_path / "s").exists()  # nothing written


@pytest.mark.spark
def test_empty_bronze_stops_the_job(spark, tmp_path):
    source = write_nav_csv(tmp_path / "nav.csv", rows=0)
    with pytest.raises(DataValidationError, match="empty"):
        jobs.run_bronze_to_silver(
            "nav_history", ["--JOB_NAME", "t", "--source_path", str(source), "--target_path", str(tmp_path / "s")]
        )


@pytest.mark.spark
def test_failing_quality_writes_report_then_fails(spark, tmp_path):
    silver = tmp_path / "silver"
    spark.createDataFrame(
        [("NAV1", "A", "S", "Fund", None, None, "USD", None)],
        "nav_id string, amc_id string, scheme_id string, scheme_name string, nav_date date, "
        "nav_value decimal(18,4), currency string, created_at timestamp",
    ).write.parquet(str(silver))
    reports = tmp_path / "reports"
    with pytest.raises(jobs.DataQualityError, match="NULL_NAV_DATE"):
        jobs.run_data_quality(
            "nav_history", ["--JOB_NAME", "t", "--silver_path", str(silver), "--report_path", str(reports)]
        )
    assert len(glob.glob(f"{reports}/run_timestamp=*/*.csv")) == 1


@pytest.mark.spark
def test_catalog_source_is_supported(spark, tmp_path):
    source = write_nav_csv(tmp_path / "nav.csv", rows=2)
    spark.sql("CREATE DATABASE IF NOT EXISTS bronze_db")
    jobs.read_csv_as_text(spark, str(source)).write.mode("overwrite").saveAsTable("bronze_db.nav_history")
    summary = jobs.run_bronze_to_silver(
        "nav_history",
        [
            "--JOB_NAME",
            "t",
            "--source_database",
            "bronze_db",
            "--source_table",
            "nav_history",
            "--target_path",
            str(tmp_path / "s"),
        ],
    )
    assert summary["silver_count"] == 2


@pytest.mark.spark
def test_a_source_is_required(spark, tmp_path):
    with pytest.raises(ValueError, match="--source_path"):
        jobs.run_bronze_to_silver("nav_history", ["--JOB_NAME", "t", "--target_path", str(tmp_path / "s")])


# --- full synthetic dataset -------------------------------------------------------------------------

FILES = {
    "financial_transactions": "financial_transactions.csv",
    "investor_onboarding": "investor_onboarding.csv",
    "folio_management": "folio_master.csv",
    "nav_history": "nav_history.csv",
}
EXPECTED_COUNTS = {
    "financial_transactions": 10000,
    "investor_onboarding": 10000,
    "folio_management": 12000,
    "nav_history": 5220,
}


@pytest.mark.spark
@pytest.mark.e2e
@pytest.mark.parametrize("dataset", sorted(FILES))
def test_full_dataset_matches_the_recorded_run(spark, full_dataset, tmp_path, dataset):
    """The generated snapshot reproduces the record counts of the documented project run, and passes all 13 rules."""
    silver = tmp_path / "silver"
    summary = jobs.run_bronze_to_silver(
        dataset,
        [
            "--JOB_NAME",
            "e2e",
            "--source_path",
            str(full_dataset / FILES[dataset]),
            "--target_path",
            str(silver),
            "--expected_count",
            str(EXPECTED_COUNTS[dataset]),
        ],
    )
    assert summary["silver_count"] == EXPECTED_COUNTS[dataset]
    result = jobs.run_data_quality(
        dataset, ["--JOB_NAME", "e2e", "--silver_path", str(silver), "--report_path", str(tmp_path / "dq")]
    )
    assert result["failed"] == 0
