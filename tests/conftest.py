"""Shared pytest fixtures: one local Spark session for the whole run.

Set ICEBERG_SPARK_PACKAGE (for example org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.0)
to enable the Iceberg tests; the session then also has a local Hadoop catalog named ``local``.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DATA_SOURCE = ROOT / "data" / "source"
sys.path.insert(0, str(ROOT))  # the unittest suite imports the generators as "from scripts import ..."
sys.path.insert(0, str(ROOT / "scripts"))  # and test_cdc imports generate_cdc_changes directly

ICEBERG_PACKAGE = os.environ.get("ICEBERG_SPARK_PACKAGE", "").strip()


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[object]:
    pyspark = pytest.importorskip("pyspark.sql")
    builder = (
        pyspark.SparkSession.builder.master("local[2]")
        .appName("financial-lakehouse-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("spark-warehouse")))
    )
    if ICEBERG_PACKAGE:
        warehouse = tmp_path_factory.mktemp("iceberg-warehouse")
        builder = (
            builder.config("spark.jars.packages", ICEBERG_PACKAGE)
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.local.type", "hadoop")
            .config("spark.sql.catalog.local.warehouse", str(warehouse))
        )
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def iceberg(spark):
    if not ICEBERG_PACKAGE:
        pytest.skip("Iceberg tests need ICEBERG_SPARK_PACKAGE (set in CI)")
    return spark


@pytest.fixture
def full_dataset() -> Path:
    if not (DATA_SOURCE / "financial_transactions.csv").exists():
        pytest.skip("run the generators in scripts/ first to create data/source")
    return DATA_SOURCE
