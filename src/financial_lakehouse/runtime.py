"""Start a job in AWS Glue when the awsglue library is present, otherwise in local Spark."""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from .options import resolve_options

logger = logging.getLogger("financial_lakehouse")


@dataclass
class JobContext:
    spark: SparkSession
    args: dict[str, str | None]
    glue_context: Any | None = None  # awsglue.context.GlueContext in AWS Glue
    job: Any | None = None  # awsglue.job.Job in AWS Glue

    @property
    def on_glue(self) -> bool:
        return self.glue_context is not None

    def commit(self) -> None:
        if self.job is not None:
            self.job.commit()

    def read_catalog_table(self, database: str, table: str) -> DataFrame:
        if self.glue_context is None:
            return self.spark.table(f"{database}.{table}")
        return self.glue_context.create_dynamic_frame.from_catalog(database=database, table_name=table).toDF()


def configure_logging() -> None:
    """Log at INFO unless the host (Glue, pytest) already configured logging; keep py4j quiet."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("financial_lakehouse").setLevel(logging.INFO)
    logging.getLogger("py4j").setLevel(logging.WARNING)


def start_job(
    argv: Sequence[str],
    required: Iterable[str],
    optional: Mapping[str, str | None] | None = None,
) -> JobContext:
    """Resolve parameters and create the Spark session. JOB_NAME is always required, as in Glue."""
    configure_logging()
    args = resolve_options(argv, ["JOB_NAME", *required], optional)
    try:
        from awsglue.context import GlueContext
        from awsglue.job import Job
        from pyspark.context import SparkContext
    except ImportError:
        spark = SparkSession.builder.appName(str(args["JOB_NAME"])).getOrCreate()
        logger.info("awsglue not available: running %s in local Spark %s", args["JOB_NAME"], spark.version)
        return JobContext(spark=spark, args=args)

    glue_context = GlueContext(SparkContext.getOrCreate())
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)
    return JobContext(spark=glue_context.spark_session, args=args, glue_context=glue_context, job=job)
