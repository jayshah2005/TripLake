"""Reconciliation: do the numbers agree from one layer to the next?

Every layer of the pipeline must account for every row. This module runs the first
check, raw CSV files vs bronze Parquet; the later layers (silver, gold, the warehouse
and the trip documents) are checked in warehouse.build() and notebook 03.

The checks themselves are Spark SQL files in sql/spark/; this module only puts
the data in front of them as temp views and runs them.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

from . import config, ingest
from .spark import run_sql_file

RAW_COUNTS_SCHEMA = T.StructType(
    [
        T.StructField("week", T.DateType(), False),
        T.StructField("source_file", T.StringType(), False),
        T.StructField("raw_rows", T.LongType(), False),
    ]
)


# ---- Raw CSV vs bronze ----------------------------------------------------------


def register_raw_counts_view(spark: SparkSession, raw_counts: dict[str, int]) -> None:
    """Temp view `raw_counts(week, source_file, raw_rows)`: one row per weekly CSV."""
    rows = [(_week_date(name), name, count) for name, count in raw_counts.items()]
    spark.createDataFrame(rows, RAW_COUNTS_SCHEMA).createOrReplaceTempView("raw_counts")


def _week_date(csv_name: str) -> date:
    return date.fromisoformat(ingest.week_of(csv_name))


def register_bronze_view(spark: SparkSession) -> None:
    """Temp view `bronze_signals`: the whole bronze table (lazy, nothing is read yet)."""
    ingest.read_bronze(spark).createOrReplaceTempView("bronze_signals")


def register_views(spark: SparkSession) -> None:
    """Both views over the real data: counts from the landing CSVs, rows from bronze.

    The landing CSVs aren't committed, so extract() first unpacks any that are missing from
    Data/*.7z (about 30 s on a fresh clone; nothing to do once they are there).
    """
    landing_csvs = ingest.extract(config.MAX_WEEKS)
    register_raw_counts_view(spark, ingest.count_raw_rows(landing_csvs))
    register_bronze_view(spark)


def bronze_vs_raw(spark: SparkSession) -> DataFrame:
    """Weeks whose bronze row count differs from the raw file. Empty result = PASS."""
    return run_sql_file(spark, "bronze_vs_raw.sql")
