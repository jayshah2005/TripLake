"""The raw-vs-bronze reconciliation in sql/spark/bronze_vs_raw.sql.

The synthetic tests use tiny hand-built views, so the right answer is known exactly.
The last test runs the query against the real 22.4M-row bronze table.
"""

from datetime import date

import pytest

from triplake import config, reconcile

pytestmark = pytest.mark.bronze

WEEK_A, WEEK_B, WEEK_C, WEEK_D = (date(2017, 11, day) for day in (1, 8, 15, 22))

# Raw files exist for weeks A, B and C.
RAW_COUNTS = {"VED_171101_week.csv": 3, "VED_171108_week.csv": 2, "VED_171115_week.csv": 1}
# A matches (3 = 3); B lost a row (1 vs 2); C never reached bronze; D has no raw file.
BRONZE_WEEKS = [WEEK_A] * 3 + [WEEK_B] * 1 + [WEEK_D] * 2

EXPECTED_MISMATCHES = [
    (WEEK_B, 2, 1, -1),
    (WEEK_C, 1, None, None),
    (WEEK_D, None, 2, None),
]


def _register_synthetic_views(spark, raw_counts, bronze_weeks):
    reconcile.register_raw_counts_view(spark, raw_counts)
    rows = [(week, "synthetic.csv") for week in bronze_weeks]
    bronze = spark.createDataFrame(rows, "week DATE, source_file STRING")
    bronze.createOrReplaceTempView("bronze_signals")


def test_output_columns(spark):
    _register_synthetic_views(spark, RAW_COUNTS, BRONZE_WEEKS)
    result = reconcile.bronze_vs_raw(spark)
    assert result.columns == ["week", "raw_rows", "bronze_rows", "diff"]


def test_finds_exactly_the_mismatched_weeks(spark):
    _register_synthetic_views(spark, RAW_COUNTS, BRONZE_WEEKS)
    rows = [tuple(row) for row in reconcile.bronze_vs_raw(spark).collect()]
    assert rows == EXPECTED_MISMATCHES


def test_matching_layers_return_nothing(spark):
    _register_synthetic_views(spark, {"VED_171101_week.csv": 3}, [WEEK_A] * 3)
    assert reconcile.bronze_vs_raw(spark).collect() == []


def test_real_bronze_reconciles_with_raw_files(spark):
    if not config.BRONZE_SIGNALS.exists():
        pytest.skip("bronze not built yet: run the ingest first")
    reconcile.register_views(spark)
    mismatches = reconcile.bronze_vs_raw(spark).collect()
    assert mismatches == [], mismatches
