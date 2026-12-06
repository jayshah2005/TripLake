"""time_best_of() and BENCHMARK_QUERIES in triplake/benchmark.py."""

import time
from datetime import date

import pytest

from triplake import benchmark

pytestmark = pytest.mark.bronze

QUERY_WEEK = date.fromisoformat(benchmark.QUERY_WEEK)
OTHER_WEEK = date(2017, 11, 1)

# 4 rows; one speed is NULL. COUNT(*) = 4, AVG ignores the NULL: (10 + 30 + 50) / 3 = 30.0,
# and the max inside QUERY_WEEK is 30 (the 50 is in a different week).
SIGNALS = [(QUERY_WEEK, 10.0), (QUERY_WEEK, 30.0), (OTHER_WEEK, 50.0), (OTHER_WEEK, None)]
EXPECTED_ANSWERS = {"count_rows": 4, "avg_speed": 30.0, "week_max_speed": 30.0}


def test_time_best_of_returns_the_fastest_run():
    sleeps = iter([0.05, 0.01, 0.03])
    calls = []

    def run():
        calls.append(1)
        time.sleep(next(sleeps))

    fastest = benchmark.time_best_of(run, repeats=3)
    assert len(calls) == 3, "run() must be called exactly `repeats` times"
    assert 0.01 <= fastest < 0.03, f"expected the fastest run (~0.01 s), got {fastest:.3f} s"


def test_all_three_queries_written():
    assert set(benchmark.BENCHMARK_QUERIES) == set(EXPECTED_ANSWERS)


@pytest.mark.parametrize("query_name", sorted(EXPECTED_ANSWERS))
def test_query_answer(spark, query_name):
    spark.createDataFrame(SIGNALS, "week DATE, speed_kmh DOUBLE").createOrReplaceTempView("tiny")
    rows = spark.sql(benchmark.render_query(query_name, "tiny")).collect()
    assert len(rows) == 1 and len(rows[0]) == 1, "the query must return one row with one column"
    assert rows[0][0] == pytest.approx(EXPECTED_ANSWERS[query_name])
