"""CSV vs Parquet: how much does the storage format matter?

Runs the same three Spark SQL queries against the raw CSVs (lake/landing/csv) and
against bronze Parquet (lake/bronze/signals), and prints a timing table.

    python -m triplake.benchmark                           # timing table
    python -m triplake.benchmark --explain week_max_speed  # Spark's physical plan, both formats

Results and their explanation: report/report.pdf, section 3.1.
"""

from __future__ import annotations

import argparse
import time
from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import SparkSession

from . import config, ingest
from .spark import get_spark

QUERY_WEEK = "2017-12-13"  # the biggest week: 670,084 rows
TABLE_FOR_FORMAT = {"csv": "signals_csv", "parquet": "signals_parquet"}

# Each query returns one row with one column. render_query() fills in {table} and {week}.
# Each one exercises a different way Parquet avoids reading data:
#   count_rows      COUNT(*) counts every row, NULL speeds included: answered from file metadata
#   avg_speed       AVG over a single column: column pruning
#   week_max_speed  filter on the partition column `week` (a DATE literal): partition pruning
BENCHMARK_QUERIES: dict[str, str] = {
    "count_rows": "SELECT COUNT(*) FROM {table}",
    "avg_speed": "SELECT AVG(speed_kmh) FROM {table}",
    "week_max_speed": "SELECT MAX(speed_kmh) FROM {table} WHERE week = DATE '{week}'",
}


def time_best_of(run: Callable[[], object], repeats: int = 3) -> float:
    """Call run() `repeats` times and return the fastest wall-clock time, in seconds.

    Uses time.perf_counter(), a monotonic high-resolution clock, and reports the minimum
    because background noise can only add time to a run.
    """
    if repeats <= 0:
        raise ValueError("repeats must be >= 1")

    best_seconds = float("inf")
    for _ in range(repeats):
        start = time.perf_counter()
        run()
        elapsed = time.perf_counter() - start
        if elapsed < best_seconds:
            best_seconds = elapsed

    return best_seconds


# ---- Running the benchmark ------------------------------------------------------------


@dataclass(frozen=True)
class Timing:
    query: str
    file_format: str
    seconds: float


def register_format_views(spark: SparkSession) -> None:
    """Same data, two formats. The CSV view gets `week` from the file name, like bronze.

    extract() unpacks any landing CSVs that are missing (they aren't committed).
    """
    landing_csvs = ingest.extract(config.MAX_WEEKS)
    ingest.read_raw_csv(spark, landing_csvs).createOrReplaceTempView("signals_csv")
    ingest.read_bronze(spark).createOrReplaceTempView("signals_parquet")


def render_query(query_name: str, table: str) -> str:
    return BENCHMARK_QUERIES[query_name].format(table=table, week=QUERY_WEEK)


def time_query(spark: SparkSession, query_name: str, file_format: str, repeats: int) -> Timing:
    sql = render_query(query_name, TABLE_FOR_FORMAT[file_format])
    seconds = time_best_of(lambda: spark.sql(sql).collect(), repeats)
    return Timing(query_name, file_format, seconds)


def compare_formats(spark: SparkSession, repeats: int = 2) -> list[Timing]:
    return [
        time_query(spark, query_name, file_format, repeats)
        for query_name in BENCHMARK_QUERIES
        for file_format in TABLE_FOR_FORMAT
    ]


def to_markdown(timings: list[Timing]) -> str:
    seconds = {(timing.query, timing.file_format): timing.seconds for timing in timings}
    lines = ["| query | CSV (s) | Parquet (s) | speed-up |", "|---|---|---|---|"]
    for query_name in BENCHMARK_QUERIES:
        csv_s, parquet_s = seconds[query_name, "csv"], seconds[query_name, "parquet"]
        lines.append(f"| {query_name} | {csv_s:.2f} | {parquet_s:.2f} | {csv_s / parquet_s:.0f}× |")
    return "\n".join(lines)


def explain(spark: SparkSession, query_name: str) -> None:
    for file_format, table in TABLE_FOR_FORMAT.items():
        print(f"\n===== {query_name} on {file_format} =====")
        spark.sql(render_query(query_name, table)).explain(mode="formatted")


def main() -> None:
    parser = argparse.ArgumentParser(description="CSV vs Parquet benchmark")
    parser.add_argument("--explain", metavar="QUERY", help="print the plan instead of timing")
    args = parser.parse_args()
    if args.explain and args.explain not in BENCHMARK_QUERIES:
        known = ", ".join(BENCHMARK_QUERIES) or "none"
        parser.error(f"unknown query {args.explain!r}. Known queries: {known}")
    spark = get_spark()
    register_format_views(spark)
    if args.explain:
        explain(spark, args.explain)
        return
    print(to_markdown(compare_formats(spark)))


if __name__ == "__main__":
    main()
