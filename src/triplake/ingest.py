"""Raw → Bronze.

1. Extract the weekly CSVs from the two 7z archives into lake/landing/csv
   (and count raw data rows on the way — the first reconciliation number).
2. Read the CSVs with Spark using an explicit schema, sanitise column names,
   tag each row with its source week, and write Parquet partitioned by week.

Bronze keeps every value exactly as delivered: no filtering, no fixing.
"""

from __future__ import annotations

import json
import re
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import NamedTuple

import py7zr
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from . import config

# Raw header -> snake_case bronze name. Order matches the CSV files.
RAW_COLUMNS: list[tuple[str, str, T.DataType]] = [
    ("DayNum", "day_num", T.DoubleType()),
    ("VehId", "veh_id", T.IntegerType()),
    ("Trip", "trip_id", T.IntegerType()),
    ("Timestamp(ms)", "offset_ms", T.LongType()),
    ("Latitude[deg]", "lat", T.DoubleType()),
    ("Longitude[deg]", "lon", T.DoubleType()),
    ("Vehicle Speed[km/h]", "speed_kmh", T.DoubleType()),
    ("MAF[g/sec]", "maf_gps", T.DoubleType()),
    ("Engine RPM[RPM]", "rpm", T.DoubleType()),
    ("Absolute Load[%]", "abs_load_pct", T.DoubleType()),
    ("OAT[DegC]", "oat_c", T.DoubleType()),
    ("Fuel Rate[L/hr]", "fuel_rate_lph", T.DoubleType()),
    ("Air Conditioning Power[kW]", "ac_power_kw", T.DoubleType()),
    ("Air Conditioning Power[Watts]", "ac_power_w", T.DoubleType()),
    ("Heater Power[Watts]", "heater_power_w", T.DoubleType()),
    ("HV Battery Current[A]", "hv_current_a", T.DoubleType()),
    ("HV Battery SOC[%]", "hv_soc_pct", T.DoubleType()),
    ("HV Battery Voltage[V]", "hv_voltage_v", T.DoubleType()),
    ("Short Term Fuel Trim Bank 1[%]", "stft_b1_pct", T.DoubleType()),
    ("Short Term Fuel Trim Bank 2[%]", "stft_b2_pct", T.DoubleType()),
    ("Long Term Fuel Trim Bank 1[%]", "ltft_b1_pct", T.DoubleType()),
    ("Long Term Fuel Trim Bank 2[%]", "ltft_b2_pct", T.DoubleType()),
]
RAW_HEADER = [raw_name for raw_name, _, _ in RAW_COLUMNS]
BRONZE_SCHEMA = T.StructType([T.StructField(name, dtype, True) for _, name, dtype in RAW_COLUMNS])

# The VED CSVs write every missing sensor value as the text "NaN" (never an empty field).
# Spark would parse it as the float NaN, which poisons AVG and wins every MAX, so it's
# read as SQL NULL instead. That's a representation choice, not a fix: real outliers
# (e.g. a 543% engine load) still land in bronze unchanged.
MISSING_VALUE_MARKER = "NaN"

# 'VED_171101_week.csv': the 6 digits are the week's start date as yymmdd.
WEEKLY_CSV_PATTERN = r"VED_(\d{6})_week\.csv"
WEEKLY_CSV_RE = re.compile(WEEKLY_CSV_PATTERN + "$")

RAW_COUNTS_CACHE = config.META / "raw_counts.json"
INGEST_SUMMARY_FILE = config.META / "ingest_summary.json"


class ArchiveMember(NamedTuple):
    archive: Path
    csv_name: str


@dataclass(frozen=True)
class IngestSummary:
    files: int
    raw_rows: int
    bronze_rows: int


def week_of(csv_name: str) -> str:
    """'VED_171101_week.csv' -> '2017-11-01'."""
    match = WEEKLY_CSV_RE.search(csv_name)
    if not match:
        raise ValueError(f"not a VED weekly file: {csv_name}")
    return datetime.strptime(match.group(1), "%y%m%d").date().isoformat()


# ---- Step 1: extract + count ----------------------------------------------------


def list_archive_members() -> list[ArchiveMember]:
    """Every weekly CSV inside the 7z archives, in week order."""
    members = []
    for archive in config.DYNAMIC_ARCHIVES:
        members += [ArchiveMember(archive, name) for name in _weekly_csvs_in(archive)]
    return sorted(members, key=lambda member: week_of(member.csv_name))


def _weekly_csvs_in(archive: Path) -> list[str]:
    with py7zr.SevenZipFile(archive, "r") as zipped:
        return [name for name in zipped.getnames() if WEEKLY_CSV_RE.search(name)]


def extract(max_weeks: int | None = None) -> list[Path]:
    """Extract the weekly CSVs into landing/ and return their paths in week order.

    Idempotent: files already in landing/ are skipped, so re-running does no extra work.
    """
    config.ensure_dirs()
    members = list_archive_members()[:max_weeks]  # [:None] keeps every week
    missing = [member for member in members if not _landing_path(member).exists()]
    for archive, csv_names in _group_by_archive(missing).items():
        print(f"extracting {len(csv_names)} files from {archive.name} …")
        _extract_files(archive, csv_names)
    return [_landing_path(member) for member in members]


def _landing_path(member: ArchiveMember) -> Path:
    return config.LANDING / member.csv_name


def _group_by_archive(members: list[ArchiveMember]) -> dict[Path, list[str]]:
    csv_names_by_archive: dict[Path, list[str]] = defaultdict(list)
    for member in members:
        csv_names_by_archive[member.archive].append(member.csv_name)
    return csv_names_by_archive


def _extract_files(archive: Path, csv_names: list[str]) -> None:
    with py7zr.SevenZipFile(archive, "r") as zipped:
        zipped.extract(path=config.LANDING, targets=csv_names)


def count_raw_rows(csv_paths: list[Path]) -> dict[str, int]:
    """Data rows per CSV, header excluded: reconciliation number #1.

    Counting 3.0 GB is slow, so counts are cached in _meta/raw_counts.json and
    recounted only when a file's size changes.
    """
    cache = _read_counts_cache()
    for csv_path in csv_paths:
        size_bytes = csv_path.stat().st_size
        if cache.get(csv_path.name, {}).get("size_bytes") == size_bytes:
            continue
        cache[csv_path.name] = {"size_bytes": size_bytes, "rows": _count_data_rows(csv_path)}
    RAW_COUNTS_CACHE.write_text(json.dumps(cache, indent=1))
    return {csv_path.name: cache[csv_path.name]["rows"] for csv_path in csv_paths}


def _read_counts_cache() -> dict:
    if not RAW_COUNTS_CACHE.exists():
        return {}
    return json.loads(RAW_COUNTS_CACHE.read_text())


def _count_data_rows(csv_path: Path) -> int:
    """Count non-blank lines after the header. Fails loudly if the header has drifted."""
    with open(csv_path, "rb") as csv_file:
        header = csv_file.readline().decode().strip().split(",")
        if header != RAW_HEADER:
            raise ValueError(f"{csv_path.name}: unexpected header {header}")
        return sum(1 for line in csv_file if line.strip())


# ---- Step 2: CSV → bronze Parquet ------------------------------------------------


def read_raw_csv(spark: SparkSession, csv_paths: list[Path | str]) -> DataFrame:
    """Read raw weekly CSVs (any subset) with the bronze schema, plus lineage columns."""
    signals = spark.read.csv(
        [str(path) for path in csv_paths],
        header=True,
        schema=BRONZE_SCHEMA,
        nullValue=MISSING_VALUE_MARKER,
        mode="PERMISSIVE",
    )
    return signals.withColumns(_lineage_columns())


def _lineage_columns() -> dict:
    """Which file each row came from, the week it belongs to, and when we ingested it."""
    file_path = F.input_file_name()
    week_yymmdd = F.regexp_extract(file_path, WEEKLY_CSV_PATTERN, 1)
    return {
        "source_file": F.regexp_extract(file_path, f"({WEEKLY_CSV_PATTERN})", 1),
        "week": F.to_date(week_yymmdd, "yyMMdd"),
        "ingested_at": F.current_timestamp(),
    }


def to_bronze(spark: SparkSession, csv_paths: list[Path]) -> DataFrame:
    """Write the CSVs as Parquet partitioned by week, then return the bronze table."""
    signals = read_raw_csv(spark, csv_paths)
    # repartition first so each week is written by one task: few big files, not many small ones.
    weekly = signals.repartition("week").write.mode("overwrite").partitionBy("week")
    weekly.parquet(str(config.BRONZE_SIGNALS))
    return read_bronze(spark)


def read_bronze(spark: SparkSession) -> DataFrame:
    """The bronze signals table (lazy: only records where the files are)."""
    return spark.read.parquet(str(config.BRONZE_SIGNALS))


def run(spark: SparkSession, max_weeks: int | None = config.MAX_WEEKS) -> IngestSummary:
    csv_paths = extract(max_weeks)
    raw_counts = count_raw_rows(csv_paths)
    bronze = to_bronze(spark, csv_paths)
    weeks_written = [week_of(path.name) for path in csv_paths]
    summary = IngestSummary(
        files=len(csv_paths),
        raw_rows=sum(raw_counts.values()),
        bronze_rows=_count_rows_in_weeks(bronze, weeks_written),
    )
    INGEST_SUMMARY_FILE.write_text(json.dumps(asdict(summary), indent=1))
    return summary


def _count_rows_in_weeks(bronze: DataFrame, weeks: list[str]) -> int:
    return bronze.where(F.col("week").cast("string").isin(weeks)).count()


if __name__ == "__main__":
    from .spark import get_spark

    print(run(get_spark()))
