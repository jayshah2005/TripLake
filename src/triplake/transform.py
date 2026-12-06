"""Bronze → silver signals.

    1. to_signals_base()   timestamps, one AC column, vehicle attributes
    2. add_trip_steps()    sql/spark/trip_steps.sql: per-trip window step (dt, acceleration, gaps)
    3. quality.flag()      data-quality rules: bad values nulled + flagged, originals quarantined
    4. run()               writes silver/signals and silver/quarantine, plus a summary

Silver keeps every bronze row: a reading with one bad sensor value still has a valid
speed and position, so the bad value is nulled and flagged instead of dropping the row.

    python -m triplake.transform
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import config, ingest, quality
from .spark import get_spark, run_sql_file

BASE_VIEW = "signals_base"
SILVER_SUMMARY_FILE = config.META / "silver_summary.json"

# VED times are local wall-clock times with no time zone, so they're TIMESTAMP_NTZ:
# a plain TIMESTAMP would be shifted into the reader's time zone (Spark → Python, → Postgres).
_REFERENCE_TS = f"TIMESTAMP_NTZ '{config.REFERENCE_DATE:%Y-%m-%d %H:%M:%S}'"
# day_num is the trip start in days (1.0 = REFERENCE_DATE); rounded to whole milliseconds.
_TRIP_START_MS = "CAST(ROUND((day_num - 1) * 86400000) AS BIGINT)"

# Sensor columns carried from bronze unchanged (ac_power_kw/_w are merged separately).
SENSOR_COLUMNS = [
    "lat",
    "lon",
    "speed_kmh",
    "maf_gps",
    "rpm",
    "abs_load_pct",
    "oat_c",
    "fuel_rate_lph",
    "ac_power_w",
    "heater_power_w",
    "hv_current_a",
    "hv_soc_pct",
    "hv_voltage_v",
    "stft_b1_pct",
    "stft_b2_pct",
    "ltft_b1_pct",
    "ltft_b2_pct",
]
BASE_COLUMNS = [
    "veh_id",
    "trip_id",
    "offset_ms",
    "trip_start_ts",
    "event_ts",
    "powertrain",
    "aspiration",
    *SENSOR_COLUMNS,
    "source_file",
    "week",
]


@dataclass(frozen=True)
class SilverSummary:
    bronze_rows: int
    silver_rows: int
    flagged_rows: int
    failures_by_rule: dict[str, int]


# ---- Step 1: base columns ----------------------------------------------------------


def read_vehicle_attributes(spark: SparkSession) -> DataFrame:
    """The two vehicle attributes the DQ rules need, from silver/vehicles."""
    vehicles = spark.read.parquet(str(config.SILVER_VEHICLES))
    return vehicles.select(F.col("veh_id").cast("int"), "powertrain", "aspiration")


def to_signals_base(bronze: DataFrame, vehicles: DataFrame) -> DataFrame:
    """Bronze readings with real timestamps, one AC column and vehicle attributes.

    A LEFT join, so a reading whose vehicle is missing from the spreadsheets is kept
    (with NULL attributes) rather than silently dropped.
    """
    with_attributes = bronze.join(F.broadcast(vehicles), "veh_id", "left")
    return with_attributes.withColumns(_derived_columns()).select(BASE_COLUMNS)


def _derived_columns() -> dict:
    return {
        "trip_start_ts": F.expr(f"TIMESTAMPADD(MILLISECOND, {_TRIP_START_MS}, {_REFERENCE_TS})"),
        "event_ts": F.expr(
            f"TIMESTAMPADD(MILLISECOND, {_TRIP_START_MS} + offset_ms, {_REFERENCE_TS})"
        ),
        # PHEVs log AC power in kW, everything else in W, never both on one row: one column, in W.
        "ac_power_w": F.coalesce("ac_power_w", F.col("ac_power_kw") * 1000),
    }


# ---- Step 2: the per-trip window step ---------------------------------------------------


def add_trip_steps(
    spark: SparkSession, base: DataFrame, max_gap_s: float = config.MAX_INTEGRATION_GAP_S
) -> DataFrame:
    """Run sql/spark/trip_steps.sql over `base`; the thresholds are bound as SQL parameters."""
    base.createOrReplaceTempView(BASE_VIEW)
    args = {
        "max_gap_s": max_gap_s,
        "accel_lookback_min_ms": config.ACCEL_LOOKBACK_MIN_MS,
        "accel_lookback_max_ms": config.ACCEL_LOOKBACK_MAX_MS,
    }
    return run_sql_file(spark, "trip_steps.sql", args=args)


# ---- Steps 3-4: data quality + write -------------------------------------------------


def build_flagged(spark: SparkSession) -> DataFrame:
    """Every bronze reading with its trip steps and `dq_flags` (original values intact)."""
    base = to_signals_base(ingest.read_bronze(spark), read_vehicle_attributes(spark))
    return quality.flag(add_trip_steps(spark, base))


def run(spark: SparkSession) -> SilverSummary:
    # Silver and quarantine both come from `flagged`; persisting it means the window
    # step runs once instead of once per output.
    flagged = build_flagged(spark).persist(StorageLevel.DISK_ONLY)
    _write_by_week(quality.to_silver(flagged), config.SILVER_SIGNALS)
    quality.to_quarantine(flagged).coalesce(1).write.mode("overwrite").parquet(
        str(config.SILVER_QUARANTINE)
    )
    flagged.unpersist()
    summary = _summarize(spark)
    SILVER_SUMMARY_FILE.write_text(json.dumps(asdict(summary), indent=1))
    return summary


def _write_by_week(signals: DataFrame, path) -> None:
    # One task per week, so each week folder gets one file (same layout as bronze).
    signals.repartition("week").write.mode("overwrite").partitionBy("week").parquet(str(path))


def _summarize(spark: SparkSession) -> SilverSummary:
    silver = read_silver(spark)
    return SilverSummary(
        bronze_rows=ingest.read_bronze(spark).count(),
        silver_rows=silver.count(),
        flagged_rows=silver.where(F.size("dq_flags") > 0).count(),
        failures_by_rule=quality.failures_by_rule(read_quarantine(spark)),
    )


def read_silver(spark: SparkSession) -> DataFrame:
    return spark.read.parquet(str(config.SILVER_SIGNALS))


def read_quarantine(spark: SparkSession) -> DataFrame:
    return spark.read.parquet(str(config.SILVER_QUARANTINE))


if __name__ == "__main__":
    print(run(get_spark()))
