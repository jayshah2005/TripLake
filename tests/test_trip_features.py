"""The trip aggregation in sql/spark/trip_features.sql.

Two hand-calculated trips (an ICE car and an EV with the SAME trip_id), then one real week.
"""

from datetime import date, datetime, timedelta

import pytest
from pyspark.sql import functions as F
from pyspark.sql import types as T

from triplake import config, features, transform

pytestmark = pytest.mark.gold

READINGS_SCHEMA = (
    "veh_id INT, trip_id INT, powertrain STRING, week DATE, offset_ms BIGINT,"
    " event_ts TIMESTAMP_NTZ, dt_s DOUBLE, is_gap BOOLEAN, speed_kmh DOUBLE, rpm DOUBLE,"
    " maf_gps DOUBLE, hv_voltage_v DOUBLE, hv_current_a DOUBLE, hv_soc_pct DOUBLE,"
    " harsh_type STRING, harsh_event_no INT, dq_flags ARRAY<STRING>"
)

# Trip A: vehicle 1, ICE. Idles, accelerates hard, a 12 s logger gap, brakes hard, idles.
# (offset_ms, speed_kmh, rpm, maf_gps, harsh_type, harsh_event_no, dq_flags)
ICE_TRIP = [
    (0, 0.0, 800.0, 2.0, None, None, []),
    (1_000, 0.0, 800.0, 2.0, None, None, []),
    (2_000, 36.0, 1500.0, 6.0, "accel", 1, []),
    (3_000, 72.0, 2000.0, 10.0, "accel", 1, ["engine_load_out_of_range"]),
    (15_000, 72.0, 2000.0, 10.0, None, None, []),  # 12 s after the last one: a gap
    (16_000, 36.0, 1200.0, 4.0, "brake", 2, []),
    (17_000, 0.0, 800.0, 2.0, "brake", 2, []),
    (18_000, 0.0, 800.0, 2.0, None, None, []),
]
# Trip B: vehicle 2, EV, trip_id 1 again. 350 V; current < 0 = discharging, > 0 = regen.
# (offset_ms, speed_kmh, hv_current_a, hv_soc_pct, dq_flags)
EV_TRIP = [
    (0, 0.0, -100.0, None, ["soc_jump"]),  # SOC nulled by a DQ rule
    (1_000, 18.0, -100.0, 80.0, []),
    (2_000, 36.0, -200.0, 79.9, []),
    (3_000, 36.0, 100.0, None, []),
]
ICE_START = datetime(2018, 1, 15, 8, 0)
EV_START = datetime(2018, 7, 1, 12, 0)

FUEL_DIVISOR = config.STOICHIOMETRIC_AIR_FUEL_RATIO * config.GASOLINE_DENSITY_G_PER_L
EXPECTED = {
    (1, 1): dict(
        powertrain="ICE",
        start_ts=ICE_START,
        end_ts=ICE_START + timedelta(seconds=18),
        duration_s=18.0,
        readings=8,
        # trapezoid steps (km/h·s): 0 + 18 + 54 + [gap skipped] + 54 + 18 + 0 = 144
        distance_km=144 / 3600,
        max_speed_kmh=72.0,
        idle_s=3.0,  # the readings at 1 s, 17 s and 18 s (speed 0, engine running)
        fuel_l=26 / FUEL_DIVISOR,  # MAF steps (g): 2 + 4 + 8 + [gap] + 7 + 3 + 2 = 26
        energy_kwh=None,
        harsh_brakes=1,
        harsh_accels=1,
        soc_start_pct=None,
        soc_end_pct=None,
        dq_flagged_readings=1,
    ),
    (2, 1): dict(
        powertrain="EV",
        start_ts=EV_START,
        end_ts=EV_START + timedelta(seconds=3),
        duration_s=3.0,
        readings=4,
        distance_km=72 / 3600,  # 9 + 27 + 36
        max_speed_kmh=36.0,
        idle_s=0.0,  # no RPM on an EV: never "idling"
        fuel_l=None,
        # power (W): -35,000, -35,000, -70,000, +35,000 → steps -35,000 - 52,500 - 17,500
        energy_kwh=105_000 / 3_600_000,
        harsh_brakes=0,
        harsh_accels=0,
        soc_start_pct=80.0,  # the first reading's SOC is NULL: first one that HAS a value
        soc_end_pct=79.9,
        dq_flagged_readings=1,
    ),
}

OUTPUT_TYPES = [
    ("veh_id", T.IntegerType()),
    ("trip_id", T.IntegerType()),
    ("powertrain", T.StringType()),
    ("week", T.DateType()),
    ("start_ts", T.TimestampNTZType()),
    ("end_ts", T.TimestampNTZType()),
    ("duration_s", T.DoubleType()),
    ("readings", T.LongType()),
    ("distance_km", T.DoubleType()),
    ("max_speed_kmh", T.DoubleType()),
    ("idle_s", T.DoubleType()),
    ("fuel_l", T.DoubleType()),
    ("energy_kwh", T.DoubleType()),
    ("harsh_brakes", T.LongType()),
    ("harsh_accels", T.LongType()),
    ("soc_start_pct", T.DoubleType()),
    ("soc_end_pct", T.DoubleType()),
    ("dq_flagged_readings", T.LongType()),
]


def _readings(spark):
    rows = []
    previous = None
    for offset, speed, rpm, maf, harsh, event_no, flags in ICE_TRIP:
        dt_s = None if previous is None else (offset - previous) / 1000
        rows.append(
            (1, 1, "ICE", date(2018, 1, 10), offset, ICE_START + timedelta(milliseconds=offset),
             dt_s, (dt_s or 0) > config.MAX_INTEGRATION_GAP_S, speed, rpm, maf,
             None, None, None, harsh, event_no, flags)
        )  # fmt: skip
        previous = offset
    previous = None
    for offset, speed, current, soc, flags in EV_TRIP:
        dt_s = None if previous is None else (offset - previous) / 1000
        rows.append(
            (2, 1, "EV", date(2018, 6, 27), offset, EV_START + timedelta(milliseconds=offset),
             dt_s, False, speed, None, None, 350.0, current, soc, None, None, flags)
        )  # fmt: skip
        previous = offset
    return spark.createDataFrame(rows, READINGS_SCHEMA)


def test_one_row_per_trip_with_the_specified_columns(spark):
    trips = features.aggregate_trips(spark, _readings(spark))
    assert [(field.name, field.dataType) for field in trips.schema] == OUTPUT_TYPES
    assert trips.count() == 2


@pytest.mark.parametrize("trip", list(EXPECTED), ids=["ICE trip", "EV trip"])
def test_trip_values(spark, trip):
    rows = features.aggregate_trips(spark, _readings(spark)).collect()
    actual = next(row.asDict() for row in rows if (row.veh_id, row.trip_id) == trip)
    for column, expected in EXPECTED[trip].items():
        if isinstance(expected, float):
            expected = pytest.approx(expected)
        assert actual[column] == expected, column


def test_real_week_one_row_per_trip_and_events_add_up(spark):
    if not config.SILVER_SIGNALS.exists():
        pytest.skip("silver not built yet")
    week = transform.read_silver(spark).where(F.col("week") == date(2017, 11, 1))
    readings = features.add_harsh_events(spark, week)
    trips = features.aggregate_trips(spark, readings)
    totals = trips.agg(
        F.count("*").alias("trips"),
        F.sum(F.col("harsh_brakes") + F.col("harsh_accels")).alias("harsh"),
        F.sum("readings").alias("readings"),
        F.min("distance_km").alias("min_distance"),
    ).first()
    assert totals.trips == week.select("veh_id", "trip_id").distinct().count()
    assert totals.readings == week.count()
    assert totals.harsh == features.trip_events(spark, readings).count()
    assert totals.min_distance >= 0


def test_idle_time_skips_logger_gaps(spark):
    # Idling (speed 0, engine running) before and after a 20 s logger gap. The step that
    # spans the gap says nothing about those 20 s, so only the 1 s after it counts.
    start = datetime(2018, 2, 1, 7, 0)
    rows = [
        (3, 1, "ICE", date(2018, 1, 31), offset, start + timedelta(milliseconds=offset),
         dt_s, is_gap, 0.0, 800.0, 2.0, None, None, None, None, None, [])
        for offset, dt_s, is_gap in [(0, None, False), (20_000, 20.0, True), (21_000, 1.0, False)]
    ]  # fmt: skip
    trip = features.aggregate_trips(spark, spark.createDataFrame(rows, READINGS_SCHEMA)).first()
    assert trip.idle_s == pytest.approx(1.0)
    assert trip.duration_s == pytest.approx(21.0)
