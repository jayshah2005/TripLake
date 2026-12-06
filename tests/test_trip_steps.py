"""The per-trip window step in sql/spark/trip_steps.sql.

The synthetic tests use two short trips with hand-calculated answers. The last test runs
the query over one real week of bronze.
"""

from datetime import date

import pytest
from pyspark.sql import functions as F
from pyspark.sql import types as T

from triplake import config, ingest, transform

pytestmark = pytest.mark.silver

NEW_COLUMNS = ["dt_s", "accel_ms2", "soc_change_pct", "is_gap"]

# (veh_id, trip_id, offset_ms, speed_kmh, hv_soc_pct, note)
# Vehicle 1 / trip 1: 36 km/h = 10 m/s, so +36 km/h in 1 s = +10 m/s².
# Vehicle 2 / trip 1 has the SAME trip_id: it's a different trip (PARTITION BY both keys).
# Rows are deliberately shuffled: the window's ORDER BY must put them in order.
READINGS = [
    (1, 1, 14_000, 72.0, 70.0, "after a 12 s gap"),
    (2, 1, 500, 18.0, None, "speed repeated (sample-and-hold)"),
    (1, 1, 0, 0.0, 50.0, "trip start"),
    (1, 1, 2_000, 72.0, 48.0, ""),
    (2, 1, 0, 18.0, None, "trip start"),
    (1, 1, 15_000, None, 70.0, "speed missing"),
    (1, 1, 1_000, 36.0, 50.0, ""),
    (1, 1, 2_500, 72.0, 48.0, "speed repeated: carries the last update's value"),
    (2, 1, 1_200, 0.0, None, "speed updated: stopped"),
    # Vehicle 3: the speed signal stalls at 6 km/h, then jumps to 26 km/h.
    (3, 1, 0, 6.0, None, "trip start"),
    (3, 1, 1_000, 6.0, None, "repeated"),
    (3, 1, 2_000, 6.0, None, "repeated"),
    (3, 1, 3_000, 6.0, None, "unchanged for 3 s: constant speed"),
    (3, 1, 3_400, 26.0, None, "jump after the stall"),
]

# (veh_id, trip_id, offset_ms) -> (dt_s, accel_ms2, soc_change_pct, is_gap)
# accel_ms2 is measured between real speed updates 1-3 s apart (sample-and-hold, see the SQL)
EXPECTED = {
    (1, 1, 0): (None, None, None, False),
    (1, 1, 1_000): (1.0, 10.0, 0.0, False),
    (1, 1, 2_000): (1.0, 10.0, -2.0, False),
    (1, 1, 2_500): (0.5, 10.0, 0.0, False),  # held row: same value as the update at 2,000
    (1, 1, 14_000): (11.5, None, 22.0, True),  # after a logger gap: unknown
    (1, 1, 15_000): (1.0, None, 0.0, False),  # speed missing
    (2, 1, 0): (None, None, None, False),
    (2, 1, 500): (0.5, None, None, False),  # held copy of the first update: nothing to compare
    # vs the update at 0, not the copy at 500: 18 km/h = 5 m/s lost in 1.2 s, not in 0.7 s
    (2, 1, 1_200): (0.7, -5 / 1.2, None, False),
    (3, 1, 0): (None, None, None, False),
    (3, 1, 1_000): (1.0, None, None, False),
    (3, 1, 2_000): (1.0, None, None, False),
    (3, 1, 3_000): (1.0, 0.0, None, False),
    # the last real update was 3.4 s ago: when the 20 km/h were gained is unknown. The old
    # method divided by 0.4 s here (+13.9 m/s²), the one before it by 1.4 s (+4.0 m/s²).
    (3, 1, 3_400): (0.4, None, None, False),
}


def _base(spark):
    schema = (
        "veh_id INT, trip_id INT, offset_ms BIGINT, speed_kmh DOUBLE, hv_soc_pct DOUBLE,"
        " note STRING"
    )
    return spark.createDataFrame(READINGS, schema)


def _steps_by_key(steps):
    rows = steps.collect()
    return {(r.veh_id, r.trip_id, r.offset_ms): tuple(r[c] for c in NEW_COLUMNS) for r in rows}


def test_input_columns_kept_and_new_columns_typed(spark):
    steps = transform.add_trip_steps(spark, _base(spark))
    assert steps.columns == _base(spark).columns + NEW_COLUMNS
    types = {field.name: field.dataType for field in steps.schema}
    assert [types[c] for c in NEW_COLUMNS] == [T.DoubleType()] * 3 + [T.BooleanType()]


def test_step_values(spark):
    actual = _steps_by_key(transform.add_trip_steps(spark, _base(spark)))
    assert actual.keys() == EXPECTED.keys(), "every input row must come back exactly once"
    for key, expected in EXPECTED.items():
        assert actual[key] == pytest.approx(expected), f"reading {key}"


def test_gap_threshold_is_the_parameter_not_a_typed_number(spark):
    steps = transform.add_trip_steps(spark, _base(spark), max_gap_s=20.0)
    assert steps.where("is_gap").count() == 0


def test_real_week_keeps_every_row_and_time_moves_forward(spark):
    if not config.BRONZE_SIGNALS.exists():
        pytest.skip("bronze not built yet")
    week = ingest.read_bronze(spark).where(F.col("week") == date(2017, 11, 1))
    base = transform.to_signals_base(week, transform.read_vehicle_attributes(spark))
    steps = transform.add_trip_steps(spark, base)
    summary = steps.agg(
        F.count("*").alias("rows"),
        F.count("dt_s").alias("steps"),
        F.min("dt_s").alias("min_dt"),
        F.count_distinct("veh_id", "trip_id").alias("trips"),
    ).first()
    assert summary.rows == week.count()
    assert summary.steps == summary.rows - summary.trips, "exactly one NULL dt_s per trip"
    assert summary.min_dt > 0
