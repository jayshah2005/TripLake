"""The silver base step (transform.to_signals_base) and the DQ framework (quality.py).

The window step and the rules themselves are tested in test_trip_steps.py and
test_quality_rules.py.
"""

from datetime import date, datetime

import pytest
from pyspark.sql import Row
from pyspark.sql import types as T

from triplake import ingest, quality, transform

pytestmark = pytest.mark.silver

WEEK = date(2017, 11, 1)


def _bronze_rows(spark, rows):
    """Bronze-shaped DataFrame: every bronze column NULL except the ones given."""
    columns = [field.name for field in ingest.BRONZE_SCHEMA] + ["source_file", "week"]
    full_rows = [Row(**{column: row.get(column) for column in columns}) for row in rows]
    lineage = [T.StructField("source_file", T.StringType()), T.StructField("week", T.DateType())]
    schema = T.StructType(ingest.BRONZE_SCHEMA.fields + lineage)  # .add() would mutate the original
    return spark.createDataFrame(full_rows, schema)


def _vehicles(spark):
    return spark.createDataFrame(
        [(1, "ICE", "TURBO"), (2, "PHEV", "NATURAL")],
        "veh_id INT, powertrain STRING, aspiration STRING",
    )


def test_timestamps_come_from_day_num_and_offset(spark):
    # day_num 2.25 = 2017-11-02 06:00 (1.0 is 2017-11-01 00:00); offset 1.5 s later.
    bronze = _bronze_rows(
        spark, [dict(veh_id=1, trip_id=7, day_num=2.25, offset_ms=1500, week=WEEK)]
    )
    row = transform.to_signals_base(bronze, _vehicles(spark)).first()
    assert row.trip_start_ts == datetime(2017, 11, 2, 6, 0, 0)
    assert row.event_ts == datetime(2017, 11, 2, 6, 0, 1, 500000)


def test_ac_power_is_merged_into_watts(spark):
    bronze = _bronze_rows(
        spark,
        [
            dict(veh_id=2, trip_id=1, day_num=1.0, offset_ms=0, ac_power_kw=1.5, week=WEEK),
            dict(veh_id=2, trip_id=1, day_num=1.0, offset_ms=100, ac_power_w=800.0, week=WEEK),
            dict(veh_id=2, trip_id=1, day_num=1.0, offset_ms=200, week=WEEK),
        ],
    )
    base = transform.to_signals_base(bronze, _vehicles(spark)).orderBy("offset_ms")
    assert [row.ac_power_w for row in base.collect()] == [1500.0, 800.0, None]
    assert "ac_power_kw" not in base.columns


def test_vehicle_attributes_joined_and_unknown_vehicles_kept(spark):
    bronze = _bronze_rows(
        spark,
        [
            dict(veh_id=1, trip_id=1, day_num=1.0, offset_ms=0, week=WEEK),
            dict(veh_id=99, trip_id=1, day_num=1.0, offset_ms=0, week=WEEK),  # not in vehicles
        ],
    )
    base = transform.to_signals_base(bronze, _vehicles(spark)).orderBy("veh_id")
    rows = [(row.veh_id, row.powertrain, row.aspiration) for row in base.collect()]
    assert rows == [(1, "ICE", "TURBO"), (99, None, None)]
    assert base.columns == transform.BASE_COLUMNS


# ---- DQ framework (with stand-in rules, independent of the real ones) ---------------

TOO_FAST = quality.DqRule("too_fast", violation="speed_kmh > 200", nulls=("speed_kmh",))
BAD_RPM = quality.DqRule("bad_rpm", violation="rpm < 0", nulls=("rpm", "speed_kmh"))
RULES = (TOO_FAST, BAD_RPM)


def _readings(spark):
    return spark.createDataFrame(
        [(1, 50.0, 900.0), (2, 250.0, 900.0), (3, 250.0, -1.0), (4, None, None)],
        "id INT, speed_kmh DOUBLE, rpm DOUBLE",
    )


def test_flag_lists_failed_rules_and_null_input_passes(spark):
    flagged = quality.flag(_readings(spark), RULES).orderBy("id")
    assert [row.dq_flags for row in flagged.collect()] == [
        [],
        ["too_fast"],
        ["too_fast", "bad_rpm"],
        [],
    ]


def test_silver_nulls_only_failed_columns_and_keeps_every_row(spark):
    silver = quality.to_silver(quality.flag(_readings(spark), RULES), RULES).orderBy("id")
    rows = [(row.id, row.speed_kmh, row.rpm) for row in silver.collect()]
    assert rows == [(1, 50.0, 900.0), (2, None, 900.0), (3, None, None), (4, None, None)]


def test_quarantine_keeps_original_values_one_row_per_failure(spark):
    quarantine = quality.to_quarantine(quality.flag(_readings(spark), RULES))
    rows = sorted((row.id, row.dq_rule, row.speed_kmh, row.rpm) for row in quarantine.collect())
    assert rows == [
        (2, "too_fast", 250.0, 900.0),
        (3, "bad_rpm", 250.0, -1.0),
        (3, "too_fast", 250.0, -1.0),
    ]
    assert quality.failures_by_rule(quarantine) == {"bad_rpm": 1, "too_fast": 2}
