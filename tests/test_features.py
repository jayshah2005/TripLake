"""The gold steps (harsh events, routes, weather, trip context)."""

from datetime import date, datetime

import pytest
from pyspark.sql import Row

from triplake import config, features

pytestmark = pytest.mark.gold

# One trip's accelerations (m/s²), one reading per second, and what each reading becomes.
# (accel_ms2, harsh_type, harsh_event_no)
ACCELERATIONS = [
    (0.0, None, None),
    (-3.5, "brake", 1),
    (-4.0, "brake", 1),  # same island: still event 1
    (0.0, None, None),
    (-3.0, "brake", 2),  # exactly the threshold counts; a new island
    (2.6, "accel", 3),  # brake straight into accel: a different type starts a new event
    (2.7, "accel", 3),
    (15.0, None, None),  # beyond 1 g: a sensor glitch, not an event
    (None, None, None),
]


def _marked(spark):
    rows = [
        Row(veh_id=1, trip_id=1, offset_ms=i * 1000, accel_ms2=accel, speed_kmh=50.0 - i,
            lat=42.0 + i / 100, lon=-83.0, powertrain="ICE", week=date(2018, 1, 10),
            event_ts=datetime(2018, 1, 15, 8, 0, i))
        for i, (accel, _, _) in enumerate(ACCELERATIONS)
    ]  # fmt: skip
    # Vehicle 2's trip 1 starts with a brake: its numbering starts at 1 again.
    rows.append(Row(veh_id=2, trip_id=1, offset_ms=0, accel_ms2=-5.0, speed_kmh=30.0,
                    lat=42.0, lon=-83.0, powertrain="EV", week=date(2018, 1, 10),
                    event_ts=datetime(2018, 1, 15, 9, 0)))  # fmt: skip
    return features.add_harsh_events(spark, spark.createDataFrame(rows))


def test_harsh_readings_are_grouped_into_numbered_events(spark):
    marked = _marked(spark).orderBy("veh_id", "offset_ms").collect()
    actual = [(row.harsh_type, row.harsh_event_no) for row in marked if row.veh_id == 1]
    assert actual == [(harsh, number) for _, harsh, number in ACCELERATIONS]
    assert [(row.harsh_type, row.harsh_event_no) for row in marked if row.veh_id == 2] == [
        ("brake", 1)
    ]


def test_one_row_per_event_with_its_peak(spark):
    events = features.trip_events(spark, _marked(spark)).orderBy("veh_id", "event_no").collect()
    actual = [
        (row.veh_id, row.event_no, row.event_type, row.offset_ms, row.duration_s,
         row.peak_accel_ms2, row.speed_kmh)
        for row in events
    ]  # fmt: skip
    assert actual == [
        (1, 1, "brake", 1000, 1.0, -4.0, 49.0),
        (1, 2, "brake", 4000, 0.0, -3.0, 46.0),
        (1, 3, "accel", 5000, 1.0, 2.7, 45.0),
        (2, 1, "brake", 0, 0.0, -5.0, 30.0),
    ]


def test_route_drops_repeated_positions_and_downsamples(spark):
    positions = [(42.0, -83.0), (42.0, -83.0), (42.1, -83.1), (42.2, -83.2), (42.3, -83.3),
                 (42.4, -83.4)]  # fmt: skip
    rows = [Row(veh_id=1, trip_id=1, offset_ms=i * 1000, lat=lat, lon=lon)
            for i, (lat, lon) in enumerate(positions)]  # fmt: skip
    rows.append(Row(veh_id=2, trip_id=1, offset_ms=0, lat=42.0, lon=-83.0))  # one point: no line
    routes = features.trip_routes(spark.createDataFrame(rows), max_points=3).collect()
    # 5 distinct positions, at most 3 kept: every 3rd (1st, 4th) plus the last
    assert [(r.veh_id, r.n_points, r.route_wkt) for r in routes] == [
        (1, 3, "LINESTRING(-83.0 42.0, -83.3 42.3, -83.4 42.4)")
    ]


def test_daily_weather_is_the_median_without_sensor_extremes(spark):
    rows = [
        Row(veh_id=v, event_ts=datetime(2018, 1, 15, 8, v), oat_c=t)
        for v, t in [(1, -5.0), (2, -3.0), (3, -4.0), (4, -40.0), (5, 60.0)]
    ]
    weather = features.daily_weather(spark.createDataFrame(rows)).collect()
    assert [(w.date, w.temp_c, w.vehicles, w.readings) for w in weather] == [
        (date(2018, 1, 15), -4.0, 3, 3)
    ]


def test_trip_context_adds_temperature_and_ratios(spark):
    trips = spark.createDataFrame(
        [
            (1, datetime(2018, 1, 15, 8, 0), 20.0, 2.0, None, 1, 1, 60.0, 600.0),
            (2, datetime(2018, 1, 16, 8, 0), 0.1, 0.01, None, 1, 0, 0.0, 30.0),
        ],
        "trip_id INT, start_ts TIMESTAMP_NTZ, distance_km DOUBLE, fuel_l DOUBLE,"
        " energy_kwh DOUBLE, harsh_brakes BIGINT, harsh_accels BIGINT, idle_s DOUBLE,"
        " duration_s DOUBLE",
    )
    weather = spark.createDataFrame([Row(date=date(2018, 1, 15), temp_c=-4.0)])
    rows = features.add_trip_context(trips, weather).orderBy("trip_id").collect()
    assert rows[0].temp_c == -4.0
    assert rows[0].fuel_l_per_100km == pytest.approx(10.0)
    assert rows[0].harsh_per_100km == pytest.approx(10.0)
    assert rows[0].idle_pct == pytest.approx(10.0)
    assert rows[0].fuel_cost_usd == pytest.approx(2.0 * config.GAS_PRICE_USD_PER_L)
    assert rows[1].temp_c is None  # no weather that day
    assert rows[1].fuel_l_per_100km is None  # 100 m is too short for a per-100 km ratio
