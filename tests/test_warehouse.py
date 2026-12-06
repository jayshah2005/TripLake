"""The warehouse pieces other than fact_trip (staging COPY, the dimensions, fact_harsh_event).

These run without fact_trip: the fixture creates and loads only the other files,
on top of whatever the database already holds."""

from datetime import date

import psycopg
import pyarrow.parquet as pq
import pytest
from psycopg import errors

from triplake import db, warehouse

pytestmark = [pytest.mark.warehouse, pytest.mark.db]

FACT_TRIP_FILES = {"20_fact_trip.sql", "30_mv_winter_penalty.sql"}  # fact_trip and what reads it
DDL = [path for path in warehouse.DDL_FILES if path.name not in FACT_TRIP_FILES]
LOAD = [path for path in warehouse.LOAD_FILES if path.name not in FACT_TRIP_FILES]
EVENT_LOAD = next(path for path in LOAD if path.name == "21_fact_harsh_event.sql")
VEHICLE_LOAD = next(path for path in LOAD if path.name == "10_dim_vehicle.sql")


@pytest.fixture(scope="module")
def staged(pg):
    for table in warehouse.STAGING_SOURCES.values():
        if not table.exists():
            pytest.skip(f"{table} not built yet")
    with db.connect() as conn:
        warehouse.create_tables(conn, DDL)
        rows = warehouse.stage(conn)
        warehouse.load(conn, LOAD)
    return rows


def _count(pg, table: str) -> int:
    return pg.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def test_staging_holds_every_lake_row(staged, pg):
    for table, path in warehouse.STAGING_SOURCES.items():
        lake_rows = pq.ParquetDataset(path).read(columns=[]).num_rows
        assert staged[table] == lake_rows == _count(pg, f"staging.{table}"), table


def test_dim_date_covers_every_trip_and_knows_holidays(staged, pg):
    assert _count(pg, "dw.dim_date") == 395  # 2017-11-01 .. 2018-11-30
    uncovered = pg.execute(
        "SELECT COUNT(*) FROM staging.trip AS t LEFT JOIN dw.dim_date AS d"
        " ON d.date = t.start_ts::DATE WHERE d.date IS NULL"
    ).fetchone()[0]
    assert uncovered == 0
    mlk = pg.execute(
        "SELECT date_key, day_name, is_weekend, season, is_holiday FROM dw.dim_date"
        " WHERE date = %s",
        (date(2018, 1, 15),),
    ).fetchone()
    assert mlk == (20180115, "Monday", False, "winter", True)


def test_every_staged_temperature_has_exactly_one_band(staged, pg):
    bands_per_day = pg.execute(
        "SELECT DISTINCT COUNT(b.temp_band_key) FROM staging.weather AS w"
        " LEFT JOIN dw.dim_temp_band AS b ON b.temp_range @> w.temp_c::NUMERIC"
        " GROUP BY w.date"
    ).fetchall()
    assert bands_per_day == [(1,)]


def test_overlapping_temperature_bands_are_rejected(staged):
    with db.connect() as conn, pytest.raises(errors.ExclusionViolation):
        conn.execute("INSERT INTO dw.dim_temp_band VALUES (7, 'overlap', NUMRANGE(5, 15, '[)'))")


def _vehicle_keys(conn: psycopg.Connection) -> list[tuple]:
    return conn.execute(
        "SELECT veh_id, vehicle_key, updated_at FROM dw.dim_vehicle ORDER BY veh_id"
    ).fetchall()


def test_vehicle_upsert_keeps_keys_and_only_touches_changed_rows(staged):
    with db.connect() as conn:  # every change below is rolled back
        reload = VEHICLE_LOAD.read_text()
        before = _vehicle_keys(conn)
        assert len(before) == staged["vehicle"]
        conn.execute(reload)  # a re-run with nothing changed
        assert _vehicle_keys(conn) == before
        conn.execute(
            "UPDATE staging.vehicle SET weight_lb = 4000 WHERE veh_id = %s", (before[0][0],)
        )
        conn.execute(reload)
        after = _vehicle_keys(conn)
        changed = [new for old, new in zip(before, after, strict=True) if old != new]
        assert [(veh_id, key) for veh_id, key, _ in changed] == [before[0][:2]]  # same key
        conn.rollback()


def test_every_staged_event_is_loaded_with_its_keys(staged, pg):
    assert _count(pg, "dw.fact_harsh_event") == staged["harsh_event"]
    wrong_keys = pg.execute(
        """
        SELECT COUNT(*) FROM dw.fact_harsh_event AS f
        JOIN dw.dim_vehicle AS v USING (vehicle_key)
        JOIN dw.dim_date AS d USING (date_key)
        WHERE v.veh_id <> f.veh_id OR d.date <> f.event_ts::DATE
            OR f.hour_key <> EXTRACT(HOUR FROM f.event_ts)
        """
    ).fetchone()[0]
    assert wrong_keys == 0


def test_event_reload_keeps_keys_and_deletes_stale_events(staged):
    with db.connect() as conn:
        before = conn.execute("SELECT SUM(event_key), COUNT(*) FROM dw.fact_harsh_event").fetchone()
        conn.execute(
            "INSERT INTO dw.fact_harsh_event (veh_id, trip_id, event_no, vehicle_key, date_key,"
            " hour_key, event_type, event_ts, offset_ms, duration_s, peak_accel_ms2)"
            " SELECT veh_id, -1, 1, vehicle_key, date_key, hour_key, event_type, event_ts,"
            " offset_ms, duration_s, peak_accel_ms2 FROM dw.fact_harsh_event LIMIT 1"
        )
        conn.execute(EVENT_LOAD.read_text())
        after = conn.execute("SELECT SUM(event_key), COUNT(*) FROM dw.fact_harsh_event").fetchone()
        assert after == before
        conn.rollback()


def test_a_brake_must_decelerate(staged):
    with db.connect() as conn, pytest.raises(errors.CheckViolation):
        conn.execute(
            "UPDATE dw.fact_harsh_event SET peak_accel_ms2 = 3.0"
            " WHERE event_key = (SELECT MIN(event_key) FROM dw.fact_harsh_event"
            "                    WHERE event_type = 'brake')"
        )
