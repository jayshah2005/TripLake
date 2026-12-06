"""dw.fact_trip, its DDL (sql/ddl/20_fact_trip.sql) and its load
(sql/load/20_fact_trip.sql). Runs against the Docker Postgres, rebuilt from the lake."""

from datetime import timedelta

import psycopg
import pytest
from psycopg import errors

from triplake import db, warehouse

pytestmark = [pytest.mark.warehouse, pytest.mark.db]

# (column, data_type as information_schema names it, NOT NULL?)
COLUMNS = [
    ("trip_key", "bigint", True),
    ("veh_id", "integer", True),
    ("trip_id", "integer", True),
    ("vehicle_key", "integer", True),
    ("date_key", "integer", True),
    ("hour_key", "smallint", True),
    ("temp_band_key", "smallint", False),
    ("start_ts", "timestamp without time zone", True),
    ("end_ts", "timestamp without time zone", True),
    ("duration_s", "double precision", True),
    ("readings", "integer", True),
    ("distance_km", "double precision", False),
    ("max_speed_kmh", "double precision", False),
    ("idle_s", "double precision", True),
    ("fuel_l", "double precision", False),
    ("energy_kwh", "double precision", False),
    ("harsh_brakes", "integer", True),
    ("harsh_accels", "integer", True),
    ("soc_start_pct", "numeric(5,2)", False),
    ("soc_end_pct", "numeric(5,2)", False),
    ("temp_c", "double precision", False),
    ("fuel_cost_usd", "numeric(8,2)", False),
    ("dq_flagged_readings", "integer", True),
    ("loaded_at", "timestamp with time zone", True),
]
FOREIGN_KEYS = {
    "vehicle_key": "dim_vehicle",
    "date_key": "dim_date",
    "hour_key": "dim_hour",
    "temp_band_key": "dim_temp_band",
}
DDL_FILE = next(path for path in warehouse.DDL_FILES if path.name == "20_fact_trip.sql")
LOAD_FILE = next(path for path in warehouse.LOAD_FILES if path.name == "20_fact_trip.sql")


# ---- The DDL ---------------------------------------------------------------------------

# A valid row for dw.fact_trip, from staging and the dimensions: the constraint tests
# change one value at a time and expect Postgres to refuse it.
VALID_ROW = """
    SELECT t.veh_id, -1 AS trip_id, v.vehicle_key, d.date_key,
           EXTRACT(HOUR FROM t.start_ts)::SMALLINT AS hour_key, 4::SMALLINT AS temp_band_key,
           t.start_ts, t.end_ts, t.duration_s, t.readings::INTEGER AS readings, t.distance_km,
           t.max_speed_kmh, t.idle_s, t.fuel_l, t.energy_kwh,
           t.harsh_brakes::INTEGER AS harsh_brakes, t.harsh_accels::INTEGER AS harsh_accels,
           50.0 AS soc_start_pct, 49.5 AS soc_end_pct, t.temp_c,
           ROUND(t.fuel_cost_usd::NUMERIC, 2) AS fuel_cost_usd,
           t.dq_flagged_readings::INTEGER AS dq_flagged_readings
    FROM staging.trip AS t
    JOIN dw.dim_vehicle AS v ON v.veh_id = t.veh_id
    JOIN dw.dim_date AS d ON d.date = t.start_ts::DATE
    WHERE t.fuel_l > 0 AND t.distance_km > 0 AND t.idle_s > 0
    ORDER BY t.veh_id, t.trip_id
    LIMIT 1
"""


@pytest.fixture(scope="module")
def fact_trip_table(pg):
    """The DDL alone: an empty dw.fact_trip, every other table loaded."""
    for table in warehouse.STAGING_SOURCES.values():
        if not table.exists():
            pytest.skip(f"{table} not built yet (python -m triplake.features)")
    with db.connect() as conn:
        warehouse.reset(conn)
        warehouse.create_tables(conn)
        warehouse.stage(conn)
        warehouse.load(conn, [path for path in warehouse.LOAD_FILES if path != LOAD_FILE])


def test_columns_types_and_not_null(fact_trip_table, pg):
    rows = pg.execute(
        """
        SELECT column_name,
               CASE WHEN data_type = 'numeric'
                    THEN format('numeric(%s,%s)', numeric_precision, numeric_scale)
                    ELSE data_type END,
               is_nullable = 'NO'
        FROM information_schema.columns
        WHERE table_schema = 'dw' AND table_name = 'fact_trip'
        ORDER BY ordinal_position
        """
    ).fetchall()
    assert rows == COLUMNS


def test_trip_key_is_an_always_generated_identity(fact_trip_table, pg):
    row = pg.execute(
        "SELECT is_identity, identity_generation FROM information_schema.columns"
        " WHERE table_schema = 'dw' AND table_name = 'fact_trip' AND column_name = 'trip_key'"
    ).fetchone()
    assert row == ("YES", "ALWAYS")


def test_primary_unique_and_foreign_keys(fact_trip_table, pg):
    constraints = pg.execute(
        """
        SELECT c.contype,
               ARRAY(SELECT a.attname FROM unnest(c.conkey) WITH ORDINALITY AS k (attnum, n)
                     JOIN pg_attribute AS a
                       ON a.attrelid = c.conrelid AND a.attnum = k.attnum
                     ORDER BY k.n),
               c.confrelid::regclass::text
        FROM pg_constraint AS c
        WHERE c.conrelid = 'dw.fact_trip'::regclass AND c.contype IN ('p', 'u', 'f')
        """
    ).fetchall()
    assert ("p", ["trip_key"], "-") in constraints
    assert ("u", ["veh_id", "trip_id"], "-") in constraints
    foreign = {columns[0]: table for kind, columns, table in constraints if kind == "f"}
    assert foreign == {column: f"dw.{table}" for column, table in FOREIGN_KEYS.items()}


@pytest.mark.parametrize("column", ["vehicle_key", "date_key"])
def test_join_columns_are_indexed(fact_trip_table, pg, column):
    indexes = pg.execute(
        "SELECT indexdef FROM pg_indexes WHERE schemaname = 'dw' AND tablename = 'fact_trip'"
    ).fetchall()
    assert any(f"({column})" in definition for (definition,) in indexes)


def test_ddl_is_idempotent(fact_trip_table):
    with db.connect() as conn:
        warehouse.run_file(conn, DDL_FILE)  # the fixture already ran it once


def _good_row(conn: psycopg.Connection) -> dict:
    """A valid fact row built from a staged trip, with an unused trip_id (-1)."""
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        return cur.execute(VALID_ROW).fetchone()


def _insert(conn: psycopg.Connection, row: dict) -> None:
    columns = ", ".join(row)
    values = ", ".join(f"%({column})s" for column in row)
    conn.execute(f"INSERT INTO dw.fact_trip ({columns}) VALUES ({values})", row)


# case → (changes to a valid row, computed from it; the error Postgres must raise)
INVALID_ROWS = {
    "end before start": (lambda r: {"end_ts": r["start_ts"] - timedelta(seconds=1)},
                         errors.CheckViolation),
    "negative duration": (lambda r: {"duration_s": -1.0}, errors.CheckViolation),
    "no readings": (lambda r: {"readings": 0}, errors.CheckViolation),
    "negative distance": (lambda r: {"distance_km": -0.1}, errors.CheckViolation),
    "idle longer than trip": (lambda r: {"idle_s": r["duration_s"] + 1}, errors.CheckViolation),
    "negative idle": (lambda r: {"idle_s": -1.0}, errors.CheckViolation),
    "negative fuel": (lambda r: {"fuel_l": -0.1}, errors.CheckViolation),
    "negative brakes": (lambda r: {"harsh_brakes": -1}, errors.CheckViolation),
    "negative accels": (lambda r: {"harsh_accels": -1}, errors.CheckViolation),
    "SOC over 100": (lambda r: {"soc_start_pct": 100.5}, errors.CheckViolation),
    "SOC below 0": (lambda r: {"soc_end_pct": -1}, errors.CheckViolation),
    "negative cost": (lambda r: {"fuel_cost_usd": -1}, errors.CheckViolation),
    "more flagged than readings": (lambda r: {"dq_flagged_readings": r["readings"] + 1},
                                   errors.CheckViolation),
    "unknown vehicle": (lambda r: {"vehicle_key": 999_999}, errors.ForeignKeyViolation),
    "unknown date": (lambda r: {"date_key": 19_990_101}, errors.ForeignKeyViolation),
    "hour 24": (lambda r: {"hour_key": 24}, errors.ForeignKeyViolation),
    "unknown temp band": (lambda r: {"temp_band_key": 99}, errors.ForeignKeyViolation),
    "no vehicle": (lambda r: {"vehicle_key": None}, errors.NotNullViolation),
    "no start": (lambda r: {"start_ts": None}, errors.NotNullViolation),
    "no idle": (lambda r: {"idle_s": None}, errors.NotNullViolation),
    "no brakes count": (lambda r: {"harsh_brakes": None}, errors.NotNullViolation),
    "trip_key set by hand": (lambda r: {"trip_key": 1}, errors.GeneratedAlways),
}  # fmt: skip


@pytest.mark.parametrize("case", list(INVALID_ROWS))
def test_constraints_reject_invalid_rows(fact_trip_table, case):
    changes, error = INVALID_ROWS[case]
    with db.connect() as conn:  # not autocommit: rolled back at the end
        row = _good_row(conn)
        with pytest.raises(error):
            _insert(conn, row | changes(row))
        conn.rollback()


def test_the_same_trip_twice_is_rejected(fact_trip_table):
    with db.connect() as conn:
        row = _good_row(conn)
        _insert(conn, row)
        with pytest.raises(errors.UniqueViolation):
            _insert(conn, row)
        conn.rollback()


def test_unknowns_are_allowed_where_the_data_has_them(fact_trip_table):
    with db.connect() as conn:
        unknowns = dict.fromkeys(["distance_km", "fuel_l", "energy_kwh", "temp_band_key",
                                  "soc_start_pct", "fuel_cost_usd"])  # fmt: skip
        _insert(conn, _good_row(conn) | unknowns)
        conn.rollback()


# ---- The load ----------------------------------------------------------------------------


def test_load_every_staged_trip_once(built_warehouse, pg):
    assert built_warehouse.fact_trip == built_warehouse.staged["trip"]
    missing = pg.execute(
        "SELECT COUNT(*) FROM staging.trip AS t WHERE NOT EXISTS"
        " (SELECT 1 FROM dw.fact_trip AS f WHERE (f.veh_id, f.trip_id) = (t.veh_id, t.trip_id))"
    ).fetchone()[0]
    assert missing == 0


def test_load_measures_equal_staging(built_warehouse, pg):
    different = pg.execute(
        """
        SELECT COUNT(*) FROM staging.trip AS t
        JOIN dw.fact_trip AS f USING (veh_id, trip_id)
        WHERE (t.start_ts, t.end_ts, t.duration_s, t.readings, t.distance_km,
               t.max_speed_kmh, t.idle_s, t.fuel_l, t.energy_kwh, t.harsh_brakes,
               t.harsh_accels, ROUND(t.soc_start_pct::NUMERIC, 2),
               ROUND(t.soc_end_pct::NUMERIC, 2), t.temp_c,
               ROUND(t.fuel_cost_usd::NUMERIC, 2), t.dq_flagged_readings)
          IS DISTINCT FROM
              (f.start_ts, f.end_ts, f.duration_s, f.readings, f.distance_km,
               f.max_speed_kmh, f.idle_s, f.fuel_l, f.energy_kwh, f.harsh_brakes,
               f.harsh_accels, f.soc_start_pct, f.soc_end_pct, f.temp_c,
               f.fuel_cost_usd, f.dq_flagged_readings)
        """
    ).fetchone()[0]
    assert different == 0


def test_load_dimension_keys_are_right(built_warehouse, pg):
    wrong = pg.execute(
        """
        SELECT
            COUNT(*) FILTER (WHERE v.veh_id IS DISTINCT FROM f.veh_id),
            COUNT(*) FILTER (WHERE d.date IS DISTINCT FROM f.start_ts::DATE),
            COUNT(*) FILTER (WHERE f.hour_key <> EXTRACT(HOUR FROM f.start_ts)),
            COUNT(*) FILTER (WHERE f.temp_c IS NOT NULL
                             AND NOT COALESCE(b.temp_range @> f.temp_c::NUMERIC, FALSE))
        FROM dw.fact_trip AS f
        LEFT JOIN dw.dim_vehicle AS v ON v.vehicle_key = f.vehicle_key
        LEFT JOIN dw.dim_date AS d ON d.date_key = f.date_key
        LEFT JOIN dw.dim_temp_band AS b ON b.temp_band_key = f.temp_band_key
        """
    ).fetchone()
    assert wrong == (0, 0, 0, 0)  # (vehicle, date, hour, temperature band)


def test_load_rerun_keeps_trip_keys_and_deletes_stale_trips(built_warehouse, pg):
    keys_before = pg.execute("SELECT SUM(trip_key), COUNT(*) FROM dw.fact_trip").fetchone()
    with db.connect() as conn:
        stale = _good_row(conn) | {"trip_id": -2}
        _insert(conn, stale)
        conn.commit()
        warehouse.run_file(conn, LOAD_FILE)
    keys_after = pg.execute("SELECT SUM(trip_key), COUNT(*) FROM dw.fact_trip").fetchone()
    assert keys_after == keys_before  # same rows, same keys: the stale trip -2 is gone
