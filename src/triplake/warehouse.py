"""Gold Parquet → the Postgres star schema (dw) and the trip documents (app).

1. reset()          drop staging, dw and app, recreate them empty (sql/setup/00_init.sql)
2. create_tables()  sql/ddl/*.sql in file-name order: staging, dimensions, facts, the view,
                    then app
3. stage()          COPY the gold tables and silver/vehicles into staging.*, as they are
4. load()           sql/load/*.sql: upsert dimension, fact and document rows (safe to re-run)
5. build()          all of the above, refresh the view, update statistics, reconcile
6. query()          run one sql/queries/*.sql and return the result as a DataFrame

python -m triplake.warehouse            # build, keeping existing rows (upserts)
python -m triplake.warehouse --reset    # drop staging, dw and app first (after a DDL change)
"""

from __future__ import annotations

import argparse
import json
import warnings
from dataclasses import asdict, dataclass
from pathlib import Path

import pandas as pd
import psycopg
import pyarrow.parquet as pq
from psycopg import sql

from . import config, db

SQL_DIR = config.ROOT / "sql"
INIT_FILE = SQL_DIR / "setup" / "00_init.sql"
DDL_FILES = sorted((SQL_DIR / "ddl").glob("*.sql"))
LOAD_FILES = sorted((SQL_DIR / "load").glob("*.sql"))
QUERIES_DIR = SQL_DIR / "queries"
MATERIALIZED_VIEWS = ("dw.mv_winter_penalty",)
APP_TABLES = ("trip_document", "harsh_event_point")
WAREHOUSE_SUMMARY_FILE = config.META / "warehouse_summary.json"

# staging table → the lake table COPY fills it from. Staging columns pick the Parquet columns.
STAGING_SOURCES = {
    "trip": config.GOLD_TRIP_FEATURES,
    "harsh_event": config.GOLD_TRIP_EVENTS,
    "weather": config.GOLD_DAILY_WEATHER,
    "vehicle": config.SILVER_VEHICLES,
    "trip_route": config.GOLD_TRIP_ROUTES,
}
COPY_BATCH_ROWS = 10_000


@dataclass(frozen=True)
class WarehouseSummary:
    staged: dict[str, int]
    dimensions: dict[str, int]
    fact_trip: int
    fact_harsh_event: int
    harsh_events_counted_in_trips: int
    distance_km_staged: float
    distance_km_loaded: float
    app: dict[str, int]


# ---- Steps 1-2: schema ----------------------------------------------------------------


def reset(conn: psycopg.Connection) -> None:
    """Drop every staging, dw and app object; 00_init.sql recreates the empty schemas."""
    _execute(conn, "DROP SCHEMA IF EXISTS staging, dw, app CASCADE")
    run_file(conn, INIT_FILE)


def create_tables(conn: psycopg.Connection, files: list[Path] = DDL_FILES) -> None:
    """Every DDL file is idempotent (IF NOT EXISTS / ON CONFLICT): re-running changes nothing.

    A file with only comments in it is skipped with a warning rather than sent to
    Postgres as an empty statement (Postgres rejects an empty query).
    """
    for path in files:
        if not _has_sql(path.read_text()):
            warnings.warn(f"skipped {path.name}: it has no SQL statements", stacklevel=2)
            continue
        run_file(conn, path)


# ---- Step 3: staging --------------------------------------------------------------------


def stage(conn: psycopg.Connection) -> dict[str, int]:
    """Empty the staging tables and COPY the lake tables into them. Returns rows per table."""
    return {table: _copy_parquet(conn, table, path) for table, path in STAGING_SOURCES.items()}


def _copy_parquet(conn: psycopg.Connection, table: str, path: Path) -> int:
    """COPY streams rows over one connection in Postgres' bulk format: no INSERT per row."""
    target = sql.Identifier("staging", table)
    columns = _table_columns(conn, "staging", table)
    data = pq.read_table(path, columns=columns)
    copy_sql = sql.SQL("COPY {} ({}) FROM STDIN").format(
        target, sql.SQL(", ").join(map(sql.Identifier, columns))
    )
    with conn.cursor() as cur:
        cur.execute(sql.SQL("TRUNCATE {}").format(target))
        with cur.copy(copy_sql) as copy:
            for batch in data.to_batches(max_chunksize=COPY_BATCH_ROWS):
                for row in zip(*(column.to_pylist() for column in batch.columns), strict=True):
                    copy.write_row(row)
    conn.commit()
    return data.num_rows


def _table_columns(conn: psycopg.Connection, schema: str, table: str) -> list[str]:
    rows = conn.execute(
        "SELECT column_name FROM information_schema.columns"
        " WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
        (schema, table),
    ).fetchall()
    return [name for (name,) in rows]


# ---- Steps 4-5: load and build ----------------------------------------------------------


def load(conn: psycopg.Connection, files: list[Path] = LOAD_FILES) -> None:
    for path in files:
        run_file(conn, path)


def refresh_views(conn: psycopg.Connection) -> None:
    for view in MATERIALIZED_VIEWS:
        _execute(conn, f"REFRESH MATERIALIZED VIEW {view}")


def update_statistics(conn: psycopg.Connection) -> None:
    """ANALYZE samples every table so the planner knows its size and value distribution.

    Without it, right after a load the planner guessed 3 ICE/HEV vehicles instead of 357,
    chose index lookups for Q3 and read 26,494 buffers instead of 700
    (report/report.pdf, section 3.2).
    """
    _execute(conn, "ANALYZE")


def build(reset_first: bool = False) -> WarehouseSummary:
    with db.connect() as conn:
        if reset_first:
            reset(conn)
        create_tables(conn)
        staged = stage(conn)
        load(conn)
        refresh_views(conn)
        update_statistics(conn)
        summary = _summarize(conn, staged)
    WAREHOUSE_SUMMARY_FILE.write_text(json.dumps(asdict(summary), indent=1))
    return summary


def _summarize(conn: psycopg.Connection, staged: dict[str, int]) -> WarehouseSummary:
    def scalar(query: str) -> float | int:
        return conn.execute(query).fetchone()[0]

    dimensions = ("dim_date", "dim_hour", "dim_temp_band", "dim_vehicle")
    return WarehouseSummary(
        staged=staged,
        dimensions={name: scalar(f"SELECT COUNT(*) FROM dw.{name}") for name in dimensions},
        fact_trip=scalar("SELECT COUNT(*) FROM dw.fact_trip"),
        fact_harsh_event=scalar("SELECT COUNT(*) FROM dw.fact_harsh_event"),
        harsh_events_counted_in_trips=scalar(
            "SELECT SUM(harsh_brakes + harsh_accels) FROM dw.fact_trip"
        ),
        distance_km_staged=round(scalar("SELECT SUM(distance_km) FROM staging.trip"), 1),
        distance_km_loaded=round(scalar("SELECT SUM(distance_km) FROM dw.fact_trip"), 1),
        app={name: scalar(f"SELECT COUNT(*) FROM app.{name}") for name in APP_TABLES},
    )


# ---- Step 6: queries --------------------------------------------------------------------


def query(name: str, params: dict | None = None) -> pd.DataFrame:
    """Run sql/queries/<name>.sql (one SELECT) and return its rows.

    params fills the file's %(name)s placeholders, e.g. {"veh_id": 5, "trip_id": 1563}.
    """
    return run_query(_read_sql(QUERIES_DIR / f"{name}.sql"), params)


def run_query(sql: str, params: tuple | dict | None = None) -> pd.DataFrame:
    """Run one SELECT (with optional %s / %(name)s parameters) and return its rows."""
    with db.connect() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        columns = [column.name for column in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=columns)


# ---- Helpers ------------------------------------------------------------------------------


def run_file(conn: psycopg.Connection, path: Path) -> None:
    """Run every statement in one .sql file, in one transaction."""
    _execute(conn, _read_sql(path))


def _execute(conn: psycopg.Connection, statement: str) -> None:
    with conn.cursor() as cur:
        cur.execute(statement)
    conn.commit()


def _read_sql(path: Path) -> str:
    text = path.read_text()
    if not _has_sql(text):
        raise ValueError(f"{path.name} has no SQL statements (only comments)")
    return text


def _has_sql(text: str) -> bool:
    lines = (line.strip() for line in text.splitlines())
    return any(line and not line.startswith("--") for line in lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Load gold into the Postgres star schema.")
    parser.add_argument("--reset", action="store_true", help="drop staging, dw and app first")
    print(build(reset_first=parser.parse_args().reset))
