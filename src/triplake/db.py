"""Small PostgreSQL helpers (psycopg 3)."""

from __future__ import annotations

from pathlib import Path

import psycopg

from . import config


def connect(autocommit: bool = False) -> psycopg.Connection:
    return psycopg.connect(config.PG_DSN, autocommit=autocommit)


def run_sql_file(path: str | Path, conn: psycopg.Connection | None = None) -> None:
    """Execute a .sql file (it may hold several statements) in one transaction.

    Pass `conn` to run inside your own connection (you keep ownership of it);
    otherwise a connection is opened and closed just for this file.
    """
    sql = Path(path).read_text()
    if conn is not None:
        _execute_and_commit(conn, sql)
        return
    with connect() as own_conn:
        _execute_and_commit(own_conn, sql)


def _execute_and_commit(conn: psycopg.Connection, sql: str) -> None:
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.commit()


def fetch_all(sql: str, params: tuple | dict | None = None) -> list[tuple]:
    """Run one query and return every row. Values go in `params`, never in the SQL string."""
    with connect() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()
