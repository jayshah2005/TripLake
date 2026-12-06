"""sql/setup/00_init.sql against the running container: PostGIS, the schemas, idempotency."""

from pathlib import Path

import pytest

from triplake import config

pytestmark = [pytest.mark.setup, pytest.mark.db]
INIT_SQL = Path(config.ROOT, "sql/setup/00_init.sql")


def _run_init(pg):
    sql = INIT_SQL.read_text()
    assert _has_sql(sql), "sql/setup/00_init.sql has no SQL statements (only comments)"
    with pg.cursor() as cur:
        cur.execute(sql)


def _has_sql(sql: str) -> bool:
    """True if any line is something other than blank space or a -- comment."""
    lines = (line.strip() for line in sql.splitlines())
    return any(line and not line.startswith("--") for line in lines)


def test_init_script_is_idempotent(pg):
    _run_init(pg)
    _run_init(pg)  # second run must not raise


def test_postgis_enabled(pg):
    with pg.cursor() as cur:
        cur.execute("SELECT extversion FROM pg_extension WHERE extname = 'postgis'")
        row = cur.fetchone()
    assert row is not None, "postgis extension is not installed in database 'triplake'"


@pytest.mark.parametrize("schema", config.PG_SCHEMAS)
def test_schema_exists_with_comment(pg, schema):
    with pg.cursor() as cur:
        cur.execute(
            "SELECT obj_description(oid, 'pg_namespace') FROM pg_namespace WHERE nspname = %s",
            (schema,),
        )
        row = cur.fetchone()
    assert row is not None, f"schema {schema!r} does not exist"
    assert row[0], f"schema {schema!r} has no COMMENT ON SCHEMA"
