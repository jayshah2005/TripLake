import psycopg
import pytest

from triplake import config


@pytest.fixture(scope="session")
def pg():
    """A psycopg connection to the warehouse. Fails with a clear hint if Postgres isn't up."""
    try:
        conn = psycopg.connect(config.PG_DSN, autocommit=True, connect_timeout=3)
    except psycopg.OperationalError as e:
        pytest.fail(
            f"Can't connect to Postgres at {config.PG_DSN}.\n"
            "Is the container running?  ->  docker compose up -d && docker compose ps\n"
            f"({e})"
        )
    yield conn
    conn.close()


@pytest.fixture(scope="module")
def built_warehouse(pg):
    """Drop and rebuild staging + dw from the lake (~2 s), with every DDL, load and view
    file. Once per test module, so no module sees another's leftovers."""
    from triplake import warehouse

    for table in warehouse.STAGING_SOURCES.values():
        if not table.exists():
            pytest.skip(f"{table} not built yet (python -m triplake.features)")
    return warehouse.build(reset_first=True)


@pytest.fixture(scope="session")
def spark():
    """One local SparkSession shared by every test (starting one takes a few seconds)."""
    from triplake.spark import get_spark

    return get_spark(app_name="triplake-tests")
