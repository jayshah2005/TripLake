"""SparkSession factory tuned for a laptop (8 GB RAM), plus a runner for sql/spark/*.sql."""

from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from . import config

SPARK_SQL_DIR = config.ROOT / "sql" / "spark"


def get_spark(app_name: str = "triplake", driver_memory: str | None = None) -> SparkSession:
    """Return the running SparkSession, or start one with laptop-sized settings.

    getOrCreate() reuses a running session, so this is cheap to call anywhere.
    The settings only take effect when the session is first started.
    """
    if SparkSession.getActiveSession() is None:
        _lower_priority()
        # Read by the JVM at start-up. Without it Spark looks the hostname up and prints the
        # machine's name and network IP in a warning (which a saved notebook would keep).
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    session = (
        SparkSession.builder.master(os.getenv("SPARK_MASTER", _default_master()))
        .appName(app_name)
        .config(map=_session_settings(driver_memory))
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    return session


def _default_master() -> str:
    """Leave 2 cores free so the laptop stays responsive while Spark works."""
    return f"local[{max(1, (os.cpu_count() or 4) - 2)}]"


def _lower_priority() -> None:
    """Run at low CPU priority (Unix 'nice'). The Java process Spark starts inherits it, so
    macOS serves the apps you're using first and Spark gets the spare CPU time.
    TRIPLAKE_NICE=0 turns this off.
    """
    niceness = int(os.getenv("TRIPLAKE_NICE", "10"))
    if niceness > 0 and hasattr(os, "nice"):
        os.nice(niceness)


def _session_settings(driver_memory: str | None) -> dict[str, str]:
    return {
        # 3g leaves the rest of the 8 GB for macOS and the Postgres container.
        "spark.driver.memory": driver_memory or os.getenv("SPARK_DRIVER_MEMORY", "3g"),
        # The default of 200 shuffle partitions is far too many for one laptop.
        "spark.sql.shuffle.partitions": os.getenv("SPARK_SHUFFLE_PARTITIONS", "32"),
        # Keep VED wall-clock times exactly as recorded (no TZ shifting).
        "spark.sql.session.timeZone": "UTC",
        # Overwriting one week's partition must not delete the other weeks.
        "spark.sql.sources.partitionOverwriteMode": "dynamic",
        "spark.ui.showConsoleProgress": "false",
        # Local mode: driver and executors share one process, so use loopback. Otherwise
        # Spark binds to whatever the hostname resolves to, and a router's DNS can hand
        # back a stale IP that isn't this machine's ("Can't assign requested address").
        "spark.driver.bindAddress": os.getenv("SPARK_DRIVER_BIND_ADDRESS", "127.0.0.1"),
        "spark.driver.host": os.getenv("SPARK_DRIVER_HOST", "127.0.0.1"),
    }


def run_sql_file(spark: SparkSession, file_name: str, args: dict | None = None) -> DataFrame:
    """Run the one SELECT in sql/spark/<file_name> (a trailing ';' is allowed).

    `args` fills named parameter markers in the SQL: {"max_gap_s": 10.0} binds :max_gap_s.
    Spark passes them as typed values, never pasted into the SQL text.
    """
    return spark.sql(_read_sql(Path(SPARK_SQL_DIR, file_name)), args=args)


def _read_sql(path: Path) -> str:
    sql = path.read_text().strip().rstrip(";")
    if not _has_statement(sql):
        raise ValueError(f"{path.name} has no SQL statements (only comments)")
    return sql


def _has_statement(sql: str) -> bool:
    lines = (line.strip() for line in sql.splitlines())
    return any(line and not line.startswith("--") for line in lines)
