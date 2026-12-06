"""Data-quality rules for silver signals.

A rule is a Spark SQL boolean expression that is TRUE when a reading breaks the rule.
For every failing reading:
  * silver keeps the row, sets the rule's columns to NULL, and lists the rule in `dq_flags`;
  * quarantine gets a copy of the ORIGINAL row plus `dq_rule`, one row per failed rule.
Nothing is fixed or dropped silently: every change is flagged, and every original value
is kept (in quarantine, and in bronze).

The thresholds were chosen after profiling bronze: see docs/data_quality.md.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from . import config


@dataclass(frozen=True)
class DqRule:
    name: str
    violation: str  # Spark SQL boolean expression: TRUE when the reading breaks the rule
    nulls: tuple[str, ...]  # columns set to NULL in silver when the rule fails


# Each rule is TRUE only when the reading is bad. A missing signal (NULL) never fails:
# EVs have no engine load and ICE cars no battery, and NULL comparisons give NULL,
# which flag() treats as a pass. Thresholds come from config, chosen by profiling bronze.
#
#   engine_load_out_of_range  load below 0, or above the ceiling for the engine type:
#                             boosted engines (turbo/supercharged) legitimately exceed 100%
#   gps_outside_study_area    position outside the Ann Arbor study area (config.GPS_BBOX)
#   soc_jump                  battery charge moved more than MAX_SOC_STEP_PCT points between
#                             consecutive readings that are not across a logger gap
DQ_RULES: tuple[DqRule, ...] = (
    DqRule(
        "engine_load_out_of_range",
        violation=f"""
            abs_load_pct < 0
            OR abs_load_pct > CASE
                WHEN aspiration IN ('TURBO', 'SUPERCHARGED')
                THEN {config.MAX_ABS_LOAD_PCT_BOOSTED}
                ELSE {config.MAX_ABS_LOAD_PCT_NATURAL}
            END
        """,
        nulls=("abs_load_pct",),
    ),
    DqRule(
        "gps_outside_study_area",
        violation=f"""
            (lat < {config.GPS_BBOX.lat_min} OR lat > {config.GPS_BBOX.lat_max})
            OR (lon < {config.GPS_BBOX.lon_min} OR lon > {config.GPS_BBOX.lon_max})
        """,
        nulls=("lat", "lon"),
    ),
    DqRule(
        "soc_jump",
        violation=f"""
            ABS(soc_change_pct) > {config.MAX_SOC_STEP_PCT}
            AND NOT is_gap
        """,
        nulls=("hv_soc_pct", "soc_change_pct"),
    ),
)


# ---- Applying the rules ------------------------------------------------------------


def flag(signals: DataFrame, rules: Sequence[DqRule] = DQ_RULES) -> DataFrame:
    """Add `dq_flags`: the names of the rules each reading fails (an empty array if none).

    CASE WHEN <violation> THEN name: a NULL result (missing signal) gives no flag, so it passes.
    """
    failed = [F.when(F.expr(rule.violation), F.lit(rule.name)) for rule in rules]
    return signals.withColumn("dq_flags", F.filter(F.array(*failed), lambda name: name.isNotNull()))


def to_silver(flagged: DataFrame, rules: Sequence[DqRule] = DQ_RULES) -> DataFrame:
    """Every reading; each failed rule's columns set to NULL. Row count is unchanged."""
    return flagged.withColumns(_nulled_columns(rules))


def _nulled_columns(rules: Sequence[DqRule]) -> dict:
    nulled = {}
    for column in sorted({column for rule in rules for column in rule.nulls}):
        failing = [rule.name for rule in rules if column in rule.nulls]
        fails_any = F.arrays_overlap("dq_flags", F.array(*map(F.lit, failing)))
        nulled[column] = F.when(fails_any, None).otherwise(F.col(column))
    return nulled


def to_quarantine(flagged: DataFrame) -> DataFrame:
    """One row per (reading, failed rule), with the reading's ORIGINAL values."""
    failures = flagged.where(F.size("dq_flags") > 0)
    return failures.withColumn("dq_rule", F.explode("dq_flags")).drop("dq_flags")


def failures_by_rule(quarantine: DataFrame) -> dict[str, int]:
    rows = quarantine.groupBy("dq_rule").count().collect()
    return {row["dq_rule"]: row["count"] for row in sorted(rows)}
