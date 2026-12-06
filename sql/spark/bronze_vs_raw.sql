-- =============================================================================
-- Reconciliation: raw CSV row counts vs bronze Parquet, per week (Spark SQL)
-- =============================================================================
-- Proves the bronze ingest kept every row: the raw count of each weekly CSV is
-- compared with the number of bronze rows for that week.
--
-- Called by:  triplake.reconcile.bronze_vs_raw(spark)
-- Tested by:  tests/test_reconcile.py
--
-- Inputs (temp views registered by triplake.reconcile):
--   raw_counts(week DATE, source_file STRING, raw_rows BIGINT)
--       one row per weekly CSV, counted straight from the files on disk
--   bronze_signals(..., source_file STRING, week DATE, ingested_at)
--       the whole bronze table (~22.4M rows), partitioned by week
--
-- Output: one row per week that does NOT reconcile, ordered by week
--   week          DATE
--   raw_rows      BIGINT   NULL if the week has no raw file
--   bronze_rows   BIGINT   NULL if the week is missing from bronze
--   diff          BIGINT   bronze_rows - raw_rows (NULL if either side is missing)
-- An empty result means every row reached bronze: PASS.
--
-- Design notes:
--   * Per week, not one grand total: a total can hide errors that cancel out
--     (+5 rows in one week, -5 in another), and a per-week result says where to look.
--   * FULL OUTER JOIN keeps weeks found on only one side; COALESCE merges the two
--     week columns into one.
--   * IS DISTINCT FROM is a NULL-safe "not equal". With <>, a week missing on one
--     side compares as NULL, and WHERE would silently drop exactly those weeks.
-- =============================================================================

WITH bronze_counts AS (
    SELECT
        week,
        COUNT(*) AS bronze_rows
    FROM bronze_signals
    GROUP BY week
)

SELECT
    COALESCE(bronze_counts.week, raw_counts.week) AS week,
    raw_counts.raw_rows,
    bronze_counts.bronze_rows,
    bronze_counts.bronze_rows - raw_counts.raw_rows AS diff
FROM bronze_counts
FULL OUTER JOIN raw_counts
    ON bronze_counts.week = raw_counts.week
WHERE bronze_counts.bronze_rows IS DISTINCT FROM raw_counts.raw_rows
ORDER BY week;