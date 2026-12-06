-- =============================================================================
-- Q5: month-over-month fleet distance (PostgreSQL)
-- =============================================================================
-- Run with:   python -c "from triplake import warehouse; print(warehouse.query('q5_monthly_distance'))"
-- Tested by:  tests/test_warehouse_queries.py (against an answer computed from the lake)
--
-- One row per calendar month of trip starts, with the change from the month before:
--
--   column            type      meaning
--   month             DATE      the first day of the month
--   trips             BIGINT
--   distance_km       NUMERIC   the fleet's total distance that month, 1 decimal
--   prev_distance_km  NUMERIC   the previous month's distance_km, 1 decimal; NULL for the
--                               first month
--   pct_change        NUMERIC   100 x (this month / previous month - 1), 1 decimal; NULL
--                               for the first month
--
-- Order: month.
--
-- Design notes:
--   * LAG over the monthly totals gives the previous month; the window is named once and
--     used twice.
--   * pct_change is computed from the unrounded distances, then rounded.
--   * November 2018 has only 10 days of data, so its drop is not a trend.
-- =============================================================================
SELECT
    DATE_TRUNC('month', f.start_ts)::DATE AS month,
    COUNT(*) AS trips,
    ROUND(SUM(f.distance_km)::NUMERIC, 1) AS distance_km,
    ROUND((LAG(SUM(f.distance_km)) OVER by_month)::NUMERIC, 1) AS prev_distance_km,
    ROUND(
        (100 * (SUM(f.distance_km) / LAG(SUM(f.distance_km)) OVER by_month - 1))::NUMERIC, 1
    ) AS pct_change
FROM dw.fact_trip AS f
GROUP BY DATE_TRUNC('month', f.start_ts)::DATE
WINDOW by_month AS (ORDER BY DATE_TRUNC('month', f.start_ts)::DATE)
ORDER BY month;
