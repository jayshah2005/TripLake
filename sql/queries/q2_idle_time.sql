-- =============================================================================
-- Q2: idle time per vehicle per month (PostgreSQL)
-- =============================================================================
-- Run with:   python -c "from triplake import warehouse; print(warehouse.query('q2_idle_time'))"
-- Tested by:  tests/test_warehouse_queries.py (against an answer computed from the lake)
--
-- Idling (standing with the engine running) burns fuel for nothing. One row per vehicle
-- with an engine (every powertrain except EV) and calendar month of the trip's start, for
-- the months in which it idled at all:
--
--   column       type      meaning
--   veh_id       INTEGER
--   powertrain   TEXT
--   month        DATE      the first day of the month (2018-01-01)
--   trips        BIGINT    trips that month
--   idle_h       NUMERIC   total idle time in hours, 2 decimals
--   idle_pct     NUMERIC   total idle time as % of total trip duration, 1 decimal
--
-- Order: month, then idle_h from most to least, then veh_id.
--
-- Design notes:
--   * idle_pct is a ratio of sums (total idle / total duration), not an average of
--     per-trip ratios, so a long trip counts for more than a short one.
--   * "Idled at all" is a condition on an aggregate, so it is in HAVING.
--   * ROUND(x, n) needs NUMERIC (DOUBLE PRECISION has no two-argument ROUND): hence the casts.
-- =============================================================================
SELECT
    f.veh_id,
    v.powertrain,
    DATE_TRUNC('month', f.start_ts)::DATE AS month,
    COUNT(*) AS trips,
    ROUND((SUM(f.idle_s) / 3600)::NUMERIC, 2) AS idle_h,
    ROUND((100 * SUM(f.idle_s) / SUM(f.duration_s))::NUMERIC, 1) AS idle_pct
FROM dw.fact_trip AS f
INNER JOIN dw.dim_vehicle AS v ON v.vehicle_key = f.vehicle_key
WHERE v.powertrain <> 'EV'
GROUP BY f.veh_id, v.powertrain, DATE_TRUNC('month', f.start_ts)::DATE
HAVING SUM(f.idle_s) > 0
ORDER BY month, idle_h DESC, f.veh_id;
