-- =============================================================================
-- Q4: driver risk leaderboard (PostgreSQL)
-- =============================================================================
-- Run with:   python -c "from triplake import warehouse; print(warehouse.query('q4_risk_leaderboard'))"
-- Tested by:  tests/test_warehouse_queries.py (against an answer computed from the lake)
--
-- Which vehicles are driven hardest? Vehicles ranked by harsh events (brakes + accels) per
-- 100 km over all their trips. Only vehicles with at least 100 km in total: on fewer km
-- the rate is noise.
--
--   column           type      meaning
--   veh_id           INTEGER
--   powertrain       TEXT
--   trips            BIGINT
--   distance_km      NUMERIC   total distance, 1 decimal
--   harsh_events     BIGINT    total harsh brakes + harsh accels
--   harsh_per_100km  NUMERIC   100 x harsh_events / distance, 2 decimals
--   risk_rank        BIGINT    1 = most harsh events per 100 km; ties share a rank
--   risk_quartile    INTEGER   1 = the riskiest quarter of vehicles ... 4 = the calmest
--
-- Order: risk_rank, then veh_id.
--
-- Design notes:
--   * GROUP BY makes one row per vehicle; RANK and NTILE then run over those rows (window
--     functions are computed after GROUP BY and HAVING). The window is named once.
--   * Ranked on the unrounded rate: rounding to 2 decimals could create ties that aren't real.
-- =============================================================================
SELECT
    f.veh_id,
    v.powertrain,
    COUNT(*) AS trips,
    ROUND(SUM(f.distance_km)::NUMERIC, 1) AS distance_km,
    SUM(f.harsh_brakes) + SUM(f.harsh_accels) AS harsh_events,
    ROUND(
        (100.0 * (SUM(f.harsh_brakes) + SUM(f.harsh_accels)) / SUM(f.distance_km))::NUMERIC, 2
    ) AS harsh_per_100km,
    RANK() OVER riskiest_first AS risk_rank,
    NTILE(4) OVER riskiest_first AS risk_quartile
FROM dw.fact_trip AS f
INNER JOIN dw.dim_vehicle AS v ON v.vehicle_key = f.vehicle_key
GROUP BY f.veh_id, v.powertrain
HAVING SUM(f.distance_km) >= 100
-- Window functions run after GROUP BY and HAVING: they rank only the vehicles kept above,
-- on the unrounded rate.
WINDOW riskiest_first AS (
    ORDER BY 100.0 * (SUM(f.harsh_brakes) + SUM(f.harsh_accels)) / SUM(f.distance_km) DESC
)
ORDER BY risk_rank, f.veh_id;
