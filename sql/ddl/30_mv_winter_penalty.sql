-- =============================================================================
-- mv_winter_penalty: trip efficiency by powertrain and temperature band (PostgreSQL)
-- =============================================================================
-- Run by:     triplake.warehouse.create_tables(); REFRESHed by warehouse.build() after
--             every load. Read by sql/queries/q1_winter_penalty.sql.
--
-- A MATERIALIZED VIEW stores a query's result like a table. Reading it is instant, but it
-- is a snapshot: it only changes on REFRESH MATERIALIZED VIEW. Good for a dashboard number
-- that is expensive to compute and only changes when the data is reloaded.
--
-- Design notes:
--   * WITH NO DATA: created empty here (fact_trip may still be empty); the first REFRESH
--     after the load fills it.
--   * The UNIQUE index allows REFRESH ... CONCURRENTLY (readers aren't blocked while it
--     refreshes) and documents the grain: one row per (powertrain, temp_band_key).
--   * Medians per trip, not fleet totals: a few long highway trips would dominate a
--     SUM(fuel) / SUM(distance). Trips under 0.5 km are left out
--     (config.MIN_DISTANCE_FOR_RATIOS_KM): their per-100 km ratios are meaningless.
--   * PERCENTILE_CONT ignores NULLs: an EV's fuel median is NULL, not 0.
--   * kWh only for plug-ins (EV, PHEV): a hybrid's battery nets to ~0 kWh per trip (the
--     engine recharges it), so a "penalty" on it divides by almost nothing (it said -142%).
-- =============================================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS dw.mv_winter_penalty AS
SELECT
    v.powertrain,
    b.temp_band_key,
    b.band_name,
    COUNT(*) AS trips,
    ROUND(SUM(f.distance_km)::NUMERIC, 0) AS distance_km,
    ROUND(
        (PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.fuel_l / f.distance_km * 100))::NUMERIC, 2
    ) AS median_fuel_l_per_100km,
    ROUND(
        (PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.energy_kwh / f.distance_km * 100)
            FILTER (WHERE v.powertrain IN ('EV', 'PHEV')))::NUMERIC,
        2
    ) AS median_kwh_per_100km
FROM dw.fact_trip AS f
INNER JOIN dw.dim_vehicle AS v ON v.vehicle_key = f.vehicle_key
INNER JOIN dw.dim_temp_band AS b ON b.temp_band_key = f.temp_band_key
WHERE f.distance_km >= 0.5
GROUP BY v.powertrain, b.temp_band_key, b.band_name
WITH NO DATA;

CREATE UNIQUE INDEX IF NOT EXISTS mv_winter_penalty_grain
    ON dw.mv_winter_penalty (powertrain, temp_band_key);
