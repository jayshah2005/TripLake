-- =============================================================================
-- Q3: Rush hour vs off-peak on weekdays: speed and fuel efficiency
-- =============================================================================
-- Run with:   python -c "from triplake import warehouse; print(warehouse.query('q3_rush_hour'))"
-- Also used for the EXPLAIN (ANALYZE, BUFFERS) comparison in notebook 02 and report section 3.2.
--
-- For combustion cars (ICE, HEV) on weekdays: per powertrain, rush hour vs the rest. A trip
-- belongs to the hour it started (dim_hour).
--
-- Design notes:
--   * Average speed = total distance / total moving-or-idling time, not an average of trip
--     averages (a 2-minute trip would weigh as much as an hour on the highway).
--   * FILTER gives the idle share of time and the share of trips over 10 km side by side.
--   * HAVING drops groups with too few trips to compare.
-- =============================================================================

SELECT
    v.powertrain,
    CASE WHEN h.is_rush_hour THEN 'rush hour' ELSE 'off-peak' END AS period,
    COUNT(*) AS trips,
    ROUND((SUM(f.distance_km) / (SUM(f.duration_s) / 3600))::NUMERIC, 1) AS avg_speed_kmh,
    ROUND((100 * SUM(f.idle_s) / SUM(f.duration_s))::NUMERIC, 1) AS idle_pct,
    ROUND(
        (PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.fuel_l / f.distance_km * 100)
            FILTER (WHERE f.distance_km >= 0.5))::NUMERIC,
        2
    ) AS median_fuel_l_per_100km,
    ROUND(100.0 * COUNT(*) FILTER (WHERE f.distance_km > 10) / COUNT(*), 1) AS pct_trips_over_10km
FROM dw.fact_trip AS f
INNER JOIN dw.dim_vehicle AS v ON v.vehicle_key = f.vehicle_key
INNER JOIN dw.dim_hour AS h ON h.hour_key = f.hour_key
INNER JOIN dw.dim_date AS d ON d.date_key = f.date_key
WHERE NOT d.is_weekend
    AND NOT d.is_holiday
    AND v.powertrain IN ('ICE', 'HEV')
GROUP BY v.powertrain, h.is_rush_hour
HAVING COUNT(*) >= 100
ORDER BY v.powertrain, period DESC;