-- =============================================================================
-- Q6: Do bigger engines burn more? Engine displacement band vs L/100 km (ICE)
-- =============================================================================
-- Run with:   python -c "from triplake import warehouse; print(warehouse.query('q6_displacement'))"
--
-- ICE cars only (a hybrid's engine is off half the time). Per displacement band: how many
-- vehicles and trips, and the median and interquartile range of the trips' L/100 km.
--
-- Design notes:
--   * CASE buckets a continuous attribute; the bands' lower bound is also their sort key.
--   * PERCENTILE_CONT(ARRAY[...]) returns several percentiles at once as an array; [1], [2]
--     pick them (Postgres arrays start at 1).
-- =============================================================================

WITH trips AS (
    SELECT
        v.veh_id,
        CASE
            WHEN v.displacement_l <= 1.6 THEN 1
            WHEN v.displacement_l <= 2.0 THEN 2
            WHEN v.displacement_l <= 2.5 THEN 3
            WHEN v.displacement_l <= 3.5 THEN 4
            ELSE 5
        END AS band_order,
        f.fuel_l / f.distance_km * 100 AS fuel_l_per_100km
    FROM dw.fact_trip AS f
    INNER JOIN dw.dim_vehicle AS v ON v.vehicle_key = f.vehicle_key
    WHERE v.powertrain = 'ICE'
        AND v.displacement_l IS NOT NULL
        AND f.distance_km >= 0.5
        AND f.fuel_l IS NOT NULL
),

bands AS (
    SELECT
        band_order,
        COUNT(DISTINCT veh_id) AS vehicles,
        COUNT(*) AS trips,
        PERCENTILE_CONT(ARRAY[0.25, 0.5, 0.75]) WITHIN GROUP (ORDER BY fuel_l_per_100km)
            AS quartiles
    FROM trips
    GROUP BY band_order
)

SELECT
    (ARRAY['up to 1.6 L', '1.7-2.0 L', '2.1-2.5 L', '2.6-3.5 L', 'over 3.5 L'])[band_order]
        AS displacement_band,
    vehicles,
    trips,
    ROUND(quartiles[2]::NUMERIC, 2) AS median_fuel_l_per_100km,
    ROUND(quartiles[1]::NUMERIC, 2) AS p25,
    ROUND(quartiles[3]::NUMERIC, 2) AS p75
FROM bands
ORDER BY band_order;
