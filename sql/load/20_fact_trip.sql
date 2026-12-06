-- =============================================================================
-- Load fact_trip from staging.trip: an upsert, then a delete (PostgreSQL)
-- =============================================================================
-- Run by:     triplake.warehouse.load() (after 10_dim_vehicle.sql, before the events),
--             both statements in one transaction
-- Tested by:  tests/test_fact_trip.py (runs the load twice)
--
-- Design notes:
--   * Dimension keys come from joins: the vehicle by veh_id, the date by the start date,
--     the band whose temp_range contains temp_c. dim_hour's key is the hour itself.
--   * LEFT JOIN to the temperature band: a trip on a day without a temperature still
--     loads, with temp_band_key NULL.
--   * An upsert, not delete + insert: ON CONFLICT (veh_id, trip_id) updates the row in
--     place, so a re-run never duplicates a trip and never changes its trip_key.
--   * An upsert never removes rows, so the second statement deletes trips that are no
--     longer in staging.
--   * INSERT converts types on assignment: BIGINT to INTEGER, DOUBLE to NUMERIC(5, 2)
--     (100.000031 becomes 100.00).
-- =============================================================================
INSERT INTO dw.fact_trip (
    veh_id, trip_id, vehicle_key, date_key, hour_key, temp_band_key, start_ts, end_ts,
    duration_s, readings, distance_km, max_speed_kmh, idle_s, fuel_l, energy_kwh,
    harsh_brakes, harsh_accels, soc_start_pct, soc_end_pct, temp_c, fuel_cost_usd,
    dq_flagged_readings
)
SELECT
    t.veh_id,
    t.trip_id,
    v.vehicle_key,
    d.date_key,
    EXTRACT(HOUR FROM t.start_ts),
    b.temp_band_key,
    t.start_ts,
    t.end_ts,
    t.duration_s,
    t.readings,
    t.distance_km,
    t.max_speed_kmh,
    t.idle_s,
    t.fuel_l,
    t.energy_kwh,
    t.harsh_brakes,
    t.harsh_accels,
    t.soc_start_pct,
    t.soc_end_pct,
    t.temp_c,
    t.fuel_cost_usd,
    t.dq_flagged_readings
FROM staging.trip AS t
INNER JOIN dw.dim_vehicle AS v ON v.veh_id = t.veh_id
INNER JOIN dw.dim_date AS d ON d.date = t.start_ts::DATE
-- LEFT: a trip with no temperature still loads, with temp_band_key NULL
LEFT JOIN dw.dim_temp_band AS b ON b.temp_range @> t.temp_c::NUMERIC
ON CONFLICT (veh_id, trip_id) DO UPDATE SET
    vehicle_key = EXCLUDED.vehicle_key,
    date_key = EXCLUDED.date_key,
    hour_key = EXCLUDED.hour_key,
    temp_band_key = EXCLUDED.temp_band_key,
    start_ts = EXCLUDED.start_ts,
    end_ts = EXCLUDED.end_ts,
    duration_s = EXCLUDED.duration_s,
    readings = EXCLUDED.readings,
    distance_km = EXCLUDED.distance_km,
    max_speed_kmh = EXCLUDED.max_speed_kmh,
    idle_s = EXCLUDED.idle_s,
    fuel_l = EXCLUDED.fuel_l,
    energy_kwh = EXCLUDED.energy_kwh,
    harsh_brakes = EXCLUDED.harsh_brakes,
    harsh_accels = EXCLUDED.harsh_accels,
    soc_start_pct = EXCLUDED.soc_start_pct,
    soc_end_pct = EXCLUDED.soc_end_pct,
    temp_c = EXCLUDED.temp_c,
    fuel_cost_usd = EXCLUDED.fuel_cost_usd,
    dq_flagged_readings = EXCLUDED.dq_flagged_readings,
    loaded_at = now();

-- Trips no longer in staging are stale (an upsert never removes rows): delete them.
DELETE FROM dw.fact_trip AS f
WHERE NOT EXISTS (
    SELECT 1
    FROM staging.trip AS t
    WHERE t.veh_id = f.veh_id AND t.trip_id = f.trip_id
);