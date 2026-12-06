-- =============================================================================
-- Trip features: one row per trip, aggregated from its readings (Spark SQL)
-- =============================================================================
-- Called by:  triplake.features.aggregate_trips(spark)
-- Tested by:  tests/test_trip_features.py
--
-- Input (temp view registered by triplake.features):
--   trip_readings: one row per reading (silver + harsh-event markers). Columns used here:
--     veh_id INT, trip_id INT, powertrain STRING, week DATE
--     offset_ms BIGINT, event_ts TIMESTAMP_NTZ
--     dt_s DOUBLE, is_gap BOOLEAN      from the per-trip window step (trip_steps.sql)
--     speed_kmh DOUBLE (km/h), rpm DOUBLE, maf_gps DOUBLE (g of air per s)
--     hv_voltage_v DOUBLE, hv_current_a DOUBLE   (current < 0 = battery discharging)
--     hv_soc_pct DOUBLE
--     harsh_type STRING ('brake' / 'accel' / NULL), harsh_event_no INT (NULL if not harsh)
--     dq_flags ARRAY<STRING>
--
-- Parameters (bound from config):  :air_fuel_ratio (14.7 g air per g fuel),
--                                  :fuel_density_g_per_l (745)
--
-- Output: one row per trip:
--   veh_id, trip_id, powertrain, week
--   start_ts             TIMESTAMP_NTZ   first reading's event_ts
--   end_ts               TIMESTAMP_NTZ   last reading's event_ts
--   duration_s           DOUBLE   last offset_ms minus first, in seconds
--   readings             BIGINT   number of readings
--   distance_km          DOUBLE   integral of speed over time
--   max_speed_kmh        DOUBLE
--   idle_s               DOUBLE   time standing with the engine running
--                                 (speed_kmh = 0 AND rpm > 0), logger gaps excluded; 0 if never
--   fuel_l               DOUBLE   integral of maf_gps / (:air_fuel_ratio x :fuel_density_g_per_l)
--   energy_kwh           DOUBLE   minus the integral of voltage x current, W·s to kWh
--                                 (/ 3,600,000); positive = energy taken from the battery
--   harsh_brakes         BIGINT   number of brake EVENTS (not readings) in the trip
--   harsh_accels         BIGINT   number of accel events
--   soc_start_pct        DOUBLE   hv_soc_pct of the first reading that has one
--   soc_end_pct          DOUBLE   hv_soc_pct of the last reading that has one
--   dq_flagged_readings  BIGINT   readings with at least one DQ flag
--
-- Design notes:
--   * Distance, fuel and energy use the trapezoid rule: each step from the previous
--     reading contributes (previous value + this value) / 2 x dt_s. Steps across a logger
--     gap (is_gap) are skipped: nothing is known about the gap. km/h x s / 3600 = km.
--     Idle time skips them too: a reading at idle right after a 4-minute gap says nothing
--     about those 4 minutes.
--     A trip with no air-flow or battery data gets NULL there.
--   * Two levels: the CTE puts each reading's step next to it (LAG over the trip), then
--     the SELECT groups by trip.
--   * An event spans several readings, so events are counted as distinct event numbers.
--   * MIN_BY / MAX_BY with a FILTER pick the first and last readings that HAVE a charge.
--   * powertrain and week are the same on every reading of a trip, so they are grouped on.
-- =============================================================================

WITH trip_steps AS (
    SELECT
        *,
        CASE
            WHEN NOT is_gap
            THEN (LAG(speed_kmh) OVER trip + speed_kmh) / 2D * dt_s / 3600D
        END AS distance_step_km,
        CASE
            WHEN NOT is_gap
            THEN (LAG(maf_gps) OVER trip + maf_gps) / 2D * dt_s
                / (:air_fuel_ratio * :fuel_density_g_per_l)
        END AS fuel_step_l,
        CASE
            WHEN NOT is_gap
            THEN (LAG(hv_voltage_v * hv_current_a) OVER trip + hv_voltage_v * hv_current_a)
                / 2D * dt_s / 3600000D
        END AS energy_step_kwh
    FROM trip_readings
    WINDOW trip AS (PARTITION BY veh_id, trip_id ORDER BY offset_ms)
)

SELECT
    veh_id,
    trip_id,
    powertrain,
    week,
    MIN(event_ts) AS start_ts,
    MAX(event_ts) AS end_ts,
    (MAX(offset_ms) - MIN(offset_ms)) / 1000D AS duration_s,
    COUNT(*) AS readings,
    SUM(distance_step_km) AS distance_km,
    MAX(speed_kmh) AS max_speed_kmh,
    COALESCE(SUM(dt_s) FILTER (WHERE speed_kmh = 0 AND rpm > 0 AND NOT is_gap), 0D) AS idle_s,
    SUM(fuel_step_l) AS fuel_l,
    -SUM(energy_step_kwh) AS energy_kwh,
    COUNT(DISTINCT harsh_event_no) FILTER (WHERE harsh_type = 'brake') AS harsh_brakes,
    COUNT(DISTINCT harsh_event_no) FILTER (WHERE harsh_type = 'accel') AS harsh_accels,
    MIN_BY(hv_soc_pct, offset_ms) FILTER (WHERE hv_soc_pct IS NOT NULL) AS soc_start_pct,
    MAX_BY(hv_soc_pct, offset_ms) FILTER (WHERE hv_soc_pct IS NOT NULL) AS soc_end_pct,
    COUNT(*) FILTER (WHERE SIZE(dq_flags) > 0) AS dq_flagged_readings
FROM trip_steps
GROUP BY veh_id, trip_id, powertrain, week
