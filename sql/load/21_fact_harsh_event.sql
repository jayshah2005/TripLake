-- =============================================================================
-- Load fact_harsh_event from staging.harsh_event (PostgreSQL)
-- =============================================================================
-- Run by:     triplake.warehouse.load() (after dim_vehicle is loaded)
-- Tested by:  tests/test_warehouse.py
--
-- Two statements, one transaction (warehouse.run_file commits once at the end):
--   1. UPSERT every staged event, looking up its dimension keys.
--   2. DELETE events that are no longer in staging.
--
-- Design notes:
--   * Key lookups: vehicle_key by veh_id, date_key by the event's date, hour_key is just
--     the hour. INNER JOINs drop an event whose vehicle or date has no dimension row, so
--     warehouse.build() reconciles counts: fact rows must equal staged rows.
--   * Why step 2: an upsert only adds and updates. When the acceleration fix cut the
--     events from 144,091 to 55,060, an upsert-only load would have kept the 89,031
--     stale events forever. The anti-join (NOT EXISTS) removes them.
-- =============================================================================

INSERT INTO dw.fact_harsh_event AS f (
    veh_id, trip_id, event_no, vehicle_key, date_key, hour_key, event_type, event_ts,
    offset_ms, duration_s, peak_accel_ms2, speed_kmh, lat, lon
)
SELECT
    e.veh_id,
    e.trip_id,
    e.event_no,
    v.vehicle_key,
    d.date_key,
    EXTRACT(HOUR FROM e.event_ts),
    e.event_type,
    e.event_ts,
    e.offset_ms,
    e.duration_s,
    e.peak_accel_ms2,
    e.speed_kmh,
    e.lat,
    e.lon
FROM staging.harsh_event AS e
INNER JOIN dw.dim_vehicle AS v ON v.veh_id = e.veh_id
INNER JOIN dw.dim_date AS d ON d.date = e.event_ts::DATE
ON CONFLICT (veh_id, trip_id, event_no) DO UPDATE SET
    vehicle_key = EXCLUDED.vehicle_key,
    date_key = EXCLUDED.date_key,
    hour_key = EXCLUDED.hour_key,
    event_type = EXCLUDED.event_type,
    event_ts = EXCLUDED.event_ts,
    offset_ms = EXCLUDED.offset_ms,
    duration_s = EXCLUDED.duration_s,
    peak_accel_ms2 = EXCLUDED.peak_accel_ms2,
    speed_kmh = EXCLUDED.speed_kmh,
    lat = EXCLUDED.lat,
    lon = EXCLUDED.lon,
    loaded_at = now();

DELETE FROM dw.fact_harsh_event AS f
WHERE NOT EXISTS (
    SELECT 1
    FROM staging.harsh_event AS e
    WHERE e.veh_id = f.veh_id AND e.trip_id = f.trip_id AND e.event_no = f.event_no
);
