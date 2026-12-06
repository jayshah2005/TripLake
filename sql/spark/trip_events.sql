-- =============================================================================
-- Harsh events: one row per event (Spark SQL)
-- =============================================================================
-- Collapses each island of harsh readings (harsh_events.sql) into one event row.
-- Loaded into the warehouse as fact_harsh_event and app.harsh_event_point (the
-- braking hotspot map).
--
-- Called by:  triplake.features.trip_events(spark)
-- Tested by:  tests/test_features.py
--
-- Input:  trip_readings: silver readings + harsh_type, harsh_event_no
-- Output: one row per (veh_id, trip_id, harsh_event_no)
--   veh_id, trip_id, event_no   the event key
--   event_type        STRING     'brake' or 'accel'
--   powertrain, week
--   event_ts          TIMESTAMP_NTZ   time of the event's first reading
--   offset_ms         BIGINT     the same, as ms since the trip started
--   duration_s        DOUBLE     first to last harsh reading (0 for a single reading)
--   peak_accel_ms2    DOUBLE     the most extreme acceleration in the event
--   speed_kmh         DOUBLE     speed at the event's first reading
--   lat, lon          DOUBLE     position at the event's first reading
--
-- Design notes:
--   * MIN_BY(x, offset_ms) = x on the event's first reading. MAX_BY(accel, ABS(accel))
--     picks the peak for both brakes (most negative) and accels (most positive).
--   * GROUP BY includes harsh_type and powertrain, which are constant within an event
--     and a trip: grouping by them costs nothing and keeps them in the output.
-- =============================================================================

SELECT
    veh_id,
    trip_id,
    harsh_event_no AS event_no,
    harsh_type AS event_type,
    powertrain,
    week,
    MIN(event_ts) AS event_ts,
    MIN(offset_ms) AS offset_ms,
    (MAX(offset_ms) - MIN(offset_ms)) / 1000D AS duration_s,
    MAX_BY(accel_ms2, ABS(accel_ms2)) AS peak_accel_ms2,
    MIN_BY(speed_kmh, offset_ms) AS speed_kmh,
    MIN_BY(lat, offset_ms) AS lat,
    MIN_BY(lon, offset_ms) AS lon
FROM trip_readings
WHERE harsh_event_no IS NOT NULL
GROUP BY veh_id, trip_id, harsh_event_no, harsh_type, powertrain, week
