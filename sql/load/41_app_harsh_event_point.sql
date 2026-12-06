-- =============================================================================
-- Load app.harsh_event_point from staging.harsh_event (PostgreSQL + PostGIS)
-- =============================================================================
-- Run by:     triplake.warehouse.load() (after 40_app_trip_document.sql: the foreign key)
-- Tested by:  tests/test_documents.py
--
-- New SQL:
--   * ST_MakePoint(x, y) takes LONGITUDE first (x = east-west), then latitude. Swapping
--     them is the classic GIS bug: Ann Arbor would land in the middle of Antarctica.
--   * ST_SetSRID(..., 4326) labels the point as GPS coordinates; ::GEOGRAPHY then makes
--     distances come out in metres on the earth's surface.
--
-- No DELETE step is needed for events of deleted trips (ON DELETE CASCADE), but an event
-- can also vanish from a trip that stays, so the same anti-join as dw runs here.
-- =============================================================================

INSERT INTO app.harsh_event_point AS p (
    veh_id, trip_id, event_no, event_type, event_ts, speed_kmh, location
)
SELECT
    h.veh_id,
    h.trip_id,
    h.event_no,
    h.event_type,
    h.event_ts,
    h.speed_kmh,
    ST_SetSRID(ST_MakePoint(h.lon, h.lat), 4326)::GEOGRAPHY
FROM staging.harsh_event AS h
INNER JOIN app.trip_document AS d ON d.veh_id = h.veh_id AND d.trip_id = h.trip_id
WHERE h.lat IS NOT NULL AND h.lon IS NOT NULL
ON CONFLICT (veh_id, trip_id, event_no) DO UPDATE SET
    event_type = EXCLUDED.event_type,
    event_ts = EXCLUDED.event_ts,
    speed_kmh = EXCLUDED.speed_kmh,
    location = EXCLUDED.location;

DELETE FROM app.harsh_event_point AS p
WHERE NOT EXISTS (
    SELECT 1
    FROM staging.harsh_event AS h
    WHERE h.veh_id = p.veh_id AND h.trip_id = p.trip_id AND h.event_no = p.event_no
);
