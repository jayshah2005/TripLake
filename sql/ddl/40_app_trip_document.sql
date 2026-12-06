-- =============================================================================
-- app: trip documents (JSONB) and their geography (PostGIS) (PostgreSQL)
-- =============================================================================
-- Run by:     triplake.warehouse.create_tables(); filled by sql/load/40_* and 41_*
-- Tested by:  tests/test_documents.py
--
-- dw answers questions ACROSS trips (sum, group, compare). app serves ONE trip at a time,
-- the way an app screen would ask for it: "show me trip 1563 of car 5, on a map". Same
-- source (staging), different shape, chosen for a different access pattern.
--
-- GRAIN: app.trip_document is one trip; app.harsh_event_point is one harsh event.
--
-- Design notes:
--   * doc JSONB holds the trip as one nested document: vehicle, trip summary, the
--     powertrain's own signals, and its harsh events as an embedded array. Reading a trip
--     is one primary-key lookup, no joins. That's EMBEDDING (document model) vs the JOINS
--     of the star schema, inside one database.
--   * signals vary by powertrain: an EV has energy and charge but no fuel, an ICE car has
--     fuel and no battery. In dw that's NULL columns; here the key is simply absent
--     (jsonb_strip_nulls in the load), and `?` asks "does this document have the key".
--     That's the flexibility side of structure vs flexibility.
--   * JSONB, not JSON: JSONB is parsed once into a binary form (keys sorted, duplicates
--     removed), so operators and GIN indexes work on it. JSON keeps the text as typed.
--   * route is geography(LineString, 4326): GPS longitude/latitude (SRID 4326 = WGS 84)
--     on the round earth, so ST_DWithin and ST_Distance take and return METRES.
--     geometry would treat degrees as flat x/y units: 0.003 "units" of what?
--   * route is NULL for 3 trips whose GPS track had fewer than 2 usable points.
--   * GiST indexes (not B-tree) on the shapes: a GiST index stores each shape's bounding
--     box in a tree of boxes, so "within 300 m of here" skips every far-away trip.
--   * harsh_event_point duplicates the events' positions out of the document on purpose:
--     a GiST index can't reach inside a JSONB array. ON DELETE CASCADE: when the load
--     deletes a stale trip, its event points go with it.
--   * No foreign key to dw: app is loaded from staging, like dw, and the two are
--     reconciled by counts (notebook 03), so either can be rebuilt alone.
-- =============================================================================

CREATE TABLE IF NOT EXISTS app.trip_document (
    veh_id    INTEGER                     NOT NULL,
    trip_id   INTEGER                     NOT NULL,
    doc       JSONB                       NOT NULL CHECK (jsonb_typeof(doc) = 'object'),
    route     GEOGRAPHY(LINESTRING, 4326),
    loaded_at TIMESTAMPTZ                 NOT NULL DEFAULT now(),
    PRIMARY KEY (veh_id, trip_id)
);

COMMENT ON TABLE app.trip_document IS
    'One JSONB document per trip (vehicle, trip, signals, events) plus its route';

CREATE INDEX IF NOT EXISTS trip_document_route_idx ON app.trip_document USING GIST (route);

CREATE TABLE IF NOT EXISTS app.harsh_event_point (
    veh_id     INTEGER                NOT NULL,
    trip_id    INTEGER                NOT NULL,
    event_no   INTEGER                NOT NULL,
    event_type TEXT                   NOT NULL CHECK (event_type IN ('brake', 'accel')),
    event_ts   TIMESTAMP              NOT NULL,
    speed_kmh  DOUBLE PRECISION,
    location   GEOGRAPHY(POINT, 4326) NOT NULL,
    PRIMARY KEY (veh_id, trip_id, event_no),
    FOREIGN KEY (veh_id, trip_id) REFERENCES app.trip_document (veh_id, trip_id)
        ON DELETE CASCADE
);

COMMENT ON TABLE app.harsh_event_point IS 'One point per harsh event, for spatial queries';

CREATE INDEX IF NOT EXISTS harsh_event_point_location_idx
    ON app.harsh_event_point USING GIST (location);
