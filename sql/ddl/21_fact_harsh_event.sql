-- =============================================================================
-- fact_harsh_event: one row per harsh brake or acceleration (PostgreSQL)
-- =============================================================================
-- Run by:     triplake.warehouse.create_tables(); filled by sql/load/21_fact_harsh_event.sql
--
-- GRAIN: one harsh event (a run of harsh readings, gold/trip_events). A trip has 0..n.
--
-- Design notes:
--   * A FACT CONSTELLATION: fact_trip and fact_harsh_event share the same (conformed)
--     dimensions, so "harsh brakes per 100 km by daypart" can combine both facts through
--     dim_hour without the facts referencing each other.
--   * (veh_id, trip_id, event_no) are DEGENERATE dimensions: identifiers that live on the
--     fact with no dimension table of their own. They're the natural key, and
--     (veh_id, trip_id) joins an event to its trip when a question needs both.
--   * The CHECK on peak_accel_ms2 involves two columns: a brake must decelerate, an
--     acceleration must accelerate. A load that mixed them up would fail here.
--   * No CHECK (offset_ms >= 0): 4 VED trips (2,702 readings) have offsets before 0, one
--     from -27.6 min (docs/data_quality.md). event_ts and the order are still right. An
--     earlier version had the CHECK, and it rejected 8 real events on the first load.
--   * lat/lon stay plain numbers in the star schema; app.harsh_event_point turns them into PostGIS points.
-- =============================================================================

CREATE TABLE IF NOT EXISTS dw.fact_harsh_event (
    event_key      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    veh_id         INTEGER          NOT NULL,
    trip_id        INTEGER          NOT NULL,
    event_no       INTEGER          NOT NULL CHECK (event_no > 0),
    vehicle_key    INTEGER          NOT NULL REFERENCES dw.dim_vehicle (vehicle_key),
    date_key       INTEGER          NOT NULL REFERENCES dw.dim_date (date_key),
    hour_key       SMALLINT         NOT NULL REFERENCES dw.dim_hour (hour_key),
    event_type     TEXT             NOT NULL CHECK (event_type IN ('brake', 'accel')),
    event_ts       TIMESTAMP        NOT NULL,
    offset_ms      BIGINT           NOT NULL,   -- can be < 0: see the design notes
    duration_s     DOUBLE PRECISION NOT NULL CHECK (duration_s >= 0),
    peak_accel_ms2 DOUBLE PRECISION NOT NULL,
    speed_kmh      DOUBLE PRECISION CHECK (speed_kmh >= 0),
    lat            DOUBLE PRECISION CHECK (lat BETWEEN -90 AND 90),
    lon            DOUBLE PRECISION CHECK (lon BETWEEN -180 AND 180),
    loaded_at      TIMESTAMPTZ      NOT NULL DEFAULT now(),
    UNIQUE (veh_id, trip_id, event_no),
    CHECK (
        (event_type = 'brake' AND peak_accel_ms2 < 0)
        OR (event_type = 'accel' AND peak_accel_ms2 > 0)
    )
);

COMMENT ON TABLE dw.fact_harsh_event IS 'One row per harsh brake/acceleration event';

CREATE INDEX IF NOT EXISTS fact_harsh_event_vehicle_key_idx ON dw.fact_harsh_event (vehicle_key);
CREATE INDEX IF NOT EXISTS fact_harsh_event_date_key_idx ON dw.fact_harsh_event (date_key);
