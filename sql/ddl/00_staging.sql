-- =============================================================================
-- Staging: the lake's tables, loaded as they are (PostgreSQL)
-- =============================================================================
-- Run by:     triplake.warehouse.create_tables(); filled by warehouse.stage() with COPY
--
-- Staging is a landing zone, not a model: no keys, no constraints, the lake's own column
-- names. Each load TRUNCATEs and re-COPYs it, and the sql/load/ files read from here.
-- Keeping it separate means a constraint violation in dw can be investigated with SQL
-- against the exact rows that were loaded.
--
-- Each table lists only the lake columns the warehouse uses: warehouse.stage() reads
-- exactly these columns from the Parquet files, by name.
-- Timestamps are TIMESTAMP (no time zone): VED times are local wall-clock (Ann Arbor).
-- =============================================================================

CREATE TABLE IF NOT EXISTS staging.vehicle (        -- lake/silver/vehicles
    veh_id            INTEGER,
    powertrain        TEXT,
    vehicle_class     TEXT,
    cylinders         INTEGER,
    displacement_l    DOUBLE PRECISION,
    aspiration        TEXT,
    fuel_system       TEXT,
    transmission_type TEXT,
    gears             INTEGER,
    drive_wheels      TEXT,
    weight_lb         INTEGER
);

CREATE TABLE IF NOT EXISTS staging.weather (        -- lake/gold/daily_weather
    date     DATE,
    temp_c   DOUBLE PRECISION,
    vehicles BIGINT,
    readings BIGINT
);

CREATE TABLE IF NOT EXISTS staging.trip (           -- lake/gold/trip_features
    veh_id              INTEGER,
    trip_id             INTEGER,
    powertrain          TEXT,
    start_ts            TIMESTAMP,
    end_ts              TIMESTAMP,
    duration_s          DOUBLE PRECISION,
    readings            BIGINT,
    distance_km         DOUBLE PRECISION,
    max_speed_kmh       DOUBLE PRECISION,
    idle_s              DOUBLE PRECISION,
    fuel_l              DOUBLE PRECISION,
    energy_kwh          DOUBLE PRECISION,
    harsh_brakes        BIGINT,
    harsh_accels        BIGINT,
    soc_start_pct       DOUBLE PRECISION,
    soc_end_pct         DOUBLE PRECISION,
    dq_flagged_readings BIGINT,
    temp_c              DOUBLE PRECISION,
    fuel_cost_usd       DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS staging.harsh_event (    -- lake/gold/trip_events
    veh_id         INTEGER,
    trip_id        INTEGER,
    event_no       INTEGER,
    event_type     TEXT,
    event_ts       TIMESTAMP,
    offset_ms      BIGINT,
    duration_s     DOUBLE PRECISION,
    peak_accel_ms2 DOUBLE PRECISION,
    speed_kmh      DOUBLE PRECISION,
    lat            DOUBLE PRECISION,
    lon            DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS staging.trip_route (     -- lake/gold/trip_routes
    veh_id    INTEGER,
    trip_id   INTEGER,
    n_points  INTEGER,
    route_wkt TEXT                                  -- 'LINESTRING(lon lat, ...)', <= 150 points
);
