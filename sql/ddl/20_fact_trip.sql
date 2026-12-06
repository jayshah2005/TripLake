-- =============================================================================
-- fact_trip: one row per trip (PostgreSQL)
-- =============================================================================
-- Run by:     triplake.warehouse.create_tables() (after the dimensions, 10-13_*.sql);
--             filled by sql/load/20_fact_trip.sql
-- Tested by:  tests/test_fact_trip.py (inserts rows that break each rule and expects
--             Postgres to reject them)
--
-- GRAIN: one trip. Natural key (veh_id, trip_id), unique; trip_key is the surrogate key.
-- Every column is a fact of that one trip or a key to one of the four dimensions.
--
-- Design notes:
--   * Every rule the data must meet is a constraint, so a bad load fails instead of
--     storing bad rows (schema-on-write).
--   * A CHECK passes on NULL: `fuel_l >= 0` still allows an EV's NULL fuel. NOT NULL is
--     the separate rule. Expected NULLs: distance_km (7 trips have no speed at all),
--     fuel_l (no air-flow data, e.g. EVs), temp_band_key (days without a temperature).
--   * energy_kwh may be negative: a hybrid can end a trip with more charge than it started.
--   * idle_s may exceed duration_s by 1 ms: a sum of doubles can come out as
--     914.0000000000003 for a 914 s trip.
--   * Battery charge and fuel cost are NUMERIC: exact decimals, and sensor noise like
--     100.000031 % rounds to 100.00 on insert.
--   * Indexes on vehicle_key and date_key, the joins every query makes. Postgres indexes a
--     PRIMARY KEY and a UNIQUE constraint itself, but never a foreign key column.
--   * Idempotent: CREATE ... IF NOT EXISTS.
-- =============================================================================

CREATE TABLE IF NOT EXISTS dw.fact_trip (
    trip_key            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    veh_id              INTEGER          NOT NULL,
    trip_id             INTEGER          NOT NULL,
    vehicle_key         INTEGER          NOT NULL REFERENCES dw.dim_vehicle (vehicle_key),
    date_key            INTEGER          NOT NULL REFERENCES dw.dim_date (date_key),
    hour_key            SMALLINT         NOT NULL REFERENCES dw.dim_hour (hour_key),
    temp_band_key       SMALLINT         REFERENCES dw.dim_temp_band (temp_band_key),
    start_ts            TIMESTAMP        NOT NULL,
    end_ts              TIMESTAMP        NOT NULL,
    duration_s          DOUBLE PRECISION NOT NULL,
    readings            INTEGER          NOT NULL,
    distance_km         DOUBLE PRECISION,
    max_speed_kmh       DOUBLE PRECISION,
    idle_s              DOUBLE PRECISION NOT NULL,
    fuel_l              DOUBLE PRECISION,
    energy_kwh          DOUBLE PRECISION,  -- negative allowed (hybrid can gain charge)
    harsh_brakes        INTEGER          NOT NULL,
    harsh_accels        INTEGER          NOT NULL,
    soc_start_pct       NUMERIC(5, 2),
    soc_end_pct         NUMERIC(5, 2),
    temp_c              DOUBLE PRECISION,
    fuel_cost_usd       NUMERIC(8, 2),
    dq_flagged_readings INTEGER          NOT NULL,
    loaded_at           TIMESTAMPTZ      NOT NULL DEFAULT now(),

    UNIQUE (veh_id, trip_id),

    CHECK (end_ts >= start_ts),
    CHECK (duration_s >= 0),
    CHECK (readings > 0),
    CHECK (distance_km >= 0),                          -- NULL distance still passes
    CHECK (idle_s >= 0 AND idle_s <= duration_s + 0.001),
    CHECK (fuel_l >= 0),                               -- NULL fuel (e.g. EV) still passes
    CHECK (harsh_brakes >= 0),
    CHECK (harsh_accels >= 0),
    CHECK (soc_start_pct BETWEEN 0 AND 100),           -- NULL SOC still passes
    CHECK (soc_end_pct BETWEEN 0 AND 100),
    CHECK (fuel_cost_usd >= 0),
    CHECK (dq_flagged_readings BETWEEN 0 AND readings)
);

COMMENT ON TABLE dw.fact_trip IS 'One row per trip; natural key (veh_id, trip_id)';

CREATE INDEX IF NOT EXISTS fact_trip_vehicle_key_idx ON dw.fact_trip (vehicle_key);
CREATE INDEX IF NOT EXISTS fact_trip_date_key_idx ON dw.fact_trip (date_key);