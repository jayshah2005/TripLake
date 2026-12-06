-- =============================================================================
-- dim_vehicle: one row per vehicle (PostgreSQL)
-- =============================================================================
-- Run by:     triplake.warehouse.create_tables(); filled by sql/load/10_dim_vehicle.sql
--
-- Design notes:
--   * vehicle_key is a SURROGATE key: a meaningless number the warehouse owns. Facts join
--     on it, not on VED's veh_id. If a second dataset arrived with its own vehicle ids, or
--     VED renumbered, the facts wouldn't change. veh_id stays as the NATURAL key (UNIQUE):
--     the load looks vehicles up by it.
--   * GENERATED ALWAYS AS IDENTITY: Postgres assigns the number, and an INSERT that tries
--     to set it is an error, so nobody can invent keys by hand.
--   * SCD Type 1 (see the load file): a changed attribute overwrites the old value; history
--     isn't kept. Fine here: a car's engine doesn't change during the study.
--   * displacement_l is NUMERIC(3, 1): exact litres (2.4, not 2.39999...).
-- =============================================================================

CREATE TABLE IF NOT EXISTS dw.dim_vehicle (
    vehicle_key       INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    veh_id            INTEGER      NOT NULL UNIQUE,
    powertrain        TEXT         NOT NULL CHECK (powertrain IN ('ICE', 'HEV', 'PHEV', 'EV')),
    vehicle_class     TEXT,
    cylinders         SMALLINT     CHECK (cylinders > 0),
    displacement_l    NUMERIC(3, 1) CHECK (displacement_l > 0),
    aspiration        TEXT,
    fuel_system       TEXT         NOT NULL,
    transmission_type TEXT,
    gears             SMALLINT     CHECK (gears > 0),
    drive_wheels      TEXT,
    weight_lb         INTEGER      CHECK (weight_lb > 0),
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT now()
);

COMMENT ON TABLE dw.dim_vehicle IS 'One row per VED vehicle (SCD Type 1); natural key veh_id';
