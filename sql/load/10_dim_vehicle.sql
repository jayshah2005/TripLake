-- =============================================================================
-- Load dim_vehicle from staging.vehicle: an SCD Type 1 upsert (PostgreSQL)
-- =============================================================================
-- Run by:     triplake.warehouse.load()
-- Tested by:  tests/test_warehouse.py
--
-- UPSERT = INSERT ... ON CONFLICT: a new veh_id is inserted (and gets a new vehicle_key);
-- an existing one is UPDATED in place, so its vehicle_key never changes and the facts that
-- point at it stay valid. That's what makes the load safe to re-run.
--
-- Design notes:
--   * EXCLUDED is the row the INSERT tried to add; `d` is the row already in the table.
--   * SCD Type 1: the new value overwrites the old one, no history. (Type 2 would close the
--     old row and add a new one with a new vehicle_key and valid-from/to dates.)
--   * The WHERE ... IS DISTINCT FROM skips rows whose attributes didn't change, so updated_at
--     means "last really changed", and a re-run writes nothing. Comparing two row values
--     at once is NULL-safe with IS DISTINCT FROM.
--   * displacement_l DOUBLE → NUMERIC(3, 1): the assignment rounds to one decimal.
-- =============================================================================

INSERT INTO dw.dim_vehicle AS d (
    veh_id, powertrain, vehicle_class, cylinders, displacement_l, aspiration, fuel_system,
    transmission_type, gears, drive_wheels, weight_lb
)
SELECT
    veh_id, powertrain, vehicle_class, cylinders, displacement_l, aspiration, fuel_system,
    transmission_type, gears, drive_wheels, weight_lb
FROM staging.vehicle
ON CONFLICT (veh_id) DO UPDATE SET
    powertrain = EXCLUDED.powertrain,
    vehicle_class = EXCLUDED.vehicle_class,
    cylinders = EXCLUDED.cylinders,
    displacement_l = EXCLUDED.displacement_l,
    aspiration = EXCLUDED.aspiration,
    fuel_system = EXCLUDED.fuel_system,
    transmission_type = EXCLUDED.transmission_type,
    gears = EXCLUDED.gears,
    drive_wheels = EXCLUDED.drive_wheels,
    weight_lb = EXCLUDED.weight_lb,
    updated_at = now()
WHERE (
    d.powertrain, d.vehicle_class, d.cylinders, d.displacement_l, d.aspiration, d.fuel_system,
    d.transmission_type, d.gears, d.drive_wheels, d.weight_lb
) IS DISTINCT FROM (
    EXCLUDED.powertrain, EXCLUDED.vehicle_class, EXCLUDED.cylinders, EXCLUDED.displacement_l,
    EXCLUDED.aspiration, EXCLUDED.fuel_system, EXCLUDED.transmission_type, EXCLUDED.gears,
    EXCLUDED.drive_wheels, EXCLUDED.weight_lb
);
