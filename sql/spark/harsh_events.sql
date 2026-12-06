-- =============================================================================
-- Harsh-event markers: which readings belong to a harsh brake or acceleration (Spark SQL)
-- =============================================================================
-- A harsh EVENT is a run of consecutive harsh readings of the same type in one trip
-- (a hard stop lasts 2-4 s, so it spans several readings). This is the classic
-- "gaps and islands" pattern: mark where each island starts, then number the islands
-- with a running total of the starts.
--
-- Called by:  triplake.features.add_harsh_events(spark, silver)
-- Tested by:  tests/test_features.py
--
-- Input (temp view registered by triplake.features):
--   silver_signals: silver readings, with accel_ms2 measured between real speed updates
--     (trip_steps.sql)
--
-- Parameters (from config):
--   :harsh_brake_ms2           a reading is a harsh brake at or below this (-3.0)
--   :harsh_accel_ms2           a harsh acceleration at or above this (2.5)
--   :max_plausible_accel_ms2   beyond ±this (~1 g) a speed jump is a sensor glitch (10.0)
--
-- Output: every input row and column, followed by
--   harsh_type       STRING   'brake', 'accel', or NULL when the reading isn't harsh
--   harsh_event_no   INT      the event's number within the trip (1, 2, ...); NULL when
--                            the reading isn't harsh. Brakes and accels share the numbering
--
-- Design notes:
--   * Events, not readings: VED rows arrive every 0.1-1 s depending on the vehicle, so
--     counting harsh READINGS would rate a car by its logger speed, not its driving.
--   * An island starts on a harsh reading whose previous reading had a different
--     harsh_type (or none). IS DISTINCT FROM treats NULL as a value: 'brake' vs NULL
--     is distinct, NULL vs NULL is not.
--   * The running SUM over `ROWS UNBOUNDED PRECEDING` counts starts so far: every
--     reading of the same island gets the same number.
-- =============================================================================

WITH typed AS (
    SELECT
        *,
        CASE
            WHEN ABS(accel_ms2) > :max_plausible_accel_ms2 THEN NULL
            WHEN accel_ms2 <= :harsh_brake_ms2 THEN 'brake'
            WHEN accel_ms2 >= :harsh_accel_ms2 THEN 'accel'
        END AS harsh_type
    FROM silver_signals
),

starts AS (
    SELECT
        *,
        harsh_type IS NOT NULL
            AND harsh_type IS DISTINCT FROM LAG(harsh_type) OVER trip AS starts_event
    FROM typed
    WINDOW trip AS (PARTITION BY veh_id, trip_id ORDER BY offset_ms)
)

SELECT
    * EXCEPT (starts_event),
    CASE
        WHEN harsh_type IS NOT NULL
        THEN CAST(SUM(CASE WHEN starts_event THEN 1 ELSE 0 END) OVER running AS INT)
    END AS harsh_event_no
FROM starts
WINDOW running AS (
    PARTITION BY veh_id, trip_id
    ORDER BY offset_ms
    ROWS UNBOUNDED PRECEDING
)
