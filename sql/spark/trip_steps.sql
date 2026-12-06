-- =============================================================================
-- Per-trip window step: time step, acceleration, battery change, logger gaps (Spark SQL)
-- =============================================================================
-- Compares every reading with the previous reading of the same trip, so silver
-- carries what the trip features (gold) and the soc_jump DQ rule need.
--
-- Called by:  triplake.transform.add_trip_steps(spark, base)
-- Tested by:  tests/test_trip_steps.py
--
-- Input (temp view registered by triplake.transform):
--   signals_base: one row per sensor reading. Columns used here:
--     veh_id INT, trip_id INT   a trip is the pair; trip_id alone repeats across vehicles
--     offset_ms BIGINT          milliseconds since the trip started
--     speed_kmh DOUBLE          km/h (can be NULL)
--     hv_soc_pct DOUBLE         battery state of charge, % (NULL for cars without one)
--
-- Parameters (bound from config by transform.add_trip_steps):
--   :max_gap_s               logger-gap threshold in seconds (MAX_INTEGRATION_GAP_S = 10)
--   :accel_lookback_min_ms   acceleration looks back at least this far (1,000 ms) ...
--   :accel_lookback_max_ms   ... and at most this far (3,000 ms)
--
-- Output: every input row and column, unchanged, followed by
--   dt_s            DOUBLE    seconds since the previous reading (NULL on a trip's first)
--   accel_ms2       DOUBLE    change in speed per second, in m/s² (km/h ÷ 3.6 = m/s),
--                             measured between real speed updates 1-3 s apart and carried
--                             onto the repeated rows in between. NULL when unknown (no update
--                             1-3 s earlier, speed missing, or after a logger gap); 0 when the
--                             speed hasn't changed for 3 s or more (constant speed)
--   soc_change_pct  DOUBLE    change in hv_soc_pct since the previous reading
--   is_gap          BOOLEAN   TRUE when dt_s > :max_gap_s; never NULL
--
-- Design notes:
--   * PARTITION BY veh_id AND trip_id: trip_id alone would mix different cars' trips.
--     ORDER BY offset_ms gives "previous" a meaning; rows have no order of their own.
--   * Acceleration does NOT use the previous row. VED rows are sample-and-hold: a row is
--     written whenever any sensor updates, and the others repeat their last value. Speed
--     updates every ~1.1 s (1 in 10 gaps is 3 s or more), so most rows carry a COPY of an
--     older speed with a newer offset_ms. Measuring against a copy divides the change by
--     too short a time: before this fix ~85% of harsh accelerations were artifacts
--     (docs/data_quality.md). So, in four steps:
--       marked          a row is a real speed update when its speed differs from the
--                       previous row's (IS DISTINCT FROM: NULL-safe)
--       with_reference  the last real update 1-3 s earlier: a RANGE frame over offset_ms,
--                       LAST_VALUE ... IGNORE NULLS skips the rows that aren't updates
--       at_updates      the acceleration between the two updates
--       carried         every row takes the latest update's value (a held row is still
--                       part of the same brake), for at most 3 s
--   * Why a minimum (1 s) and not just "the last update within 3 s": the frame needs an
--     end before the current row, or an update row would find ITSELF (0 km/h over 0 s).
--     Real speed updates are rarely closer than 1 s anyway (0.5% of them, one week of
--     silver), so the minimum is a safeguard: it stops a whole-km/h rounding step from
--     being divided by a fraction of a second. The real-update rule does the main work.
--   * NAMED_STRUCT keeps offset and speed of the SAME reference row together in one value.
--   * dt_s and soc_change_pct still use the previous row: time and battery charge have no
--     hold problem that matters here. All windows share the same PARTITION BY / ORDER BY,
--     so Spark shuffles and sorts once (one Exchange, one Sort in explain()).
--   * NULL arithmetic handles the edge cases: on a trip's first reading LAG is NULL, so
--     dt_s and soc_change_pct are NULL with no special code. is_gap is the exception:
--     the comparison would be NULL there, so CASE turns it into FALSE.
--   * Helper columns are dropped with SELECT * EXCEPT (...), so the output is exactly the
--     input columns plus the four new ones.
--   * 1000D and 3.6D are DOUBLE literals; 1000.0 would be a DECIMAL in Spark SQL.
--   * The thresholds are bound parameters, so they live only in config.
-- =============================================================================

WITH marked AS (
    SELECT
        *,
        (offset_ms - LAG(offset_ms) OVER trip) / 1000D AS dt_s,
        speed_kmh IS DISTINCT FROM LAG(speed_kmh) OVER trip AS speed_updated
    FROM signals_base
    WINDOW trip AS (PARTITION BY veh_id, trip_id ORDER BY offset_ms)
),

with_reference AS (
    SELECT
        *,
        LAST_VALUE(
            CASE
                WHEN speed_updated
                THEN NAMED_STRUCT('offset_ms', offset_ms, 'speed_kmh', speed_kmh)
            END
        ) IGNORE NULLS OVER lookback AS reference
    FROM marked
    WINDOW lookback AS (
        PARTITION BY veh_id, trip_id
        ORDER BY offset_ms
        RANGE BETWEEN :accel_lookback_max_ms PRECEDING AND :accel_lookback_min_ms PRECEDING
    )
),

at_updates AS (
    SELECT
        *,
        CASE
            WHEN speed_updated
            THEN NAMED_STRUCT(
                'offset_ms', offset_ms,
                'accel_ms2', (speed_kmh - reference.speed_kmh)
                    / 3.6D
                    / ((offset_ms - reference.offset_ms) / 1000D)
            )
        END AS speed_update
    FROM with_reference
),

carried AS (
    SELECT
        *,
        LAST_VALUE(speed_update) IGNORE NULLS OVER (
            PARTITION BY veh_id, trip_id
            ORDER BY offset_ms
            ROWS UNBOUNDED PRECEDING
        ) AS last_update
    FROM at_updates
)

SELECT
    * EXCEPT (speed_updated, reference, speed_update, last_update),
    CASE
        WHEN speed_kmh IS NULL OR dt_s > :max_gap_s THEN NULL
        WHEN offset_ms - last_update.offset_ms < :accel_lookback_max_ms
            THEN last_update.accel_ms2
        ELSE 0D
    END AS accel_ms2,
    hv_soc_pct - LAG(hv_soc_pct) OVER trip AS soc_change_pct,
    CASE WHEN dt_s > :max_gap_s THEN TRUE ELSE FALSE END AS is_gap
FROM carried
WINDOW trip AS (PARTITION BY veh_id, trip_id ORDER BY offset_ms)
