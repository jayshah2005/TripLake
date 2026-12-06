-- =============================================================================
-- dim_hour: one row per hour of the day, 0-23 (PostgreSQL)
-- =============================================================================
-- Run by:     triplake.warehouse.create_tables()
--
-- Time of day is its own small dimension instead of a column of dim_date: 24 rows instead
-- of 24 × 395, and "rush hour" is defined once. A trip's hour is the hour it started.
--
-- Design notes:
--   * hour_key IS the hour (0-23): fixed reference data with an obvious natural value.
--   * Rush hour = 7:00-8:59 and 16:00-17:59. It says nothing about the day: combine with
--     dim_date.is_weekend for "weekday rush hour".
-- =============================================================================

CREATE TABLE IF NOT EXISTS dw.dim_hour (
    hour_key     SMALLINT PRIMARY KEY CHECK (hour_key BETWEEN 0 AND 23),
    daypart      TEXT     NOT NULL
        CHECK (daypart IN ('night', 'morning', 'midday', 'afternoon', 'evening')),
    is_rush_hour BOOLEAN  NOT NULL
);

COMMENT ON TABLE dw.dim_hour IS 'One row per hour of the day; a trip''s hour is its start hour';

INSERT INTO dw.dim_hour (hour_key, daypart, is_rush_hour)
SELECT
    hour,
    CASE
        WHEN hour < 6 THEN 'night'
        WHEN hour < 10 THEN 'morning'
        WHEN hour < 15 THEN 'midday'
        WHEN hour < 19 THEN 'afternoon'
        ELSE 'evening'
    END,
    hour IN (7, 8, 16, 17)
FROM generate_series(0, 23) AS g (hour)
ON CONFLICT (hour_key) DO NOTHING;
