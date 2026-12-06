-- =============================================================================
-- dim_date: one row per calendar day (PostgreSQL)
-- =============================================================================
-- Run by:     triplake.warehouse.create_tables()
-- Tested by:  tests/test_warehouse.py
--
-- A date dimension turns "which days were weekends, holidays, winter?" into a join instead
-- of logic repeated in every query. It's generated, not loaded: the calendar doesn't come
-- from the data. It covers VED's whole range (Nov 2017 - Nov 2018), including days with no
-- trips, so a "trips per day" report can show the zeros.
--
-- Design notes:
--   * date_key is a "smart" key, yyyymmdd (20180115): readable in a fact row, sorts like
--     the date, and any tool can compute it from a timestamp. The one exception to
--     meaningless surrogate keys, because a date never changes.
--   * is_holiday is a GENERATED column: computed from holiday_name, so the two can't disagree.
--   * Seasons are meteorological (Dec-Feb winter, ...): whole months, simple to explain.
--   * Idempotent: CREATE ... IF NOT EXISTS, and ON CONFLICT DO NOTHING skips existing days.
-- =============================================================================

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key        INTEGER  PRIMARY KEY,           -- yyyymmdd
    date            DATE     NOT NULL UNIQUE,
    year            SMALLINT NOT NULL,
    quarter         SMALLINT NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    month           SMALLINT NOT NULL CHECK (month BETWEEN 1 AND 12),
    month_name      TEXT     NOT NULL,
    iso_day_of_week SMALLINT NOT NULL CHECK (iso_day_of_week BETWEEN 1 AND 7),  -- 1 = Monday
    day_name        TEXT     NOT NULL,
    is_weekend      BOOLEAN  NOT NULL,
    season          TEXT     NOT NULL CHECK (season IN ('winter', 'spring', 'summer', 'fall')),
    holiday_name    TEXT,                           -- US federal holiday (observed), else NULL
    is_holiday      BOOLEAN  NOT NULL GENERATED ALWAYS AS (holiday_name IS NOT NULL) STORED
);

COMMENT ON TABLE dw.dim_date IS 'One row per day, 2017-11-01 to 2018-11-30; date_key = yyyymmdd';

WITH days AS (
    SELECT day::DATE AS date
    FROM generate_series(DATE '2017-11-01', DATE '2018-11-30', INTERVAL '1 day') AS g (day)
),

holidays (date, holiday_name) AS (
    VALUES
        (DATE '2017-11-10', 'Veterans Day (observed)'),
        (DATE '2017-11-23', 'Thanksgiving'),
        (DATE '2017-12-25', 'Christmas Day'),
        (DATE '2018-01-01', 'New Year''s Day'),
        (DATE '2018-01-15', 'Martin Luther King Jr. Day'),
        (DATE '2018-02-19', 'Presidents'' Day'),
        (DATE '2018-05-28', 'Memorial Day'),
        (DATE '2018-07-04', 'Independence Day'),
        (DATE '2018-09-03', 'Labor Day'),
        (DATE '2018-10-08', 'Columbus Day'),
        (DATE '2018-11-12', 'Veterans Day (observed)'),
        (DATE '2018-11-22', 'Thanksgiving')
)

INSERT INTO dw.dim_date (
    date_key, date, year, quarter, month, month_name, iso_day_of_week, day_name, is_weekend,
    season, holiday_name
)
SELECT
    TO_CHAR(d.date, 'YYYYMMDD')::INTEGER,
    d.date,
    EXTRACT(YEAR FROM d.date),
    EXTRACT(QUARTER FROM d.date),
    EXTRACT(MONTH FROM d.date),
    TO_CHAR(d.date, 'FMMonth'),                     -- FM: no padding spaces
    EXTRACT(ISODOW FROM d.date),
    TO_CHAR(d.date, 'FMDay'),
    EXTRACT(ISODOW FROM d.date) IN (6, 7),
    CASE
        WHEN EXTRACT(MONTH FROM d.date) IN (12, 1, 2) THEN 'winter'
        WHEN EXTRACT(MONTH FROM d.date) IN (3, 4, 5) THEN 'spring'
        WHEN EXTRACT(MONTH FROM d.date) IN (6, 7, 8) THEN 'summer'
        ELSE 'fall'
    END,
    h.holiday_name
FROM days AS d
LEFT JOIN holidays AS h ON h.date = d.date
ON CONFLICT (date_key) DO NOTHING;
