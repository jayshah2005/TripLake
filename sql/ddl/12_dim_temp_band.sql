-- =============================================================================
-- dim_temp_band: outside-temperature bands (PostgreSQL)
-- =============================================================================
-- Run by:     triplake.warehouse.create_tables()
--
-- Each trip gets the band of its day's fleet temperature (gold/daily_weather). Bands make
-- "how does efficiency change in the cold?" a GROUP BY. VED's days range from -16 to 34 °C.
--
-- Design notes:
--   * temp_range is a RANGE TYPE (numrange): '[-10,0)' means -10 <= t < 0. A missing bound
--     is unbounded. Look a temperature up with the containment operator:
--         temp_range @> temp_c::NUMERIC
--   * The EXCLUDE constraint is a "no overlaps" rule a UNIQUE can't express: no two bands may
--     share a temperature (&& = overlaps). With half-open ranges and no gaps, every
--     temperature falls in exactly one band.
--   * temp_band_key is a small fixed number (1 = coldest) so ORDER BY temp_band_key sorts
--     the bands from cold to hot.
-- =============================================================================

CREATE TABLE IF NOT EXISTS dw.dim_temp_band (
    temp_band_key SMALLINT PRIMARY KEY,
    band_name     TEXT     NOT NULL UNIQUE,
    temp_range    NUMRANGE NOT NULL,
    EXCLUDE USING gist (temp_range WITH &&)
);

COMMENT ON TABLE dw.dim_temp_band IS 'Outside-temperature bands, °C; non-overlapping ranges';

INSERT INTO dw.dim_temp_band (temp_band_key, band_name, temp_range)
VALUES
    (1, 'severe cold (below -10 °C)', NUMRANGE(NULL, -10, '[)')),
    (2, 'freezing (-10 to 0 °C)', NUMRANGE(-10, 0, '[)')),
    (3, 'cold (0 to 10 °C)', NUMRANGE(0, 10, '[)')),
    (4, 'mild (10 to 20 °C)', NUMRANGE(10, 20, '[)')),
    (5, 'warm (20 to 30 °C)', NUMRANGE(20, 30, '[)')),
    (6, 'hot (30 °C and above)', NUMRANGE(30, NULL, '[)'))
ON CONFLICT DO NOTHING;
