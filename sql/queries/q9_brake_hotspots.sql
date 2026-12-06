-- =============================================================================
-- Q9: harsh-braking hotspots (PostgreSQL, PostGIS)
-- =============================================================================
-- Run with:   python -c "from triplake import warehouse; print(warehouse.query('q9_brake_hotspots'))"
-- Tested by:  tests/test_document_queries.py (against an answer computed from the lake)
--
-- Where in Ann Arbor do cars brake hard? The map is covered with a grid of 0.002 degree
-- cells (about 220 m north-south x 165 m east-west here), each harsh brake is put in its
-- cell, and the cells are counted. A cell counts as a hotspot only if at least 5 different
-- vehicles braked hard in it: one driver's daily commute isn't a hotspot.
--
--   column    type              meaning
--   lon       DOUBLE PRECISION  the cell's centre (the grid point the events snap to)
--   lat       DOUBLE PRECISION
--   brakes    BIGINT            harsh brakes in the cell
--   vehicles  BIGINT            different vehicles among them (>= 5)
--   trips     BIGINT            different trips among them
--
-- Order: brakes descending, then lon, lat. Top 20 cells. The busiest is at
-- (-83.700, 42.230), with 236 brakes from 63 vehicles.
--
-- Design notes:
--   * ST_SnapToGrid works on geometry (degrees), not geography: location::GEOMETRY.
--   * The cells are grouped on the snapped point itself; ST_X / ST_Y read it afterwards.
--   * A trip is (veh_id, trip_id): COUNT(DISTINCT (veh_id, trip_id)) counts row values.
--   * Cells are square in degrees, not metres. Square metre cells would need
--     ST_Transform to a metric projection (UTM zone 17N, EPSG:32617) before snapping.
-- =============================================================================
WITH brake_cell AS (
    SELECT
        ST_SnapToGrid(p.location::GEOMETRY, 0.002) AS cell,
        p.veh_id,
        p.trip_id
    FROM app.harsh_event_point AS p
    WHERE p.event_type = 'brake'
)
SELECT
    ST_X(cell) AS lon,
    ST_Y(cell) AS lat,
    COUNT(*) AS brakes,
    COUNT(DISTINCT veh_id) AS vehicles,
    COUNT(DISTINCT (veh_id, trip_id)) AS trips
FROM brake_cell
GROUP BY cell
HAVING COUNT(DISTINCT veh_id) >= 5   -- one driver's daily commute isn't a hotspot
ORDER BY brakes DESC, lon, lat
LIMIT 20;
