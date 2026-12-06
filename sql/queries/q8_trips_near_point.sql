-- =============================================================================
-- Q8: trips that passed near a place (PostgreSQL, PostGIS)
-- =============================================================================
-- Run with:   python -c "from triplake import warehouse; print(warehouse.query('q8_trips_near_point',
--                 {'lon': -83.7487, 'lat': 42.2658, 'radius_m': 300}))"   # Michigan Stadium
-- Tested by:  tests/test_document_queries.py (against ST_Distance on every route, and the plan
--             must use the GiST index)
--
-- Which trips' routes came within radius_m metres of a point? Parameters: %(lon)s,
-- %(lat)s (GPS degrees) and %(radius_m)s (metres).
--
--   column      type       meaning
--   veh_id      INTEGER
--   trip_id     INTEGER
--   powertrain  TEXT       doc -> vehicle -> powertrain
--   start_ts    TIMESTAMP  doc -> trip -> start_ts
--   closest_m   NUMERIC    the route's closest approach to the point, metres, 1 decimal
--
-- Order: closest_m, then veh_id, trip_id. Michigan Stadium at 300 m: 2,611 trips.
--
-- Design notes:
--   * The point is built once, in a one-row CTE. Longitude comes first.
--   * Routes are geography, so distances are metres on the earth's surface.
--   * ST_DWithin filters and can use the GiST index on route; ST_Distance gives the same
--     rows but would measure every route, so it is used only for the closest_m column.
--   * ROUND(double, 1) doesn't exist in Postgres: hence the cast to NUMERIC.
-- =============================================================================
WITH here AS (
    SELECT ST_SetSRID(ST_MakePoint(%(lon)s, %(lat)s), 4326)::GEOGRAPHY AS point
)
SELECT
    d.veh_id,
    d.trip_id,
    d.doc -> 'vehicle' ->> 'powertrain' AS powertrain,
    (d.doc -> 'trip' ->> 'start_ts')::TIMESTAMP AS start_ts,
    ROUND(ST_Distance(d.route, h.point)::NUMERIC, 1) AS closest_m
FROM app.trip_document AS d
CROSS JOIN here AS h
-- ST_DWithin can use the GiST index on route; ST_Distance only measures the rows it keeps
WHERE ST_DWithin(d.route, h.point, %(radius_m)s)
ORDER BY closest_m, d.veh_id, d.trip_id;
