-- =============================================================================
-- Q7: replay one trip (PostgreSQL, JSONB + PostGIS)
-- =============================================================================
-- Run with:   python -c "from triplake import warehouse; print(warehouse.query('q7_trip_replay',
--                 {'veh_id': 5, 'trip_id': 1563}).trip[0])"
-- Tested by:  tests/test_document_queries.py
--
-- What an app needs to draw one trip on a map: the whole document plus its route, as one
-- JSON object, from one primary-key lookup with no joins. Parameters: %(veh_id)s and
-- %(trip_id)s, filled in by psycopg (never pasted into the SQL text, which would allow
-- SQL injection).
--
--   column  type   meaning
--   trip    JSONB  the document's keys (doc_version, vehicle, trip, signals, events)
--                  plus "route": the route as GeoJSON
--                  ({"type": "LineString", "coordinates": [[lon, lat], ...]}),
--                  or JSON null for the 3 trips without a route
--
-- One row for a trip that exists, no rows for one that doesn't.
--
-- Design notes:
--   * ST_AsGeoJSON returns TEXT, cast to JSONB; || merges it into the stored document.
-- =============================================================================
SELECT d.doc || jsonb_build_object('route', ST_AsGeoJSON(d.route)::JSONB) AS trip
FROM app.trip_document AS d
WHERE d.veh_id = %(veh_id)s AND d.trip_id = %(trip_id)s;
