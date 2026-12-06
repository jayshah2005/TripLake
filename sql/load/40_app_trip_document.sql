-- =============================================================================
-- Load app.trip_document from staging (PostgreSQL + PostGIS)
-- =============================================================================
-- Run by:     triplake.warehouse.load()
-- Tested by:  tests/test_documents.py
--
-- Builds one JSONB document per staged trip:
--
--   {"doc_version": 1,
--    "vehicle": {"veh_id": 5, "powertrain": "HEV", "class": "Car", "displacement_l": 1.8, ...},
--    "trip":    {"start_ts": "2017-12-28T22:48:15.213", "distance_km": 21.43, "temp_c": -9.5, ...},
--    "signals": {"fuel_l": 1.437},                          <- keys depend on the powertrain
--    "events":  [{"event_no": 1, "type": "accel", "offset_s": 673.5, "lat": ..., ...}, ...]}
--
-- Same pattern as the dw loads: UPSERT every staged trip, then DELETE the ones no longer
-- staged, in one transaction.
--
-- New SQL:
--   * jsonb_build_object('key', value, ...) builds an object from key/value pairs.
--   * jsonb_strip_nulls(...) drops keys whose value is NULL: an ICE car's signals have no
--     energy_kwh key at all, rather than "energy_kwh": null.
--   * jsonb_agg(x ORDER BY ...) is an aggregate, like SUM: it collects one JSON value per
--     row into an array, in the order given.
--   * The events are aggregated ONCE (CTE, GROUP BY trip) and then joined; LEFT keeps
--     eventless trips. A first version used LEFT JOIN LATERAL, a subquery run once per
--     trip: correct, but staging has no indexes, so each of the 32,552 runs scanned all
--     55,060 events: 60 s for this file instead of 3 s.
--   * ST_GeogFromText reads the lake's WKT ('LINESTRING(lon lat, ...)') as a geography;
--     with no SRID written it assumes 4326 (GPS).
--   * ROUND(x::NUMERIC, n): ROUND with a digit count needs NUMERIC, not DOUBLE PRECISION.
--     Readable numbers in the document, and SOC noise like 20.0000038 % becomes 20.00.
-- =============================================================================

INSERT INTO app.trip_document AS d (veh_id, trip_id, doc, route)
WITH trip_events AS (
    SELECT
        h.veh_id,
        h.trip_id,
        jsonb_agg(
            jsonb_build_object(
                'event_no', h.event_no,
                'type', h.event_type,
                'offset_s', (h.offset_ms / 1000.0)::DOUBLE PRECISION,
                'duration_s', h.duration_s,
                'peak_accel_ms2', ROUND(h.peak_accel_ms2::NUMERIC, 2),
                'speed_kmh', h.speed_kmh,
                'lat', h.lat,
                'lon', h.lon
            )
            ORDER BY h.event_no
        ) AS events
    FROM staging.harsh_event AS h
    GROUP BY h.veh_id, h.trip_id
)
SELECT
    t.veh_id,
    t.trip_id,
    jsonb_build_object(
        'doc_version', 1,
        'vehicle', jsonb_strip_nulls(jsonb_build_object(
            'veh_id', v.veh_id,
            'powertrain', v.powertrain,
            'class', v.vehicle_class,
            'displacement_l', v.displacement_l,
            'weight_lb', v.weight_lb
        )),
        'trip', jsonb_strip_nulls(jsonb_build_object(
            'start_ts', t.start_ts,
            'end_ts', t.end_ts,
            'duration_s', ROUND(t.duration_s::NUMERIC, 1),
            'distance_km', ROUND(t.distance_km::NUMERIC, 3),
            'max_speed_kmh', t.max_speed_kmh,
            'idle_s', ROUND(t.idle_s::NUMERIC, 1),
            'temp_c', t.temp_c,
            'readings', t.readings
        )),
        'signals', jsonb_strip_nulls(jsonb_build_object(
            'fuel_l', ROUND(t.fuel_l::NUMERIC, 3),
            'energy_kwh', ROUND(t.energy_kwh::NUMERIC, 3),
            'soc_start_pct', ROUND(t.soc_start_pct::NUMERIC, 2),
            'soc_end_pct', ROUND(t.soc_end_pct::NUMERIC, 2),
            'soc_drop', ROUND((t.soc_start_pct - t.soc_end_pct)::NUMERIC, 2)
        )),
        'events', COALESCE(e.events, '[]'::JSONB)
    ),
    ST_GeogFromText(r.route_wkt)
FROM staging.trip AS t
INNER JOIN staging.vehicle AS v ON v.veh_id = t.veh_id
LEFT JOIN staging.trip_route AS r ON r.veh_id = t.veh_id AND r.trip_id = t.trip_id
LEFT JOIN trip_events AS e ON e.veh_id = t.veh_id AND e.trip_id = t.trip_id
ON CONFLICT (veh_id, trip_id) DO UPDATE SET
    doc = EXCLUDED.doc,
    route = EXCLUDED.route,
    loaded_at = now();

DELETE FROM app.trip_document AS d
WHERE NOT EXISTS (
    SELECT 1
    FROM staging.trip AS t
    WHERE t.veh_id = d.veh_id AND t.trip_id = d.trip_id
);
