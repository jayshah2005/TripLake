"""The app schema (sql/ddl/40_*, sql/load/40_* and 41_*). The documents and
points are checked against staging and the lake, so they say the same as dw."""

import numpy as np
import pandas as pd
import pytest

from triplake import config, db, warehouse

pytestmark = [pytest.mark.documents, pytest.mark.db]

APP_LOADS = [path for path in warehouse.LOAD_FILES if path.name.startswith("4")]


def _scalar(pg, query: str):
    return pg.execute(query).fetchone()[0]


def test_one_document_per_staged_trip(built_warehouse):
    assert built_warehouse.app["trip_document"] == built_warehouse.staged["trip"]
    assert built_warehouse.app["harsh_event_point"] == built_warehouse.staged["harsh_event"]


def test_routes_keep_every_point(built_warehouse, pg):
    with_route = _scalar(pg, "SELECT COUNT(route) FROM app.trip_document")
    assert with_route == built_warehouse.staged["trip_route"]
    wrong_length = _scalar(
        pg,
        "SELECT COUNT(*) FROM app.trip_document AS d"
        " INNER JOIN staging.trip_route AS r USING (veh_id, trip_id)"
        " WHERE ST_NPoints(d.route::GEOMETRY) <> r.n_points",
    )
    assert wrong_length == 0


def test_signal_keys_follow_the_powertrain(built_warehouse, pg):
    def docs(where: str) -> int:
        return _scalar(pg, f"SELECT COUNT(*) FROM app.trip_document WHERE {where}")

    powertrain = "doc -> 'vehicle' ->> 'powertrain'"
    assert docs(f"{powertrain} = 'EV' AND doc -> 'signals' ? 'fuel_l'") == 0
    assert (
        docs(f"{powertrain} = 'ICE' AND doc -> 'signals' ?| ARRAY['energy_kwh', 'soc_drop']") == 0
    )
    assert docs(f"{powertrain} = 'EV' AND NOT doc -> 'signals' ? 'soc_drop'") == 0
    # jsonb_strip_nulls: an absent value is an absent key, never "key": null
    null_values = docs(
        "EXISTS (SELECT 1 FROM jsonb_each(doc -> 'signals') AS s WHERE s.value = 'null')"
    )
    assert null_values == 0


def test_embedded_events_match_the_trip_counts(built_warehouse, pg):
    mismatched = _scalar(
        pg,
        "SELECT COUNT(*) FROM app.trip_document AS d"
        " INNER JOIN staging.trip AS t USING (veh_id, trip_id)"
        " WHERE jsonb_array_length(d.doc -> 'events') <> t.harsh_brakes + t.harsh_accels",
    )
    assert mismatched == 0
    total = _scalar(pg, "SELECT SUM(jsonb_array_length(doc -> 'events')) FROM app.trip_document")
    assert total == built_warehouse.staged["harsh_event"]


def test_event_points_are_where_the_lake_says(built_warehouse, pg):
    rows = pg.execute(
        "SELECT veh_id, trip_id, event_no, ST_X(location::GEOMETRY), ST_Y(location::GEOMETRY)"
        " FROM app.harsh_event_point"
    ).fetchall()
    points = pd.DataFrame(rows, columns=["veh_id", "trip_id", "event_no", "x", "y"])
    lake = pd.read_parquet(config.GOLD_TRIP_EVENTS, columns=[*points.columns[:3], "lon", "lat"])
    merged = lake.merge(points, on=["veh_id", "trip_id", "event_no"])
    assert len(merged) == len(lake)
    assert np.allclose(merged["x"], merged["lon"], rtol=0, atol=1e-9)  # x is longitude
    assert np.allclose(merged["y"], merged["lat"], rtol=0, atol=1e-9)


def test_load_removes_a_trip_that_left_staging(built_warehouse):
    trip = {"veh_id": 5, "trip_id": 1563}  # has harsh events
    where = "WHERE veh_id = %(veh_id)s AND trip_id = %(trip_id)s"
    with db.connect() as conn:  # rolled back at the end (or by a failing assert)
        conn.execute(f"DELETE FROM staging.trip {where}", trip)
        for path in APP_LOADS:
            conn.execute(path.read_text())
        docs = conn.execute(f"SELECT COUNT(*) FROM app.trip_document {where}", trip)
        points = conn.execute(f"SELECT COUNT(*) FROM app.harsh_event_point {where}", trip)
        assert docs.fetchone()[0] == 0
        assert points.fetchone()[0] == 0  # ON DELETE CASCADE
        conn.rollback()
