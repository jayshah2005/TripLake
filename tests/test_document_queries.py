"""The JSONB and PostGIS queries (sql/queries/q7–q9).

Q7 and Q9 are checked against answers computed in pandas from the lake's Parquet files.
Q8 is checked against a slow but obvious version of itself (ST_Distance on every route),
and must also use the route index: the plan is part of the answer."""

import numpy as np
import pandas as pd
import pytest

from triplake import config, db, warehouse

pytestmark = [pytest.mark.documents, pytest.mark.db]

ROUNDING = 0.051
STADIUM = {"lon": -83.7487, "lat": 42.2658, "radius_m": 300}  # Michigan Stadium
HOTSPOT_GRID_DEG = 0.002
HOTSPOT_MIN_VEHICLES = 5


def _query(name: str, params: dict | None = None) -> pd.DataFrame:
    result = warehouse.query(name, params)
    for column in result.columns:  # NUMERIC arrives as Decimal
        if result[column].map(type).astype(str).str.contains("Decimal").any():
            result[column] = result[column].astype(float)
    return result


def _plan_index_names(name: str, params: dict | None = None) -> set[str]:
    """Every index the plan of sql/queries/<name>.sql reads."""
    sql = warehouse._read_sql(warehouse.QUERIES_DIR / f"{name}.sql")
    with db.connect() as conn:
        plan = conn.execute("EXPLAIN (FORMAT JSON) " + sql, params).fetchone()[0]
    return set(_find_values(plan, "Index Name"))


def _find_values(node, key: str):
    if isinstance(node, dict):
        for name, value in node.items():
            if name == key:
                yield value
            yield from _find_values(value, key)
    elif isinstance(node, list):
        for item in node:
            yield from _find_values(item, key)


# ---- Q7: trip replay ------------------------------------------------------------------


def _replay(veh_id: int, trip_id: int) -> pd.DataFrame:
    return _query("q7_trip_replay", {"veh_id": veh_id, "trip_id": trip_id})


def test_q7_replays_a_trip_with_its_route(built_warehouse):
    result = _replay(5, 1563)
    assert list(result.columns) == ["trip"]
    assert len(result) == 1
    trip = result["trip"][0]  # psycopg turns JSONB into a dict
    assert set(trip) == {"doc_version", "vehicle", "trip", "signals", "events", "route"}
    assert trip["vehicle"]["veh_id"] == 5
    routes = pd.read_parquet(config.GOLD_TRIP_ROUTES).set_index(["veh_id", "trip_id"])
    assert trip["route"]["type"] == "LineString"
    assert len(trip["route"]["coordinates"]) == routes.loc[(5, 1563), "n_points"]
    lon, lat = trip["route"]["coordinates"][0]
    assert -85 < lon < -82.5 and 41.5 < lat < 43.5  # GeoJSON order: [longitude, latitude]
    features = pd.read_parquet(config.GOLD_TRIP_FEATURES).set_index(["veh_id", "trip_id"])
    harsh = features.loc[(5, 1563), ["harsh_brakes", "harsh_accels"]].sum()
    assert len(trip["events"]) == harsh


def test_q7_trip_without_route_and_missing_trip(built_warehouse):
    no_route = _replay(205, 1500)  # one of the 3 trips with < 2 GPS points
    assert len(no_route) == 1
    assert "route" in no_route["trip"][0]
    assert no_route["trip"][0]["route"] is None
    assert len(_replay(5, 999_999)) == 0


# ---- Q8: trips near a point -------------------------------------------------------------


def _brute_force_near(pg, lon: float, lat: float, radius_m: float) -> pd.DataFrame:
    rows = pg.execute(
        "SELECT veh_id, trip_id, ST_Distance(route, ST_MakePoint(%s, %s)::GEOGRAPHY) AS m"
        " FROM app.trip_document WHERE route IS NOT NULL",
        (lon, lat),
    ).fetchall()
    near = pd.DataFrame(rows, columns=["veh_id", "trip_id", "closest_m"])
    return near[near["closest_m"] <= radius_m]


@pytest.mark.parametrize(
    "place",
    [STADIUM, {"lon": -83.700, "lat": 42.230, "radius_m": 50}],  # stadium; top brake hotspot
    ids=["stadium-300m", "hotspot-50m"],
)
def test_q8_trips_near_point(built_warehouse, pg, place):
    actual = _query("q8_trips_near_point", place)
    assert list(actual.columns) == ["veh_id", "trip_id", "powertrain", "start_ts", "closest_m"]
    expected = _brute_force_near(pg, place["lon"], place["lat"], place["radius_m"])
    assert len(actual) == len(expected) > 0
    if place == STADIUM:
        assert len(actual) == 2611
    merged = actual.merge(expected, on=["veh_id", "trip_id"], suffixes=("", "_expected"))
    assert len(merged) == len(expected)
    assert np.all(np.abs(merged["closest_m"] - merged["closest_m_expected"]) <= ROUNDING)
    ordered = actual.sort_values(["closest_m", "veh_id", "trip_id"], kind="stable")
    assert actual.index.equals(ordered.index)


def test_q8_uses_the_route_index(built_warehouse):
    assert "trip_document_route_idx" in _plan_index_names("q8_trips_near_point", STADIUM)


# ---- Q9: harsh-braking hotspots --------------------------------------------------------


def test_q9_brake_hotspots(built_warehouse):
    brakes = pd.read_parquet(config.GOLD_TRIP_EVENTS).query("event_type == 'brake'")
    # PostGIS snaps as rint(x * (1 / size)) * size: the same arithmetic gives the same cell
    # for points that sit exactly halfway (lon -83.695 is one).
    per_degree = 1 / HOTSPOT_GRID_DEG
    brakes = brakes.assign(
        lon_cell=np.rint(brakes["lon"] * per_degree) / per_degree,
        lat_cell=np.rint(brakes["lat"] * per_degree) / per_degree,
        trip=list(zip(brakes["veh_id"], brakes["trip_id"], strict=True)),
    )
    expected = (
        brakes.groupby(["lon_cell", "lat_cell"], as_index=False)
        .agg(brakes=("event_no", "size"), vehicles=("veh_id", "nunique"), trips=("trip", "nunique"))
        .query(f"vehicles >= {HOTSPOT_MIN_VEHICLES}")
        .sort_values(["brakes", "lon_cell", "lat_cell"], ascending=[False, True, True])
        .head(20)
    )
    actual = _query("q9_brake_hotspots")
    assert list(actual.columns) == ["lon", "lat", "brakes", "vehicles", "trips"]
    assert len(actual) == 20
    assert np.allclose(actual["lon"], expected["lon_cell"], rtol=0, atol=1e-9)
    assert np.allclose(actual["lat"], expected["lat_cell"], rtol=0, atol=1e-9)
    for column in ("brakes", "vehicles", "trips"):
        assert actual[column].tolist() == expected[column].tolist(), column
