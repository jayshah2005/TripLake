"""The star-schema queries Q1-Q6 (sql/queries/). Q2, Q4 and Q5 are checked against answer
keys computed in pandas straight from the lake's Parquet files: a second, independent path
to the same numbers. Q1, Q3 and Q6 get sanity checks."""

import numpy as np
import pandas as pd
import pytest

from triplake import config, warehouse

pytestmark = [pytest.mark.warehouse, pytest.mark.db]

ROUNDING = 0.051  # both sides round to 1-2 decimals; float sums can land either side


@pytest.fixture(scope="module")
def lake_trips():
    trips = pd.read_parquet(config.GOLD_TRIP_FEATURES)
    vehicles = pd.read_parquet(config.SILVER_VEHICLES, columns=["veh_id", "displacement_l"])
    trips["month"] = trips["start_ts"].dt.to_period("M").dt.start_time.dt.date
    return trips.merge(vehicles, on="veh_id", how="left")


def _query(name: str) -> pd.DataFrame:
    result = warehouse.query(name)
    for column in result.columns:  # NUMERIC arrives as Decimal
        if result[column].map(type).astype(str).str.contains("Decimal").any():
            result[column] = result[column].astype(float)
    return result


def _assert_close(actual: pd.Series, expected: pd.Series) -> None:
    actual, expected = actual.to_numpy(float), expected.to_numpy(float)
    both_null = np.isnan(actual) & np.isnan(expected)
    assert np.all(both_null | (np.abs(actual - expected) <= ROUNDING))


# ---- Q2: idle time per vehicle per month -------------------------------------------


def test_q2_idle_time(built_warehouse, lake_trips):
    engine = lake_trips[lake_trips["powertrain"] != "EV"]
    expected = (
        engine.groupby(["veh_id", "powertrain", "month"], as_index=False)
        .agg(trips=("trip_id", "size"), idle_s=("idle_s", "sum"), duration_s=("duration_s", "sum"))
        .query("idle_s > 0")
        .assign(idle_h=lambda d: d.idle_s / 3600, idle_pct=lambda d: 100 * d.idle_s / d.duration_s)
        .sort_values(["month", "idle_h", "veh_id"], ascending=[True, False, True])
    )
    actual = _query("q2_idle_time")
    assert list(actual.columns) == ["veh_id", "powertrain", "month", "trips", "idle_h", "idle_pct"]
    assert len(actual) == len(expected)
    merged = actual.merge(expected, on=["veh_id", "month"], suffixes=("", "_expected"))
    assert len(merged) == len(expected)
    assert (merged["trips"] == merged["trips_expected"]).all()
    _assert_close(merged["idle_h"], merged["idle_h_expected"])
    _assert_close(merged["idle_pct"], merged["idle_pct_expected"])
    assert actual["month"].is_monotonic_increasing
    for _, month in actual.groupby("month", sort=False):  # most idle first within a month
        assert month["idle_h"].is_monotonic_decreasing


# ---- Q4: risk leaderboard ---------------------------------------------------------------


def test_q4_risk_leaderboard(built_warehouse, lake_trips):
    expected = (
        lake_trips.assign(harsh=lake_trips.harsh_brakes + lake_trips.harsh_accels)
        .groupby(["veh_id", "powertrain"], as_index=False)
        .agg(trips=("trip_id", "size"), distance_km=("distance_km", "sum"), harsh=("harsh", "sum"))
        .query("distance_km >= 100")
        .assign(rate=lambda d: 100 * d.harsh / d.distance_km)
    )
    expected["risk_rank"] = expected["rate"].rank(method="min", ascending=False).astype(int)
    actual = _query("q4_risk_leaderboard")
    assert list(actual.columns) == [
        "veh_id", "powertrain", "trips", "distance_km", "harsh_events", "harsh_per_100km",
        "risk_rank", "risk_quartile",
    ]  # fmt: skip
    merged = actual.merge(expected, on="veh_id", suffixes=("", "_expected"))
    assert len(actual) == len(expected) == len(merged)
    assert (merged["harsh_events"] == merged["harsh"]).all()
    _assert_close(merged["harsh_per_100km"], merged["rate"])
    assert (merged["risk_rank"] == merged["risk_rank_expected"]).all()
    assert actual["risk_rank"].is_monotonic_increasing
    # NTILE(4): quartiles 1..4 in rank order, sizes differing by at most one
    assert actual["risk_quartile"].is_monotonic_increasing
    sizes = actual["risk_quartile"].value_counts()
    assert sorted(sizes.index) == [1, 2, 3, 4] and sizes.max() - sizes.min() <= 1


# ---- Q5: month-over-month distance ------------------------------------------------------


def test_q5_monthly_distance(built_warehouse, lake_trips):
    expected = lake_trips.groupby("month", as_index=False).agg(
        trips=("trip_id", "size"), distance_km=("distance_km", "sum")
    )
    expected["prev"] = expected["distance_km"].shift()
    expected["pct"] = 100 * (expected["distance_km"] / expected["prev"] - 1)
    actual = _query("q5_monthly_distance")
    assert list(actual.columns) == [
        "month", "trips", "distance_km", "prev_distance_km", "pct_change",
    ]  # fmt: skip
    assert list(actual["month"]) == list(expected["month"])
    assert list(actual["trips"]) == list(expected["trips"])
    _assert_close(actual["distance_km"], expected["distance_km"])
    _assert_close(actual["prev_distance_km"], expected["prev"])
    _assert_close(actual["pct_change"], expected["pct"])


# ---- Q1, Q3, Q6: sanity checks ------------------------------------------------------


def test_q1_mild_band_is_the_baseline_and_cold_costs_more(built_warehouse):
    q1 = _query("q1_winter_penalty")
    mild = q1[q1["band_name"].str.startswith("mild")]
    assert (mild["fuel_penalty_pct"].fillna(0) == 0).all()
    ice = q1[q1["powertrain"] == "ICE"].set_index("band_name")
    freezing = next(name for name in ice.index if name.startswith("freezing"))
    assert ice.loc[freezing, "fuel_penalty_pct"] > 0


def test_q3_one_row_per_powertrain_and_period(built_warehouse):
    q3 = _query("q3_rush_hour")
    assert sorted(zip(q3["powertrain"], q3["period"], strict=True)) == [
        ("HEV", "off-peak"), ("HEV", "rush hour"), ("ICE", "off-peak"), ("ICE", "rush hour"),
    ]  # fmt: skip


def test_q6_bands_cover_every_ice_trip_with_fuel(built_warehouse, lake_trips):
    q6 = _query("q6_displacement")
    ice = lake_trips.query(
        "powertrain == 'ICE' and distance_km >= 0.5 and fuel_l.notna() and displacement_l.notna()"
    )
    assert q6["trips"].sum() == len(ice)
    assert (q6["p25"] <= q6["median_fuel_l_per_100km"]).all()
    assert (q6["median_fuel_l_per_100km"] <= q6["p75"]).all()
