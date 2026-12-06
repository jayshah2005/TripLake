"""The three DQ rule expressions in quality.DQ_RULES.

Each case is one reading and the rules it must fail. Readings sit inside the GPS box and
have no SOC change unless the case says otherwise.
"""

import pytest

from triplake import config, quality

pytestmark = pytest.mark.silver

LOAD, GPS, SOC = "engine_load_out_of_range", "gps_outside_study_area", "soc_jump"
INSIDE = dict(lat=42.28, lon=-83.74)  # Ann Arbor

CASES = {
    "normal reading": (dict(aspiration="NATURAL", abs_load_pct=45.0), []),
    "natural engine, inside headroom": (dict(aspiration="NATURAL", abs_load_pct=105.0), []),
    "natural engine, too high": (dict(aspiration="NATURAL", abs_load_pct=150.0), [LOAD]),
    "turbo engine, boosted but valid": (dict(aspiration="TURBO", abs_load_pct=180.0), []),
    "supercharged engine, too high": (dict(aspiration="SUPERCHARGED", abs_load_pct=300.0), [LOAD]),
    "negative load": (dict(aspiration="TURBO", abs_load_pct=-1.0), [LOAD]),
    "the 22,463% reading": (dict(aspiration="NATURAL", abs_load_pct=22463.5), [LOAD]),
    "unknown aspiration uses the natural ceiling": (
        dict(aspiration=None, abs_load_pct=150.0),
        [LOAD],
    ),
    "EV: no engine load at all": (dict(aspiration=None, abs_load_pct=None), []),
    "south of the box": (dict(lat=40.0), [GPS]),
    "east of the box": (dict(lon=-80.0), [GPS]),
    "on the box edge": (dict(lat=config.GPS_BBOX.lat_max, lon=config.GPS_BBOX.lon_min), []),
    "battery jumps up": (dict(soc_change_pct=22.0, is_gap=False), [SOC]),
    "battery drops to 0": (dict(soc_change_pct=-14.0, is_gap=False), [SOC]),
    "big change across a logger gap": (dict(soc_change_pct=22.0, is_gap=True), []),
    "normal battery drain": (dict(soc_change_pct=-0.5, is_gap=False), []),
    "exactly the limit": (dict(soc_change_pct=config.MAX_SOC_STEP_PCT, is_gap=False), []),
    "no battery (ICE)": (dict(soc_change_pct=None, is_gap=False), []),
    "two problems at once": (dict(aspiration="NATURAL", abs_load_pct=500.0, lat=0.0), [LOAD, GPS]),
}

SCHEMA = (
    "case STRING, aspiration STRING, abs_load_pct DOUBLE, lat DOUBLE, lon DOUBLE,"
    " soc_change_pct DOUBLE, is_gap BOOLEAN"
)


def _reading(case, values):
    row = dict(aspiration="NATURAL", abs_load_pct=40.0, soc_change_pct=0.0, is_gap=False, **INSIDE)
    row.update(values)
    return (
        case,
        row["aspiration"],
        row["abs_load_pct"],
        row["lat"],
        row["lon"],
        row["soc_change_pct"],
        row["is_gap"],
    )


@pytest.fixture(scope="module")
def flags_by_case(spark):
    readings = spark.createDataFrame(
        [_reading(case, values) for case, (values, _) in CASES.items()], SCHEMA
    )
    return {row.case: row.dq_flags for row in quality.flag(readings).collect()}


@pytest.mark.parametrize("case", CASES)
def test_rule(flags_by_case, case):
    _, expected = CASES[case]
    assert flags_by_case[case] == expected
